use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use omni_egress::{EgressPolicy, safe_fetch_bytes};
use regex::Regex;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};

use crate::cookies::{AccountSession, make_google_auth_header, unix_now_secs};
pub use crate::tools_codec::ImageInput;
use crate::types::{GeminiError, GeneratedImage, PageTokens};

pub const MAX_IMAGE_FETCH_BYTES: usize = 15 * 1024 * 1024;
pub const MAX_GENERATED_IMAGE_BYTES: usize = 25 * 1024 * 1024;
const SCOTTY_CACHE_TTL: Duration = Duration::from_secs(20 * 60);
const SCOTTY_CACHE_MAX_ENTRIES: usize = 256;
const FILE_REF_META_TTL: Duration = Duration::from_secs(24 * 3600);
const FILE_REF_META_MAX_ENTRIES: usize = 512;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WebChannelAttachment {
    pub blob_id: String,
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

fn scotty_upload_cache() -> &'static Mutex<HashMap<String, (String, Instant)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (String, Instant)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn file_ref_meta_cache() -> &'static Mutex<HashMap<String, (String, Option<String>, Instant)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (String, Option<String>, Instant)>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn record_uploaded_attachment_metadata(
    file_ref: &str,
    mime_type: &str,
    filename: Option<&str>,
) {
    if let Ok(mut guard) = file_ref_meta_cache().lock() {
        if guard.len() >= FILE_REF_META_MAX_ENTRIES {
            guard.retain(|_, (_, _, ts)| ts.elapsed() < FILE_REF_META_TTL);
            if guard.len() >= FILE_REF_META_MAX_ENTRIES {
                guard.clear();
            }
        }
        guard.insert(
            file_ref.to_owned(),
            (
                mime_type.to_owned(),
                filename.map(str::to_owned),
                Instant::now(),
            ),
        );
    }
}

pub fn lookup_webchannel_attachment(file_ref: &str) -> WebChannelAttachment {
    if let Ok(guard) = file_ref_meta_cache().lock()
        && let Some((mime, name, ts)) = guard.get(file_ref)
        && ts.elapsed() < FILE_REF_META_TTL
    {
        return WebChannelAttachment {
            blob_id: file_ref.to_owned(),
            mime_type: mime.clone(),
            name: name.clone(),
        };
    }
    WebChannelAttachment {
        blob_id: file_ref.to_owned(),
        mime_type: "image/jpeg".to_owned(),
        name: None,
    }
}

fn scotty_cache_key(account: Option<&AccountSession>, bytes: &[u8], mime_type: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    let acc_id = account.map(|a| a.id.as_str()).unwrap_or("anon");
    format!("{acc_id}|{mime_type}|{hex}")
}

pub fn detect_image_mime(bytes: &[u8], fallback: &str) -> String {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return "image/png".to_owned();
    }
    if bytes.starts_with(b"\xff\xd8\xff") {
        return "image/jpeg".to_owned();
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return "image/gif".to_owned();
    }
    if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        return "image/webp".to_owned();
    }
    if bytes.starts_with(b"BM") {
        return "image/bmp".to_owned();
    }
    if bytes.starts_with(b"II*\x00") || bytes.starts_with(b"MM\x00*") {
        return "image/tiff".to_owned();
    }
    if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
        let brand = &bytes[8..12];
        if brand == b"avif" || brand == b"avis" {
            return "image/avif".to_owned();
        }
        if matches!(brand, b"heic" | b"heix" | b"hevc" | b"hevx") {
            return "image/heic".to_owned();
        }
    }
    fallback.to_owned()
}

/// Detects MIME type for general files (images, PDF, Office/PPTX/DOCX/XLSX, text/code, archives)
/// using magic bytes first, then filename extension, then caller-provided fallback.
pub fn detect_file_mime(bytes: &[u8], filename: Option<&str>, fallback: &str) -> String {
    let img = detect_image_mime(bytes, "");
    if !img.is_empty() {
        return img;
    }
    if bytes.starts_with(b"%PDF-") {
        return "application/pdf".to_owned();
    }

    let ext = filename
        .and_then(|n| n.rsplit('.').next())
        .filter(|_| filename.is_some_and(|n| n.contains('.')))
        .map(|e| e.trim().to_ascii_lowercase());

    // ZIP-based containers (OOXML / OpenDocument / standard ZIP)
    if bytes.len() >= 4
        && (bytes.starts_with(b"PK\x03\x04")
            || bytes.starts_with(b"PK\x05\x06")
            || bytes.starts_with(b"PK\x07\x08"))
    {
        return match ext.as_deref() {
            Some("pptx") => {
                "application/vnd.openxmlformats-officedocument.presentationml.presentation"
            }
            Some("docx") => {
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            }
            Some("xlsx") => {
                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            }
            Some("odp") => "application/vnd.oasis.opendocument.presentation",
            Some("odt") => "application/vnd.oasis.opendocument.text",
            Some("ods") => "application/vnd.oasis.opendocument.spreadsheet",
            _ => "application/zip",
        }
        .to_owned();
    }

    // Legacy OLE2 Compound Document (.ppt, .doc, .xls)
    if bytes.starts_with(b"\xD0\xCF\x11\xE0\xA1\xB1\x1A\xE1") {
        return match ext.as_deref() {
            Some("ppt") => "application/vnd.ms-powerpoint",
            Some("doc") => "application/msword",
            Some("xls") => "application/vnd.ms-excel",
            _ => "application/octet-stream",
        }
        .to_owned();
    }

    if let Some(ext_str) = ext.as_deref() {
        let mapped = match ext_str {
            "pdf" => Some("application/pdf"),
            "pptx" => {
                Some("application/vnd.openxmlformats-officedocument.presentationml.presentation")
            }
            "ppt" => Some("application/vnd.ms-powerpoint"),
            "docx" => Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
            "doc" => Some("application/msword"),
            "xlsx" => Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
            "xls" => Some("application/vnd.ms-excel"),
            "csv" => Some("text/csv"),
            "tsv" => Some("text/tab-separated-values"),
            "txt" | "log" => Some("text/plain"),
            "md" | "markdown" => Some("text/markdown"),
            "json" | "jsonl" => Some("application/json"),
            "xml" => Some("application/xml"),
            "html" | "htm" => Some("text/html"),
            "css" => Some("text/css"),
            "js" | "mjs" | "cjs" => Some("text/javascript"),
            "ts" | "tsx" => Some("text/plain"),
            "py" | "rs" | "go" | "java" | "c" | "cpp" | "h" | "hpp" | "cs" | "rb" | "php"
            | "sh" | "ps1" | "bat" | "sql" | "toml" | "yaml" | "yml" | "ini" => Some("text/plain"),
            "svg" => Some("image/svg+xml"),
            "mp3" => Some("audio/mpeg"),
            "wav" => Some("audio/wav"),
            "ogg" => Some("audio/ogg"),
            "mp4" => Some("video/mp4"),
            "webm" => Some("video/webm"),
            "zip" => Some("application/zip"),
            "rtf" => Some("application/rtf"),
            _ => None,
        };
        if let Some(m) = mapped {
            return m.to_owned();
        }
    }

    let fb = fallback.trim();
    if !fb.is_empty() {
        fb.to_owned()
    } else {
        "application/octet-stream".to_owned()
    }
}

pub fn parse_page_tokens_from_html(html: &str) -> PageTokens {
    static SN_RE: OnceLock<Regex> = OnceLock::new();
    static BL_RE: OnceLock<Regex> = OnceLock::new();
    static PUSH_RE: OnceLock<Regex> = OnceLock::new();
    static PCTX_RE: OnceLock<Regex> = OnceLock::new();

    let extract = |re: &Regex| -> Option<String> {
        re.captures(html)
            .and_then(|c| c.get(1))
            .map(|m| m.as_str().to_owned())
    };

    PageTokens {
        xsrf_token: extract(
            SN_RE.get_or_init(|| Regex::new(r#""SNlM0e"\s*:\s*"([^"]+)""#).unwrap()),
        ),
        gemini_bl: extract(BL_RE.get_or_init(|| Regex::new(r#""cfb2h"\s*:\s*"([^"]+)""#).unwrap())),
        push_id: extract(
            PUSH_RE.get_or_init(|| Regex::new(r#""qKIAYe"\s*:\s*"([^"]+)""#).unwrap()),
        ),
        pctx: extract(PCTX_RE.get_or_init(|| Regex::new(r#""Ylro7b"\s*:\s*"([^"]+)""#).unwrap())),
    }
}

pub async fn fetch_page_tokens(
    client: &Client,
    account: Option<&AccountSession>,
) -> Result<PageTokens, GeminiError> {
    let auth_user = account
        .and_then(|a| a.auth_user.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let app_url = match auth_user {
        Some(u) => format!("https://gemini.google.com/u/{u}/app"),
        None => "https://gemini.google.com/app".to_owned(),
    };
    let mut req = client.get(&app_url).header(
        "User-Agent",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    );
    if let Some(u) = auth_user {
        req = req.header("X-Goog-AuthUser", u);
    }

    if let Some(acc) = account {
        if !acc.cookie_str.is_empty() {
            req = req.header("Cookie", &acc.cookie_str);
        }
        if let Some(auth_hdr) = make_google_auth_header(
            acc.sapisid.as_deref(),
            acc.sapisid_1p.as_deref(),
            acc.sapisid_3p.as_deref(),
            unix_now_secs(),
        ) {
            req = req.header("Authorization", auth_hdr);
        }
    }

    let resp = req
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    if resp.url().host_str() != Some("gemini.google.com") {
        return Err(GeminiError::Http {
            status: 401,
            body: "cookies expired or incomplete (redirected to Google sign-in)".to_owned(),
        });
    }
    let html = resp
        .text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    Ok(parse_page_tokens_from_html(&html))
}

pub async fn upload_image_scotty(
    client: &Client,
    account: Option<&AccountSession>,
    bytes: Vec<u8>,
    mime_type: &str,
) -> Result<String, GeminiError> {
    upload_file_scotty(client, account, bytes, mime_type, None).await
}

pub async fn upload_file_scotty(
    client: &Client,
    account: Option<&AccountSession>,
    bytes: Vec<u8>,
    mime_type: &str,
    filename: Option<&str>,
) -> Result<String, GeminiError> {
    let cache_key = scotty_cache_key(account, &bytes, mime_type);
    if let Ok(guard) = scotty_upload_cache().lock()
        && let Some((cached_ref, ts)) = guard.get(&cache_key)
        && ts.elapsed() < SCOTTY_CACHE_TTL
    {
        let cached = cached_ref.clone();
        drop(guard);
        record_uploaded_attachment_metadata(&cached, mime_type, filename);
        return Ok(cached);
    }

    let push_id = account
        .and_then(|a| a.push_id.as_deref())
        .unwrap_or("feeds/mcudyrk2a4khkz");
    let pctx = account
        .and_then(|a| a.pctx.as_deref())
        .unwrap_or("CgcSBWjK7pYx");

    let mut req = client
        .post("https://content-push.googleapis.com/upload/")
        .header("Push-ID", push_id)
        .header("X-Tenant-Id", "bard-storage")
        .header("X-Client-Pctx", pctx)
        .header(
            "X-Goog-Upload-Header-Content-Length",
            bytes.len().to_string(),
        )
        .header("X-Goog-Upload-Header-Content-Type", mime_type)
        .header("X-Goog-Upload-Protocol", "resumable")
        .header("X-Goog-Upload-Command", "start")
        .header(
            "Content-Type",
            "application/x-www-form-urlencoded;charset=utf-8",
        )
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        )
        .body(Vec::new());

    if let Some(name) = filename {
        let header_safe: String = name
            .chars()
            .filter(|c| c.is_ascii_graphic() && *c != '"' && *c != '\\' && *c != ';' && *c != '\r' && *c != '\n')
            .take(120)
            .collect();
        if !header_safe.is_empty() {
            req = req.header("X-Goog-Upload-File-Name", header_safe);
        }
    }

    if let Some(acc) = account {
        if !acc.cookie_str.is_empty() {
            req = req.header("Cookie", &acc.cookie_str);
        }
        if let Some(auth_hdr) = make_google_auth_header(
            acc.sapisid.as_deref(),
            acc.sapisid_1p.as_deref(),
            acc.sapisid_3p.as_deref(),
            unix_now_secs(),
        ) {
            req = req.header("Authorization", auth_hdr);
        }
    }

    let resp = req
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;
    let upload_url = resp
        .headers()
        .get("x-goog-upload-url")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| GeminiError::Transport("missing X-Goog-Upload-URL".to_owned()))?
        .to_owned();

    let resp2 = client
        .post(&upload_url)
        .header("X-Goog-Upload-Command", "upload, finalize")
        .header("X-Goog-Upload-Offset", "0")
        .header("Content-Type", "application/octet-stream")
        .body(bytes)
        .send()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?;

    let file_ref = resp2
        .text()
        .await
        .map_err(|e| GeminiError::Transport(e.to_string()))?
        .trim()
        .to_owned();
    if !file_ref.starts_with('/') {
        return Err(GeminiError::Transport(format!(
            "invalid Scotty file ref: {}",
            &file_ref[..file_ref.len().min(80)]
        )));
    }
    record_uploaded_attachment_metadata(&file_ref, mime_type, filename);
    if let Ok(mut guard) = scotty_upload_cache().lock() {
        if guard.len() >= SCOTTY_CACHE_MAX_ENTRIES {
            guard.retain(|_, (_, ts)| ts.elapsed() < SCOTTY_CACHE_TTL);
            if guard.len() >= SCOTTY_CACHE_MAX_ENTRIES {
                guard.clear();
            }
        }
        guard.insert(cache_key, (file_ref.clone(), Instant::now()));
    }
    Ok(file_ref)
}

pub async fn resolve_image_input(
    input: &ImageInput,
    policy: &EgressPolicy,
) -> Result<(Vec<u8>, String), GeminiError> {
    match input {
        ImageInput::Bytes(b, m) => {
            let mime = detect_image_mime(b, m);
            Ok((b.clone(), mime))
        }
        ImageInput::Url(url, fallback_mime) => {
            let bytes =
                safe_fetch_bytes(url, policy, MAX_IMAGE_FETCH_BYTES, Duration::from_secs(30))
                    .await
                    .map_err(|e| GeminiError::Transport(e.to_string()))?;
            let mime = detect_image_mime(&bytes, fallback_mime);
            Ok((bytes, mime))
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadedImage {
    pub bytes: Vec<u8>,
    pub mime_type: String,
    pub url: String,
    pub alt: Option<String>,
    pub title: Option<String>,
}

fn is_allowed_generated_image_host(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    h == "googleusercontent.com"
        || h.ends_with(".googleusercontent.com")
        || h == "usercontent.google.com"
        || h.ends_with(".usercontent.google.com")
        || h == "ggpht.com"
        || h.ends_with(".ggpht.com")
}

fn normalize_generated_image_url(raw_url: &str) -> Result<reqwest::Url, GeminiError> {
    let mut parsed = reqwest::Url::parse(raw_url.trim())
        .map_err(|e| GeminiError::Transport(format!("invalid generated image url: {e}")))?;
    if parsed.scheme() != "https" {
        return Err(GeminiError::Transport(
            "generated image url must use https scheme".to_owned(),
        ));
    }
    let host = parsed.host_str().unwrap_or_default().to_ascii_lowercase();
    if !is_allowed_generated_image_host(&host) {
        return Err(GeminiError::Transport(format!(
            "disallowed generated image host: {host}"
        )));
    }
    if host == "lh3.googleusercontent.com" {
        let path = parsed.path().to_owned();
        let last_seg = path.rsplit('/').next().unwrap_or_default();
        let has_size_suffix = last_seg.contains("=s") || last_seg.contains("=w");
        if !has_size_suffix && !last_seg.is_empty() {
            let new_path = format!("{path}=s0");
            parsed.set_path(&new_path);
        }
    }
    Ok(parsed)
}

pub async fn download_generated_image(
    client: &Client,
    account: &AccountSession,
    image: &GeneratedImage,
    policy: Option<&omni_egress::EgressPolicy>,
) -> Result<DownloadedImage, GeminiError> {
    let _ = client;
    let mut current_url = normalize_generated_image_url(&image.url)?;
    if let Some(p) = policy {
        omni_egress::validate_url(current_url.as_str(), p, false)
            .map_err(|e| GeminiError::Transport(e.to_string()))?;
    }

    let dl_client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| GeminiError::Transport(e.to_string()))?;

    const MAX_REDIRECTS: usize = 5;
    const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

    for _hop in 0..=MAX_REDIRECTS {
        let mut req = dl_client
            .get(current_url.clone())
            .header(reqwest::header::USER_AGENT, BROWSER_UA)
            .header(reqwest::header::ACCEPT, "image/*,*/*;q=0.8");
        if !account.cookie_str.trim().is_empty() {
            req = req.header(reqwest::header::COOKIE, account.cookie_str.trim());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| GeminiError::Transport(format!("image download request failed: {e}")))?;

        let status = resp.status();
        if status.is_redirection() {
            let Some(loc) = resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
            else {
                return Err(GeminiError::Transport(
                    "image download redirect missing location header".to_owned(),
                ));
            };
            let next = current_url
                .join(loc)
                .map_err(|e| GeminiError::Transport(format!("invalid redirect url: {e}")))?;
            let next_norm = normalize_generated_image_url(next.as_str())?;
            if let Some(p) = policy {
                omni_egress::validate_url(next_norm.as_str(), p, false)
                    .map_err(|e| GeminiError::Transport(e.to_string()))?;
            }
            current_url = next_norm;
            continue;
        }

        if !status.is_success() {
            return Err(GeminiError::Http {
                status: status.as_u16(),
                body: "failed to download generated image".to_owned(),
            });
        }

        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !content_type.starts_with("image/") {
            return Err(GeminiError::Transport(format!(
                "unexpected content-type for generated image: {content_type}"
            )));
        }

        if let Some(len) = resp.content_length() {
            if len as usize > MAX_GENERATED_IMAGE_BYTES {
                return Err(GeminiError::Transport(format!(
                    "generated image exceeds max size of {} bytes",
                    MAX_GENERATED_IMAGE_BYTES
                )));
            }
        }

        let mut bytes = Vec::new();
        let mut stream = resp;
        while let Some(chunk) = stream
            .chunk()
            .await
            .map_err(|e| GeminiError::Transport(format!("failed reading image bytes: {e}")))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_GENERATED_IMAGE_BYTES {
                return Err(GeminiError::Transport(format!(
                    "generated image exceeds max size of {} bytes",
                    MAX_GENERATED_IMAGE_BYTES
                )));
            }
            bytes.extend_from_slice(&chunk);
        }

        let mime_type = detect_image_mime(&bytes, &content_type);
        return Ok(DownloadedImage {
            bytes,
            mime_type,
            url: current_url.to_string(),
            alt: image.alt.clone(),
            title: image.title.clone(),
        });
    }

    Err(GeminiError::Transport(
        "too many redirects while downloading generated image".to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mime_detection_and_wiz_token_extraction() {
        assert_eq!(
            detect_image_mime(b"\x89PNG\r\n\x1a\nrest", "image/jpeg"),
            "image/png"
        );
        assert_eq!(
            detect_image_mime(b"\xff\xd8\xff\xe0rest", "image/png"),
            "image/jpeg"
        );
        assert_eq!(detect_image_mime(b"GIF89arest", "image/png"), "image/gif");
        assert_eq!(
            detect_image_mime(b"RIFF\x00\x00\x00\x00WEBPrest", "image/png"),
            "image/webp"
        );
        assert_eq!(detect_image_mime(b"BMrest", "image/png"), "image/bmp");
        assert_eq!(detect_image_mime(b"II*\x00rest", "image/png"), "image/tiff");
        assert_eq!(
            detect_image_mime(b"\x00\x00\x00\x18ftypavif", "image/png"),
            "image/avif"
        );
        assert_eq!(
            detect_image_mime(b"\x00\x00\x00\x18ftypheic", "image/png"),
            "image/heic"
        );

        let html = r#"<script>WIZ_global_data = {"SNlM0e":"AOOh0P_xsrf","cfb2h":"boq_assistant-bard-web-server_20261201.01_p0","qKIAYe":"feeds/abc","Ylro7b":"CgcSB"};</script>"#;
        let tokens = parse_page_tokens_from_html(html);
        assert_eq!(tokens.xsrf_token.as_deref(), Some("AOOh0P_xsrf"));
        assert_eq!(
            tokens.gemini_bl.as_deref(),
            Some("boq_assistant-bard-web-server_20261201.01_p0")
        );
        assert_eq!(tokens.push_id.as_deref(), Some("feeds/abc"));
        assert_eq!(tokens.pctx.as_deref(), Some("CgcSB"));
    }

    #[test]
    fn test_detect_file_mime_for_documents_and_images() {
        assert_eq!(
            detect_file_mime(b"%PDF-1.7\n...", Some("laporan.pdf"), ""),
            "application/pdf"
        );
        assert_eq!(
            detect_file_mime(b"PK\x03\x04dummy", Some("deck.pptx"), ""),
            "application/vnd.openxmlformats-officedocument.presentationml.presentation"
        );
        assert_eq!(
            detect_file_mime(b"PK\x03\x04dummy", Some("doc.docx"), ""),
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        );
        assert_eq!(
            detect_file_mime(b"PK\x03\x04dummy", Some("sheet.xlsx"), ""),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        );
        assert_eq!(
            detect_file_mime(b"\xD0\xCF\x11\xE0\xA1\xB1\x1A\xE1rest", Some("old.ppt"), ""),
            "application/vnd.ms-powerpoint"
        );
        assert_eq!(
            detect_file_mime(b"\x89PNG\r\n\x1a\nrest", Some("wrong.pdf"), ""),
            "image/png"
        );
        assert_eq!(
            detect_file_mime(b"# Hello", Some("notes.md"), ""),
            "text/markdown"
        );
        assert_eq!(
            detect_file_mime(b"randombytes", None, ""),
            "application/octet-stream"
        );
    }

    #[test]
    fn test_allowed_generated_image_hosts() {
        assert!(is_allowed_generated_image_host("lh3.googleusercontent.com"));
        assert!(is_allowed_generated_image_host("work.fife.usercontent.google.com"));
        assert!(is_allowed_generated_image_host("lh3.ggpht.com"));
        assert!(!is_allowed_generated_image_host("evil-googleusercontent.com"));
        assert!(!is_allowed_generated_image_host("example.com"));
    }
}
