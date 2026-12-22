use std::sync::Arc;

use crate::state::AppState;

const TRAY_ICON_PNG: &[u8] = include_bytes!("../../../web/favicon.png");

fn decode_tray_rgba() -> Option<(Vec<u8>, u32, u32)> {
    let decoded =
        image::load_from_memory_with_format(TRAY_ICON_PNG, image::ImageFormat::Png).ok()?;
    let rgba = decoded.into_rgba8();
    let (width, height) = rgba.dimensions();
    Some((rgba.into_raw(), width, height))
}

fn load_tray_icon() -> Option<tray_icon::Icon> {
    if let Some((rgba, width, height)) = decode_tray_rgba()
        && let Ok(icon) = tray_icon::Icon::from_rgba(rgba, width, height)
    {
        return Some(icon);
    }
    let fallback = [234u8, 88, 12, 255].repeat(16 * 16);
    tray_icon::Icon::from_rgba(fallback, 16, 16).ok()
}

pub fn start_tray_if_enabled(state: Arc<AppState>) {
    let enabled = state.config_snapshot().features.tray_enabled;
    if !enabled {
        return;
    }
    std::thread::Builder::new()
        .name("omni-tray".to_owned())
        .spawn(move || {
            if let Some(icon) = load_tray_icon() {
                let _tray = tray_icon::TrayIconBuilder::new()
                    .with_tooltip("Gemini Omni")
                    .with_icon(icon)
                    .build();
                loop {
                    std::thread::sleep(std::time::Duration::from_secs(60));
                }
            }
        })
        .ok();
}

#[cfg(test)]
mod tests {
    use super::decode_tray_rgba;

    #[test]
    fn tray_icon_decodes_to_square_rgba() {
        let (rgba, width, height) = decode_tray_rgba().expect("web/favicon.png must decode");
        assert!(width >= 32 && height >= 32 && width == height);
        assert_eq!(rgba.len(), (width * height * 4) as usize);
    }
}
