use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde_json::{Value, json};

#[derive(Debug, Clone, Default)]
pub struct BardAppMetadata {
    pub mode_id: Option<String>,
    pub mode_category: Option<i64>,
    pub thinking_level: Option<i64>,
    pub is_temporary_chat: bool,
    pub gemini_bl: Option<String>,
    pub mode_variant_id: Option<String>,
    pub routing_variant_id: Option<String>,
    pub locale: Option<String>,
}

fn push_varint(buf: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7F) as u8;
        v >>= 7;
        if v == 0 {
            buf.push(b);
            break;
        } else {
            buf.push(b | 0x80);
        }
    }
}

fn push_pb_varint(buf: &mut Vec<u8>, field: u32, val: u64) {
    push_varint(buf, (field << 3) as u64);
    push_varint(buf, val);
}

fn push_pb_bytes(buf: &mut Vec<u8>, field: u32, data: &[u8]) {
    push_varint(buf, ((field << 3) | 2) as u64);
    push_varint(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

fn push_pb_str(buf: &mut Vec<u8>, field: u32, s: &str) {
    push_pb_bytes(buf, field, s.as_bytes());
}

impl BardAppMetadata {
    /// Encodes `BardApplicationMetadata` into base64 protobuf wire format
    /// for the `x-goog-ext-525001261-bin` header (aligned with Gemini Web 2026).
    pub fn encode_525001261_bin(&self) -> String {
        let mut buf = Vec::with_capacity(160);
        push_pb_varint(&mut buf, 1, 1); // requestSource = 1 (Web)
        if let Some(ref mid) = self.mode_id
            && !mid.trim().is_empty()
        {
            push_pb_str(&mut buf, 5, mid.trim());
        }
        let loc = self
            .locale
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("en");
        push_pb_str(&mut buf, 7, loc);
        push_pb_varint(&mut buf, 8, u64::from(self.is_temporary_chat));

        let mut caps = Vec::with_capacity(16);
        for cap in [4u64, 33, 22, 5, 6, 8, 16, 19, 20, 38, 41] {
            push_varint(&mut caps, cap);
        }
        push_pb_bytes(&mut buf, 9, &caps);
        push_pb_varint(&mut buf, 12, 2);

        if let Some(mc) = self.mode_category
            && mc > 0
        {
            push_pb_varint(&mut buf, 15, mc as u64);
        }
        if let Some(tl) = self.thinking_level
            && tl > 0
        {
            push_pb_varint(&mut buf, 16, tl as u64);
        }
        let req_uuid = uuid::Uuid::new_v4().to_string().to_ascii_uppercase();
        push_pb_str(&mut buf, 17, &req_uuid);
        if let Some(ref bl) = self.gemini_bl
            && !bl.trim().is_empty()
        {
            let mut sub = Vec::with_capacity(bl.len() + 8);
            push_pb_str(&mut sub, 1, bl.trim());
            sub.extend_from_slice(&[0x2a, 0x02, 0x08, 0x03]);
            push_pb_bytes(&mut buf, 18, &sub);
        }
        if let Some(ref mv) = self.mode_variant_id
            && !mv.trim().is_empty()
        {
            push_pb_str(&mut buf, 25, mv.trim());
        }
        if let Some(ref rv) = self.routing_variant_id
            && !rv.trim().is_empty()
        {
            push_pb_str(&mut buf, 26, rv.trim());
        }
        push_pb_str(&mut buf, 28, "Asia/Jakarta");
        push_pb_bytes(&mut buf, 29, &[0x08, 0x01, 0x28, 0x01]);

        B64.encode(&buf)
    }

    /// Encodes `BardApplicationMetadata` as a 1-based JSPB JSON array
    /// for the `x-goog-ext-525001261-jspb` header (used on `StreamGenerate`).
    pub fn encode_525001261_jspb(&self) -> String {
        let mut arr: Vec<Value> = vec![Value::Null; 26];
        arr[0] = json!(1);
        if let Some(ref mid) = self.mode_id
            && !mid.trim().is_empty()
        {
            arr[4] = json!(mid.trim());
        }
        arr[6] = json!("en-US");
        arr[7] = json!(if self.is_temporary_chat { 1 } else { 0 });
        arr[8] = json!([4, 33]);
        if let Some(mc) = self.mode_category
            && mc > 0
        {
            arr[14] = json!(mc);
        }
        if let Some(tl) = self.thinking_level
            && tl > 0
        {
            arr[15] = json!(tl);
        }
        if let Some(ref bl) = self.gemini_bl
            && !bl.trim().is_empty()
        {
            arr[17] = json!([bl.trim()]);
        }
        if let Some(ref mv) = self.mode_variant_id
            && !mv.trim().is_empty()
        {
            arr[24] = json!(mv.trim());
        }
        if let Some(ref rv) = self.routing_variant_id
            && !rv.trim().is_empty()
        {
            arr[25] = json!(rv.trim());
        }
        while arr.last() == Some(&Value::Null) {
            arr.pop();
        }
        serde_json::to_string(&arr).unwrap_or_else(|_| "[1]".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_525001261_bin_and_jspb() {
        let meta = BardAppMetadata {
            mode_id: Some("56fdd199312815e2".to_owned()),
            mode_category: Some(1),
            thinking_level: Some(4),
            is_temporary_chat: true,
            gemini_bl: Some("boq_test_bl".to_owned()),
            mode_variant_id: None,
            routing_variant_id: None,
            locale: None,
        };
        let b64 = meta.encode_525001261_bin();
        let raw = B64.decode(&b64).expect("valid base64");
        // Verify field 1 (0x08 0x01), field 5 (0x2a 0x10 "56fdd199312815e2"),
        // field 15 (0x78 0x01), field 16 (0x80 0x01 0x04)
        assert!(raw.starts_with(&[0x08, 0x01, 0x2a, 0x10]));
        assert!(raw.windows(5).any(|w| w == [0x78, 0x01, 0x80, 0x01, 0x04]));

        let jspb = meta.encode_525001261_jspb();
        let parsed: Vec<Value> = serde_json::from_str(&jspb).unwrap();
        assert_eq!(parsed.len(), 18);
        assert_eq!(parsed[0], json!(1));
        assert_eq!(parsed[4], json!("56fdd199312815e2"));
        assert_eq!(parsed[6], json!("en-US"));
        assert_eq!(parsed[7], json!(1));
        assert_eq!(parsed[8], json!([4, 33]));
        assert_eq!(parsed[14], json!(1));
        assert_eq!(parsed[15], json!(4));
        assert_eq!(parsed[17], json!(["boq_test_bl"]));
    }
}
