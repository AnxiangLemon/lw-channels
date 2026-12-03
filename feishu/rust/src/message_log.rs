use std::fmt;

use serde_json::Value;

const MAX_ID_CHARS: usize = 128;
const MAX_TEXT_CHARS: usize = 240;
const MAX_SEGMENTS: usize = 12;

pub fn id(value: &str) -> String {
    truncate(value, MAX_ID_CHARS)
}

pub fn preview(segments: &[Value]) -> impl fmt::Display + '_ {
    Preview(segments)
}

struct Preview<'a>(&'a [Value]);

impl fmt::Display for Preview<'_> {
    fn fmt(&self, output: &mut fmt::Formatter<'_>) -> fmt::Result {
        output.write_str("[")?;
        for (index, segment) in self.0.iter().take(MAX_SEGMENTS).enumerate() {
            if index > 0 {
                output.write_str(", ")?;
            }
            let data = segment.get("data").unwrap_or(segment);
            match segment["type"].as_str() {
                Some("text") => write!(
                    output,
                    "text({:?})",
                    text(data["text"].as_str().unwrap_or_default())
                )?,
                Some("at") => write!(
                    output,
                    "at({:?})",
                    id(data["target_id"].as_str().unwrap_or_default())
                )?,
                Some("quote") => write!(
                    output,
                    "quote({:?})",
                    id(data["origin_msg_id"].as_str().unwrap_or_default())
                )?,
                Some("image") => attachment(output, "image", data, "image_key")?,
                Some("file") => attachment(output, "file", data, "file_key")?,
                Some("voice" | "audio") => attachment(output, "voice", data, "file_key")?,
                Some("video" | "media") => attachment(output, "video", data, "file_key")?,
                Some("custom") if data["custom_type"] == "sticker" => {
                    attachment(output, "sticker", &data["extra"], "file_key")?;
                }
                Some("link") => output.write_str("link")?,
                _ => output.write_str("other")?,
            }
        }
        if self.0.len() > MAX_SEGMENTS {
            write!(output, ", … (+{})", self.0.len() - MAX_SEGMENTS)?;
        }
        output.write_str("]")
    }
}

fn attachment(
    output: &mut fmt::Formatter<'_>,
    kind: &str,
    data: &Value,
    key_field: &str,
) -> fmt::Result {
    let inline = data["base64"].is_string()
        || ["url", "file_id"].iter().any(|field| {
            data[*field].as_str().is_some_and(|value| {
                value.starts_with("base64://")
                    || (value.starts_with("data:") && value.contains(";base64,"))
            })
        });
    if inline {
        return write!(output, "{kind}(inline)");
    }
    let key = [key_field, "file_id"]
        .iter()
        .find_map(|field| data[*field].as_str().filter(|key| resource_key(key)));
    if let Some(key) = key {
        write!(output, "{kind}(key={key:?})")
    } else {
        output.write_str(kind)
    }
}

fn resource_key(key: &str) -> bool {
    key.len() <= MAX_ID_CHARS
        && (key.starts_with("img_") || key.starts_with("file_"))
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        || (key.len() == 36 && uuid::Uuid::parse_str(key).is_ok())
}

fn text(value: &str) -> String {
    let mut value = truncate(value, MAX_TEXT_CHARS);
    if let Some(start) = value.find("base64://") {
        value.truncate(start);
        value.push_str("[inline data]");
    } else if let Some(marker) = value.find(";base64,") {
        value.truncate(value[..marker].rfind("data:").unwrap_or(marker));
        value.push_str("[inline data]");
    }
    value
}

fn truncate(value: &str, limit: usize) -> String {
    match value.char_indices().nth(limit) {
        Some((end, _)) => format!("{}…", &value[..end]),
        None => value.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn preview_limits_and_escapes_untrusted_segment_fields() {
        let segments = [
            json!({"type": "text", "data": {"text": "你好\n\u{001b}[31m"}}),
            json!({"type": "at", "target_id": "ou_1"}),
            json!({"type": "file", "data": {"file_id": "file_v2_test", "name": "ignored-name"}}),
            json!({"type": "image", "data": {"url": "base64://AQID"}}),
            json!({"type": "image", "data": {"file_id": "secret-token"}}),
            json!({"type": "text", "text": "received base64://AAAA"}),
        ];
        let rendered = preview(&segments).to_string();
        assert!(rendered.contains(r#"text("你好\n\u{1b}[31m")"#));
        assert!(rendered.contains(r#"at("ou_1")"#));
        assert!(rendered.contains(r#"file(key="file_v2_test")"#));
        assert!(rendered.contains("image(inline)"));
        assert!(rendered.contains("received [inline data]"));
        for omitted in [
            "ignored-name",
            "AQID",
            "secret-token",
            "AAAA",
            "\n",
            "\u{001b}",
        ] {
            assert!(!rendered.contains(omitted));
        }

        let oversized = vec![json!({"type": "text", "text": "字".repeat(400)}); 13];
        let rendered = preview(&oversized).to_string();
        assert!(rendered.ends_with("… (+1)]"));
        assert_eq!(rendered.matches(&"字".repeat(MAX_TEXT_CHARS)).count(), 12);
        assert!(!rendered.contains(&"字".repeat(MAX_TEXT_CHARS + 1)));
    }
}
