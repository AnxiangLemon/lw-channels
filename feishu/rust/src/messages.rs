use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Map, Value};

use crate::host::Inbound;

pub fn map_event(account_id: &str, payload: &Value) -> Result<Option<Inbound>> {
    if payload["header"]["event_type"] != "im.message.receive_v1" {
        return Ok(None);
    }

    let event = &payload["event"];
    let sender = &event["sender"];
    let message = &event["message"];
    if matches!(
        string(sender, "sender_type"),
        Some("app" | "bot" | "system")
    ) {
        return Ok(None);
    }
    let (chat_type, to) = match string(message, "chat_type") {
        Some("p2p") => ("private", account_id),
        Some("group" | "topic") => ("group", required(message, "chat_id")?),
        _ => return Ok(None),
    };
    let from = required(&sender["sender_id"], "open_id")?;
    let msg_id = required(message, "message_id")?;
    let message_type = required(message, "message_type")?;
    let content = match message.get("content") {
        Some(Value::String(encoded)) => {
            serde_json::from_str::<Value>(encoded).context("invalid Feishu message content")?
        }
        Some(Value::Object(_)) => message["content"].clone(),
        _ => Value::Null,
    };
    let mentions = message["mentions"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    let mut segments = Vec::new();
    if let Some(parent_id) = string(message, "parent_id") {
        segments.push(segment("quote", json!({"origin_msg_id": parent_id})));
    }
    let start_of_body = segments.len();
    match message_type {
        "text" => append_text_with_mentions(&mut segments, required_text(&content)?, mentions),
        "post" => append_post(&mut segments, &content, mentions),
        "image" => append_image(&mut segments, &content),
        "audio" => append_file(&mut segments, "voice", &content),
        "media" | "video" => append_file(&mut segments, "video", &content),
        "file" => append_file(&mut segments, "file", &content),
        _ => {}
    }
    if segments.len() == start_of_body {
        let extra = if message_type == "sticker" {
            json!({"file_id": string(&content, "file_key")})
        } else {
            Value::Null
        };
        segments.push(custom(message_type, extra));
    }

    let mut raw = Map::new();
    for key in [
        "chat_id",
        "message_type",
        "parent_id",
        "root_id",
        "thread_id",
    ] {
        if let Some(value) = string(message, key) {
            raw.insert(key.into(), json!(value));
        }
    }
    if let Some(value) = string(sender, "sender_type") {
        raw.insert("sender_type".into(), json!(value));
    }
    if let Some(value) = string(&payload["header"], "event_id") {
        raw.insert("event_id".into(), json!(value));
    }
    let time = &message["create_time"];
    let timestamp = integer(time).map(|value| value.div_euclid(1000));

    Ok(Some(Inbound {
        account_id: account_id.to_owned(),
        msg_id: msg_id.to_owned(),
        chat_type,
        from: from.to_owned(),
        to: to.to_owned(),
        timestamp,
        segments,
        raw: Value::Object(raw),
    }))
}

fn string<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key)?.as_str().filter(|text| !text.is_empty())
}

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    string(value, key).with_context(|| format!("Feishu message is missing {key}"))
}

fn required_text(value: &Value) -> Result<&str> {
    value["text"]
        .as_str()
        .context("message text must be a string")
}

fn integer(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| value.as_str()?.parse().ok())
}

fn segment(kind: &str, data: Value) -> Value {
    json!({"type": kind, "data": data})
}

fn custom(kind: &str, extra: Value) -> Value {
    segment(
        "custom",
        json!({"platform": "feishu", "custom_type": kind, "extra": extra}),
    )
}

fn push_text(segments: &mut Vec<Value>, text: &str) {
    if !text.is_empty() {
        segments.push(segment("text", json!({"text": text})));
    }
}

fn push_mention(segments: &mut Vec<Value>, target: &str) {
    segments.push(segment("at", json!({"target_id": target})));
}

fn mention_target(mention: &Value) -> Option<&str> {
    let id = &mention["id"];
    string(id, "open_id")
        .or_else(|| string(id, "union_id"))
        .or_else(|| string(id, "user_id"))
        .or_else(|| id.as_str().filter(|id| !id.is_empty()))
        .or_else(|| (mention["key"] == "@_all").then_some("all"))
        .map(|id| if id == "@_all" { "all" } else { id })
}

fn append_text_with_mentions(segments: &mut Vec<Value>, text: &str, mentions: &[Value]) {
    let mut cursor = 0;
    for (start, _) in text.match_indices("@_") {
        if start < cursor {
            continue;
        }
        let remaining = &text[start..];
        let found = mentions
            .iter()
            .filter_map(|mention| Some((string(mention, "key")?, mention_target(mention)?)))
            .filter(|(key, _)| {
                remaining.strip_prefix(*key).is_some_and(|suffix| {
                    !key.ends_with(|character: char| character.is_ascii_digit())
                        || !suffix.starts_with(|character: char| character.is_ascii_digit())
                })
            })
            .max_by_key(|(key, _)| key.len());
        if let Some((key, target)) = found {
            push_text(segments, &text[cursor..start]);
            push_mention(segments, target);
            cursor = start + key.len();
        }
    }
    push_text(segments, &text[cursor..]);
}

fn append_image(segments: &mut Vec<Value>, content: &Value) {
    if let Some(id) = string(content, "image_key") {
        segments.push(segment("image", json!({"file_id": id})));
    }
}

fn append_file(segments: &mut Vec<Value>, kind: &str, content: &Value) {
    if let Some(id) = string(content, "file_key") {
        let data = if kind == "file" {
            json!({"file_id": id, "name": string(content, "file_name").unwrap_or(id),
                "size": integer(&content["file_size"])})
        } else {
            json!({"file_id": id})
        };
        segments.push(segment(kind, data));
    }
}

fn post_content(content: &Value) -> &Value {
    if content["content"].is_array() {
        return content;
    }
    ["zh_cn", "en_us"]
        .into_iter()
        .filter_map(|locale| content.get(locale))
        .chain(content.as_object().into_iter().flat_map(Map::values))
        .find(|localized| localized["content"].is_array())
        .unwrap_or(content)
}

fn append_post(segments: &mut Vec<Value>, content: &Value, mentions: &[Value]) {
    let content = post_content(content);
    if let Some(title) = string(content, "title") {
        push_text(segments, title);
        push_text(segments, "\n");
    }
    if let Some(paragraphs) = content["content"].as_array() {
        for (index, paragraph) in paragraphs.iter().enumerate() {
            if index > 0 {
                push_text(segments, "\n");
            }
            match paragraph.as_array() {
                Some(elements) => {
                    for element in elements {
                        append_post_element(segments, element, mentions);
                    }
                }
                None => append_post_element(segments, paragraph, mentions),
            }
        }
    }
}

fn append_post_element(segments: &mut Vec<Value>, element: &Value, mentions: &[Value]) {
    match string(element, "tag") {
        Some("text" | "md" | "code_block") => {
            if let Some(text) = string(element, "text") {
                append_text_with_mentions(segments, text, mentions);
            }
        }
        Some("a") => {
            if let Some(url) = string(element, "href") {
                segments.push(segment(
                    "link",
                    json!({"url": url,
                    "title": string(element, "text").unwrap_or(url), "description": ""}),
                ));
            } else if let Some(text) = string(element, "text") {
                push_text(segments, text);
            }
        }
        Some("at") => {
            if let Some(id) = string(element, "user_id") {
                let resolved = mentions.iter().find_map(|mention| {
                    (mention["key"] == id)
                        .then(|| mention_target(mention))
                        .flatten()
                });
                match resolved {
                    Some(target) => push_mention(segments, target),
                    None if id == "@_all" => push_mention(segments, "all"),
                    None if id.starts_with("@_") => push_text(segments, id),
                    None => push_mention(segments, id),
                }
            }
        }
        Some("img") => append_image(segments, element),
        Some("media") => append_file(segments, "video", element),
        Some("emotion") => segments.push(custom(
            "emotion",
            json!({"emoji_type": string(element, "emoji_type")}),
        )),
        Some("hr") => push_text(segments, "---"),
        Some(tag) => segments.push(custom("post_element", json!({"tag": tag}))),
        None => {}
    }
}

#[derive(Debug)]
pub struct Outbound {
    pub message_type: &'static str,
    pub content: Value,
    pub reply_to: Option<String>,
}

enum Element<'a> {
    Text(&'a str),
    At(&'a str),
    Link {
        url: &'a str,
        title: &'a str,
    },
    Image(&'a str),
    Video {
        file: &'a str,
        cover: Option<&'a str>,
    },
    Attachment {
        message_type: &'static str,
        file: &'a str,
    },
}

pub fn encode_outbound(segments: &[Value]) -> Result<Outbound> {
    let mut reply_to = None;
    let mut elements = Vec::new();
    for value in segments {
        let kind = required(value, "type")?;
        let data = value.get("data").unwrap_or(value);
        let element = match kind {
            "quote" => {
                let id = required(data, "origin_msg_id")?;
                ensure!(reply_to.is_none(), "Feishu messages accept one quote");
                reply_to = Some(id.to_owned());
                continue;
            }
            "text" => {
                let text = required_text(data)?;
                if text.is_empty() {
                    continue;
                }
                Element::Text(text)
            }
            "at" => Element::At(required(data, "target_id")?),
            "link" => {
                let url = required(data, "url")?;
                Element::Link {
                    url,
                    title: string(data, "title").unwrap_or(url),
                }
            }
            "image" => Element::Image(media_key(data, "image_key")?),
            "video" | "media" => Element::Video {
                file: media_key(data, "file_key")?,
                cover: string(data, "image_key"),
            },
            "voice" | "audio" => Element::Attachment {
                message_type: "audio",
                file: media_key(data, "file_key")?,
            },
            "file" => Element::Attachment {
                message_type: "file",
                file: media_key(data, "file_key")?,
            },
            _ => bail!("unsupported Feishu outbound segment: {kind}"),
        };
        elements.push(element);
    }

    let (message_type, content) = match elements.as_slice() {
        [] => bail!("Feishu message has no sendable content"),
        [Element::Image(image)] => ("image", json!({"image_key": image})),
        [Element::Video { file, cover }] => ("media", video_content(file, *cover)),
        [Element::Attachment { message_type, file }] => (*message_type, json!({"file_key": file})),
        _ if elements.iter().all(|element| match element {
            Element::Text(text) => !text.contains('<'),
            Element::At(id) => id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte)),
            _ => false,
        }) =>
        {
            ("text", plain_text(&elements))
        }
        _ => ("post", rich_post(&elements)?),
    };
    Ok(Outbound {
        message_type,
        content,
        reply_to,
    })
}

fn media_key<'a>(data: &'a Value, field: &str) -> Result<&'a str> {
    string(data, field)
        .or_else(|| string(data, "file_id"))
        .with_context(|| format!("Feishu media segment requires `{field}` or `file_id`"))
}

fn plain_text(elements: &[Element<'_>]) -> Value {
    let mut result = String::new();
    for element in elements {
        match element {
            Element::Text(text) => result.push_str(text),
            Element::At(id) => {
                result.push_str("<at user_id=\"");
                result.push_str(id);
                result.push_str("\"></at>");
            }
            _ => unreachable!("plain text elements are validated by the caller"),
        }
    }
    json!({"text": result})
}

fn video_content(file: &str, cover: Option<&str>) -> Value {
    match cover {
        Some(cover) => json!({"file_key": file, "image_key": cover}),
        None => json!({"file_key": file}),
    }
}

fn rich_post(elements: &[Element<'_>]) -> Result<Value> {
    let mut paragraphs = Vec::new();
    let mut line = Vec::new();
    for element in elements {
        let media = match element {
            Element::Text(text) => {
                line.push(json!({"tag": "text", "text": text}));
                continue;
            }
            Element::At(id) => {
                line.push(json!({"tag": "at", "user_id": id}));
                continue;
            }
            Element::Link { url, title } => {
                line.push(json!({"tag": "a", "text": title, "href": url}));
                continue;
            }
            Element::Image(image) => json!({"tag": "img", "image_key": image}),
            Element::Video { file, cover } => {
                let mut video = video_content(file, *cover);
                video["tag"] = json!("media");
                video
            }
            Element::Attachment { .. } => {
                bail!("Feishu voice and file messages must be sent separately")
            }
        };
        if !line.is_empty() {
            paragraphs.push(std::mem::take(&mut line));
        }
        paragraphs.push(vec![media]);
    }
    if !line.is_empty() {
        paragraphs.push(line);
    }
    Ok(json!({"zh_cn": {"content": paragraphs}}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(chat_type: &str, message_type: &str, content: Value) -> Value {
        json!({"schema": "2.0",
            "header": {"event_type": "im.message.receive_v1", "event_id": "event_1", "token": "hidden"},
            "event": {
                "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_sender"}},
                "message": {"chat_type": chat_type, "chat_id": "oc_chat", "message_type": message_type,
                    "message_id": "om_msg", "create_time": "1732450005123", "content": content.to_string()}
            }
        })
    }

    #[test]
    fn private_addressing_and_raw_allowlist() {
        let private = event("p2p", "text", json!({"text": "你好"}));
        let mapped = map_event("cli_bot", &private).unwrap().unwrap();
        assert_eq!(
            (mapped.chat_type, mapped.from.as_str(), mapped.to.as_str()),
            ("private", "ou_sender", "cli_bot")
        );
        assert_eq!(mapped.timestamp, Some(1732450005));
        assert_eq!(mapped.msg_id, "om_msg");
        assert_eq!(mapped.segments, [segment("text", json!({"text": "你好"}))]);
        assert_eq!(
            mapped.raw,
            json!({"chat_id": "oc_chat", "message_type": "text",
            "sender_type": "user", "event_id": "event_1"})
        );
    }

    #[test]
    fn group_mentions_do_not_consume_unknown_placeholders() {
        let mut group = event(
            "group",
            "text",
            json!({"text": "hello @_user_1 / @_user_12 @_all!"}),
        );
        group["event"]["message"]["parent_id"] = json!("om_parent");
        group["event"]["message"]["mentions"] = json!([
            {"key": "@_user_1", "id": {"open_id": "ou_bot"}},
            {"key": "@_all"}
        ]);
        let mapped = map_event("cli_bot", &group).unwrap().unwrap();
        assert_eq!((mapped.chat_type, mapped.to.as_str()), ("group", "oc_chat"));
        assert_eq!(
            mapped.segments,
            [
                segment("quote", json!({"origin_msg_id": "om_parent"})),
                segment("text", json!({"text": "hello "})),
                segment("at", json!({"target_id": "ou_bot"})),
                segment("text", json!({"text": " / @_user_12 "})),
                segment("at", json!({"target_id": "all"})),
                segment("text", json!({"text": "!"}))
            ]
        );
    }

    #[test]
    fn localized_post_and_inbound_files_map_to_standard_segments() {
        let post = event(
            "group",
            "post",
            json!({"zh_cn": {"content": [[
                {"tag": "a", "href": "https://open.feishu.cn", "text": "飞书"},
                {"tag": "at", "user_id": "ou_other"}, {"tag": "img", "image_key": "img_logo"}
            ]]}}),
        );
        let mapped = map_event("cli_bot", &post).unwrap().unwrap();
        assert_eq!(mapped.segments[0]["type"], "link");
        assert_eq!(mapped.segments[1]["data"]["target_id"], "ou_other");
        assert_eq!(
            mapped.segments[2],
            segment("image", json!({"file_id": "img_logo"}))
        );

        let file = event(
            "p2p",
            "file",
            json!({"file_key": "file_test", "file_size": "17"}),
        );
        let mapped = map_event("cli_bot", &file).unwrap().unwrap();
        assert_eq!(
            mapped.segments,
            [segment(
                "file",
                json!({"file_id": "file_test", "name": "file_test", "size": 17})
            )]
        );
    }

    #[test]
    fn app_sender_is_not_relayed() {
        let mut inbound = event("p2p", "text", json!({"text": "hello"}));
        inbound["event"]["sender"]["sender_type"] = json!("app");
        assert!(map_event("cli_bot", &inbound).unwrap().is_none());
    }

    #[test]
    fn text_and_mention_support_native_reply() {
        let outbound = encode_outbound(&[
            json!({"type": "quote", "origin_msg_id": "om_parent"}),
            segment("at", json!({"target_id": "ou_user"})),
            segment("text", json!({"text": " 你好"})),
        ])
        .unwrap();
        assert_eq!(outbound.reply_to.as_deref(), Some("om_parent"));
        assert_eq!(outbound.message_type, "text");
        assert_eq!(
            outbound.content,
            json!({"text": "<at user_id=\"ou_user\"></at> 你好"})
        );
    }

    #[test]
    fn rich_post_keeps_media_in_independent_paragraphs() {
        let outbound = encode_outbound(&[
            segment("text", json!({"text": "<example>"})),
            segment("image", json!({"file_id": "img_example"})),
            segment("at", json!({"target_id": "all"})),
            segment(
                "video",
                json!({"file_key": "file_video", "image_key": "img_cover"}),
            ),
        ])
        .unwrap();
        assert_eq!(outbound.message_type, "post");
        assert_eq!(
            outbound.content,
            json!({"zh_cn": {"content": [
                [{"tag": "text", "text": "<example>"}],
                [{"tag": "img", "image_key": "img_example"}],
                [{"tag": "at", "user_id": "all"}],
                [{"tag": "media", "file_key": "file_video", "image_key": "img_cover"}]
            ]}})
        );
    }

    #[test]
    fn standalone_attachments_and_invalid_combinations() {
        let audio = segment("voice", json!({"file_id": "file_voice"}));
        let result = encode_outbound(std::slice::from_ref(&audio)).unwrap();
        assert_eq!(result.message_type, "audio");
        assert_eq!(result.content, json!({"file_key": "file_voice"}));
        assert!(encode_outbound(&[audio, segment("text", json!({"text": "hi"}))]).is_err());
        assert!(encode_outbound(&[segment("quote", json!({"origin_msg_id": "om_a"}))]).is_err());
    }
}
