use crate::session_store::Store;
use crate::storage::{Hash, Result};
use billion_context::{Content, Message};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRecord {
    pub message: Message,
    pub hash: Hash,
    pub fingerprint: u64,
    pub bytes: usize,
    pub artifacts: Vec<String>,
}

fn payload(message: &Message) -> &str {
    match &message.content {
        Content::Text(text) | Content::Reasoning(text) => text,
        Content::ToolResult { content, .. } => content,
        Content::ToolCall { arguments, .. } => arguments,
    }
}

impl MessageRecord {
    pub fn new(message: &Message) -> Self {
        let text = payload(message);
        Self {
            message: message.clone().with_body(""),
            hash: Sha256::digest(text.as_bytes()).into(),
            fingerprint: message.fingerprint(),
            bytes: text.len(),
            artifacts: match &message.content {
                Content::ToolResult { .. } => Store::artifact_ids_in_text(text),
                _ => Vec::new(),
            },
        }
    }

    /// Fingerprints and artifact links are derived from these same bytes.
    pub fn matches(&self, message: &Message) -> bool {
        let body = payload(message);
        self.bytes == body.len()
            && self.message == message.clone().with_body("")
            && self.hash == Hash::from(Sha256::digest(body.as_bytes()))
    }

    pub fn decode(&self, compressed: &[u8]) -> Result<Message> {
        let bytes = zstd::bulk::decompress(compressed, self.bytes).map_err(|e| e.to_string())?;
        let text = std::str::from_utf8(&bytes).map_err(|e| e.to_string())?;
        Ok(self.message.clone().with_body(text))
    }
}

pub fn encode(message: &Message, encoder: &mut zstd::bulk::Compressor<'_>) -> Result<Vec<u8>> {
    encoder
        .compress(payload(message).as_bytes())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use billion_context::Role;

    #[test]
    fn shared_payload_round_trips_with_each_messages_metadata() {
        let text = r#"{ "path": "é [artifact a_123456]" }"#;
        let original = Message::text("m1", Role::User, text);
        let blob = encode(&original, &mut zstd::bulk::Compressor::new(1).unwrap()).unwrap();
        let hash = MessageRecord::new(&original).hash;
        for message in [
            original,
            Message::reasoning("m2", Role::Assistant, text),
            Message::tool_call("m3", "read", "c1", text),
            Message::tool_result("m4", "read", "c1", text).with_media_tokens(42),
        ] {
            let record = MessageRecord::new(&message);
            assert!(record.matches(&message));
            assert!(!record.matches(&message.clone().with_body(&text.replace('é', "è"))));
            assert_eq!(payload(&record.message), "");
            assert_eq!(record.hash, hash);
            assert_eq!(record.bytes, text.len());
            assert_eq!(
                record.artifacts.len(),
                usize::from(message.role == Role::Tool)
            );
            assert_eq!(record.decode(&blob).unwrap(), message);
        }
        let changed = Message::text("m1", Role::User, text.replace('é', "è"));
        assert_ne!(MessageRecord::new(&changed).hash, hash);
    }
}
