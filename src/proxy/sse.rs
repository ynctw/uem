use super::MAX_SSE_LINE_BYTES;
use serde_json::Value;

#[derive(Default)]
pub(super) struct SseUsageParser {
    buf: Vec<u8>,
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
}

impl SseUsageParser {
    pub(super) fn feed(&mut self, chunk: &[u8]) {
        for &b in chunk {
            if b == b'\n' {
                self.process_line();
                self.buf.clear();
            } else if self.buf.len() < MAX_SSE_LINE_BYTES {
                self.buf.push(b);
            }
        }
    }

    pub(super) fn finish(&mut self) {
        if !self.buf.is_empty() {
            self.process_line();
            self.buf.clear();
        }
    }

    fn process_line(&mut self) {
        let Ok(line) = std::str::from_utf8(&self.buf) else {
            return;
        };
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("data:") else {
            return;
        };
        let payload = rest.trim();
        if payload.is_empty() || payload == "[DONE]" || !payload.contains("\"usage\"") {
            return;
        }
        if let Ok(v) = serde_json::from_str::<Value>(payload) {
            if let Some(u) = v.get("usage") {
                self.prompt_tokens = u
                    .get("prompt_tokens")
                    .and_then(|x| x.as_u64())
                    .or(self.prompt_tokens);
                self.completion_tokens = u
                    .get("completion_tokens")
                    .and_then(|x| x.as_u64())
                    .or(self.completion_tokens);
            }
        }
    }
}
