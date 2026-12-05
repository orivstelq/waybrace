use axum::body::Bytes;

use crate::api_error::ApiError;

pub(crate) enum Event {
    Data(Vec<u8>),
    Heartbeat,
}

#[derive(Default)]
enum EventType {
    #[default]
    Message,
    Heartbeat,
    Unsupported,
}

pub(crate) struct Framer {
    line: Vec<u8>,
    data: Vec<u8>,
    has_data: bool,
    kind: EventType,
    size: usize,
    limit: usize,
}

impl Framer {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            line: Vec::new(),
            data: Vec::new(),
            has_data: false,
            kind: EventType::Message,
            size: 0,
            limit,
        }
    }

    pub(crate) fn next(&mut self, input: &mut Bytes) -> Result<Option<Event>, ApiError> {
        while !input.is_empty() {
            let newline = input.iter().position(|&byte| byte == b'\n');
            let len = newline.map_or(input.len(), |index| index + 1);
            self.size = self
                .size
                .checked_add(len)
                .filter(|&size| size <= self.limit)
                .ok_or(ApiError::UpstreamResponse)?;
            let part = input.split_to(len);
            let Some(index) = newline else {
                self.line.extend_from_slice(&part);
                break;
            };
            self.line.extend_from_slice(&part[..index]);
            if self.line.last() == Some(&b'\r') {
                self.line.pop();
            }
            let line = std::str::from_utf8(&self.line).map_err(|_| ApiError::UpstreamResponse)?;
            if line.is_empty() {
                self.size = 0;
                let has_data = std::mem::take(&mut self.has_data);
                let kind = std::mem::take(&mut self.kind);
                if has_data {
                    let data = std::mem::take(&mut self.data);
                    return match kind {
                        EventType::Message => Ok(Some(Event::Data(data))),
                        EventType::Heartbeat => Ok(Some(Event::Heartbeat)),
                        EventType::Unsupported => Err(ApiError::UpstreamResponse),
                    };
                }
                continue;
            }
            let (field, value) = line.split_once(':').unwrap_or((line, ""));
            let value = value.strip_prefix(' ').unwrap_or(value);
            match field {
                "data" => {
                    if self.has_data {
                        self.data.push(b'\n');
                    }
                    self.has_data = true;
                    self.data.extend_from_slice(value.as_bytes());
                }
                "event" => {
                    self.kind = match value {
                        "" | "message" => EventType::Message,
                        "ping" | "heartbeat" | "keepalive" | "keep-alive" => EventType::Heartbeat,
                        _ => EventType::Unsupported,
                    };
                }
                _ => {}
            }
            self.line.clear();
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_utf8_multiline_crlf_and_batched_events() {
        let mut parser = Framer::new(128);
        let mut chunk = Bytes::from_static(b": comment\r\n\r\ndata: caf\xc3");
        assert!(parser.next(&mut chunk).unwrap().is_none());
        let mut chunk = Bytes::from_static(b"\xa9\r\ndata: line\r\n\r\ndata: next\n\n");
        let Some(Event::Data(event)) = parser.next(&mut chunk).unwrap() else {
            panic!("expected data")
        };
        assert_eq!(event, "café\nline".as_bytes());
        let Some(Event::Data(event)) = parser.next(&mut chunk).unwrap() else {
            panic!("expected data")
        };
        assert_eq!(event, b"next");
        assert!(chunk.is_empty());
    }

    #[test]
    fn frame_limit_applies_across_reads_and_to_non_data_fields() {
        let mut parser = Framer::new(10);
        assert!(
            parser
                .next(&mut Bytes::from_static(b": 12345"))
                .unwrap()
                .is_none()
        );
        assert!(parser.next(&mut Bytes::from_static(b"6789")).is_err());
    }

    #[test]
    fn recognized_heartbeat_skips_arbitrary_data_and_invalid_utf8_fails() {
        let mut parser = Framer::new(128);
        assert!(matches!(
            parser
                .next(&mut Bytes::from_static(b"event: ping\ndata: ping\n\n"))
                .unwrap(),
            Some(Event::Heartbeat)
        ));
        assert!(
            parser
                .next(&mut Bytes::from_static(b"data: \xff\n\n"))
                .is_err()
        );
    }
}
