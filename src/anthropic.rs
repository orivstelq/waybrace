use serde::{Deserialize, Serialize};

use crate::{
    chat::{ChatRequest, Message, Role},
    failure::{Failure, FailureKind as F},
    provider::{Completion, FinishReason, StreamEvent, UsageEvidence},
};

#[derive(Serialize)]
struct Payload<'a> {
    model: &'a str,
    messages: &'a [Message],
    #[serde(skip_serializing_if = "Vec::is_empty")]
    system: Vec<SystemText<'a>>,
    max_tokens: u32,
    stream: bool,
}

#[derive(Serialize)]
struct SystemText<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    text: &'a str,
}

pub(crate) fn payload<'a>(
    request: &'a ChatRequest,
    model: &'a str,
    max_tokens: u32,
) -> impl Serialize + 'a {
    let system_end = request
        .messages
        .iter()
        .take_while(|message| message.role == Role::System)
        .count();
    let (system, messages) = request.messages.split_at(system_end);
    Payload {
        model,
        messages,
        max_tokens,
        stream: request.stream,
        system: system
            .iter()
            .map(|message| SystemText {
                kind: "text",
                text: &message.content,
            })
            .collect(),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct Usage {
    input_tokens: Option<u64>,
    pub(crate) output_tokens: Option<u64>,
    cache_creation_input_tokens: Option<u64>,
    cache_read_input_tokens: Option<u64>,
    cache_creation: Option<CacheCreation>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
struct CacheCreation {
    ephemeral_5m_input_tokens: Option<u64>,
    ephemeral_1h_input_tokens: Option<u64>,
}

fn cumulative(previous: &mut Option<u64>, reported: Option<u64>) -> Result<(), Failure> {
    if let Some(reported) = reported {
        if previous.is_some_and(|value| value > reported) {
            return Err(F::Malformed.into());
        }
        *previous = Some(reported);
    }
    Ok(())
}

impl Usage {
    fn update(&mut self, incoming: Self) -> Result<(), Failure> {
        cumulative(&mut self.input_tokens, incoming.input_tokens)?;
        cumulative(&mut self.output_tokens, incoming.output_tokens)?;
        cumulative(
            &mut self.cache_creation_input_tokens,
            incoming.cache_creation_input_tokens,
        )?;
        cumulative(
            &mut self.cache_read_input_tokens,
            incoming.cache_read_input_tokens,
        )?;
        if let Some(cache) = incoming.cache_creation {
            let stored = self
                .cache_creation
                .get_or_insert_with(CacheCreation::default);
            cumulative(
                &mut stored.ephemeral_5m_input_tokens,
                cache.ephemeral_5m_input_tokens,
            )?;
            cumulative(
                &mut stored.ephemeral_1h_input_tokens,
                cache.ephemeral_1h_input_tokens,
            )?;
        }
        Ok(())
    }

    fn creation_total(self) -> Option<u64> {
        let breakdown = match self.cache_creation {
            Some(CacheCreation {
                ephemeral_5m_input_tokens: Some(short),
                ephemeral_1h_input_tokens: Some(long),
            }) => Some(short.checked_add(long)?),
            _ => None,
        };
        match (
            self.cache_creation_input_tokens,
            self.cache_creation,
            breakdown,
        ) {
            (Some(total), _, Some(sum)) if total != sum => None,
            (Some(total), _, _) => Some(total),
            (None, Some(_), sum) => sum,
            (None, None, _) => Some(0),
        }
    }

    pub(crate) fn prompt_total(self) -> Option<u64> {
        self.input_tokens?
            .checked_add(self.creation_total()?)?
            .checked_add(self.cache_read_input_tokens.unwrap_or(0))
    }

    pub(crate) fn categories(self) -> Option<(u64, u64, u64)> {
        if self.cache_creation_input_tokens.is_none() && self.cache_creation.is_none() {
            return None;
        }
        Some((
            self.input_tokens?,
            self.cache_read_input_tokens?,
            self.creation_total()?,
        ))
    }
}

fn finish(reason: &str) -> Result<FinishReason, Failure> {
    match reason {
        "end_turn" | "stop_sequence" => Ok(FinishReason::Stop),
        "max_tokens" => Ok(FinishReason::Length),
        _ => Err(F::Unsupported.into()),
    }
}

#[derive(Deserialize)]
struct MessageReply {
    role: String,
    content: Vec<TextBlock>,
    stop_reason: Option<String>,
    #[serde(default)]
    usage: Usage,
}

#[derive(Deserialize)]
struct TextBlock {
    #[serde(rename = "type")]
    kind: String,
    text: Option<String>,
    citations: Option<Vec<serde::de::IgnoredAny>>,
}

impl TextBlock {
    fn text(self, expected_kind: &str) -> Result<String, Failure> {
        if self.kind != expected_kind || self.citations.is_some_and(|values| !values.is_empty()) {
            return Err(F::Unsupported.into());
        }
        self.text.ok_or_else(|| F::Malformed.into())
    }
}

pub(crate) fn extract_usage(bytes: &[u8]) -> UsageEvidence {
    #[derive(Deserialize)]
    struct Envelope {
        usage: Option<Usage>,
    }
    serde_json::from_slice::<Envelope>(bytes)
        .ok()
        .and_then(|envelope| envelope.usage)
        .filter(|usage| *usage != Usage::default())
        .map_or(UsageEvidence::Unknown, UsageEvidence::Anthropic)
}

pub(crate) fn complete(bytes: &[u8]) -> Result<Completion, Failure> {
    let reply: MessageReply = serde_json::from_slice(bytes).map_err(|_| F::Malformed)?;
    if reply.role != "assistant" {
        return Err(F::Malformed.into());
    }
    let finish = finish(reply.stop_reason.as_deref().ok_or(F::Malformed)?)?;
    let mut text = String::new();
    for block in reply.content {
        text.push_str(&block.text("text")?);
    }
    Ok(Completion {
        text,
        finish,
        usage: UsageEvidence::Anthropic(reply.usage),
    })
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireEvent {
    MessageStart {
        message: MessageReply,
    },
    ContentBlockStart {
        index: usize,
        content_block: TextBlock,
    },
    ContentBlockDelta {
        index: usize,
        delta: TextBlock,
    },
    ContentBlockStop {
        index: usize,
    },
    MessageDelta {
        delta: StopDelta,
        #[serde(default)]
        usage: Usage,
    },
    MessageStop,
    Ping,
    Error {
        error: WireError,
    },
    #[serde(other)]
    Unknown,
}

#[derive(Deserialize)]
struct StopDelta {
    stop_reason: Option<String>,
}

#[derive(Deserialize)]
struct WireError {
    #[serde(rename = "type")]
    kind: String,
}

impl WireError {
    fn failure(&self) -> Failure {
        match self.kind.as_str() {
            "overloaded_error" | "api_error" => F::Server,
            "rate_limit_error" => F::Throttled,
            "authentication_error" | "permission_error" => F::Authentication,
            "invalid_request_error" | "not_found_error" => F::Capability,
            _ => F::Malformed,
        }
        .into()
    }
}

#[derive(Default)]
enum Phase {
    #[default]
    Start,
    Blocks {
        next: usize,
        active: bool,
    },
    Delta(Option<FinishReason>),
    Done,
}

#[derive(Default)]
pub(crate) struct Stream {
    phase: Phase,
    usage: Usage,
}

impl Stream {
    pub(crate) fn evidence(&self) -> UsageEvidence {
        if self.usage == Usage::default() {
            UsageEvidence::Unknown
        } else {
            UsageEvidence::Anthropic(self.usage)
        }
    }
    pub(crate) fn event(
        &mut self,
        name: &str,
        bytes: &[u8],
    ) -> Result<Option<StreamEvent>, Failure> {
        let event = serde_json::from_slice(bytes).map_err(|_| F::Malformed)?;
        let expected_name = match &event {
            WireEvent::MessageStart { .. } => "message_start",
            WireEvent::ContentBlockStart { .. } => "content_block_start",
            WireEvent::ContentBlockDelta { .. } => "content_block_delta",
            WireEvent::ContentBlockStop { .. } => "content_block_stop",
            WireEvent::MessageDelta { .. } => "message_delta",
            WireEvent::MessageStop => "message_stop",
            WireEvent::Ping => "ping",
            WireEvent::Error { .. } => "error",
            WireEvent::Unknown => return Err(F::Unsupported.into()),
        };
        if name != expected_name {
            return Err(F::Malformed.into());
        }
        let text = match (event, &mut self.phase) {
            (WireEvent::Ping, _) => None,
            (WireEvent::Error { error }, _) => return Err(error.failure()),
            (WireEvent::MessageStart { message }, Phase::Start) => {
                if message.role != "assistant"
                    || message.stop_reason.is_some()
                    || !message.content.is_empty()
                {
                    return Err(F::Malformed.into());
                }
                self.usage = message.usage;
                self.phase = Phase::Blocks {
                    next: 0,
                    active: false,
                };
                None
            }
            (
                WireEvent::ContentBlockStart {
                    index,
                    content_block,
                },
                Phase::Blocks { next, active },
            ) if index == *next && !*active => {
                *active = true;
                Some(content_block.text("text")?)
            }
            (
                WireEvent::ContentBlockDelta { index, delta },
                Phase::Blocks { next, active: true },
            ) if index == *next => Some(delta.text("text_delta")?),
            (WireEvent::ContentBlockStop { index }, Phase::Blocks { next, active })
                if index == *next && *active =>
            {
                *active = false;
                *next = next.checked_add(1).ok_or(F::Internal)?;
                None
            }
            (WireEvent::MessageDelta { delta, usage }, Phase::Blocks { active: false, .. }) => {
                let mut next = self.usage;
                next.update(usage)?;
                self.usage = next;
                self.phase = Phase::Delta(delta.stop_reason.as_deref().map(finish).transpose()?);
                None
            }
            (WireEvent::MessageDelta { delta, usage }, Phase::Delta(previous)) => {
                let mut next = self.usage;
                next.update(usage)?;
                self.usage = next;
                if let Some(next) = delta.stop_reason.as_deref().map(finish).transpose()? {
                    if previous.is_some_and(|value| value != next) {
                        return Err(F::Malformed.into());
                    }
                    *previous = Some(next);
                }
                None
            }
            (WireEvent::MessageStop, Phase::Delta(Some(finish))) => {
                let finish = *finish;
                self.phase = Phase::Done;
                return Ok(Some(StreamEvent::Complete(finish, self.evidence())));
            }
            _ => return Err(F::Malformed.into()),
        };
        Ok(text.filter(|text| !text.is_empty()).map(StreamEvent::Text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn event(stream: &mut Stream, value: Value) -> Result<Option<StreamEvent>, Failure> {
        stream.event(
            value["type"].as_str().unwrap(),
            &serde_json::to_vec(&value).unwrap(),
        )
    }

    #[test]
    fn translation_preserves_system_blocks_and_message_order() {
        let r: ChatRequest = serde_json::from_value(json!({
            "model":"alias","messages":[{"role":"system","content":"a"},{"role":"system","content":"b"},{"role":"user","content":"c"}]
        })).unwrap();
        let body = serde_json::to_value(payload(&r, "native", 14)).unwrap();
        assert_eq!(
            body,
            json!({"model":"native","messages":[{"role":"user","content":"c"}],
            "system":[{"type":"text","text":"a"},{"type":"text","text":"b"}],"max_tokens":14,"stream":false})
        );
    }

    #[test]
    fn cumulative_evidence_and_sequence() {
        let mut s = Stream::default();
        assert!(event(&mut s, json!({"type":"message_stop"})).is_err());
        assert!(event(&mut s, json!({"type":"ping"})).unwrap().is_none());
        assert!(event(&mut s,json!({"type":"message_start","message":{
            "role":"assistant","content":[],"usage":{"input_tokens":2,"output_tokens":1,"cache_creation_input_tokens":4,"cache_read_input_tokens":3,
            "cache_creation":{"ephemeral_5m_input_tokens":1,"ephemeral_1h_input_tokens":3}}}})).unwrap().is_none());
        assert!(event(&mut s,json!({"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}})).is_err());
        assert!(event(&mut s,json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}})).unwrap().is_none());
        assert!(
            matches!(event(&mut s,json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}})).unwrap(),Some(StreamEvent::Text(text)) if text=="ok")
        );
        assert!(
            event(
                &mut s,
                json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}})
            )
            .is_err()
        );
        event(&mut s, json!({"type":"content_block_stop","index":0})).unwrap();
        for output in [5, 7, 7] {
            event(&mut s,json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":output}})).unwrap();
        }
        let Some(StreamEvent::Complete(FinishReason::Stop, evidence)) =
            event(&mut s, json!({"type":"message_stop"})).unwrap()
        else {
            panic!("expected terminal")
        };
        let usage = evidence.downstream().unwrap();
        assert_eq!(
            (
                usage.prompt_tokens,
                usage.completion_tokens,
                usage.total_tokens
            ),
            (9, 7, 16)
        );
    }

    #[test]
    fn stop_reasons_and_usage_overflow_are_checked() {
        assert_eq!(finish("stop_sequence").unwrap(), FinishReason::Stop);
        assert_eq!(finish("max_tokens").unwrap(), FinishReason::Length);
        assert_eq!(finish("tool_use").unwrap_err().kind, F::Unsupported);
        let usage = Usage {
            input_tokens: Some(u64::MAX),
            cache_read_input_tokens: Some(1),
            output_tokens: Some(2),
            ..Usage::default()
        };
        assert!(UsageEvidence::Anthropic(usage).downstream().is_none());
    }
}
