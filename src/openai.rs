use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    chat::{ChatRequest, Message},
    failure::{Failure, FailureKind as F},
    provider::{Completion, FinishReason, StreamEvent, Usage, UsageEvidence},
};

#[derive(Serialize)]
struct ChatPayload<'a> {
    model: &'a str,
    messages: &'a [Message],
    stream: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_completion_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stream_options: Option<StreamOptions>,
}

#[derive(Serialize)]
struct StreamOptions {
    include_usage: bool,
}

pub(crate) fn payload<'a>(
    request: &'a ChatRequest,
    model: &'a str,
    max_tokens: u32,
    public: bool,
) -> impl Serialize + 'a {
    ChatPayload {
        model,
        messages: &request.messages,
        stream: request.stream,
        max_tokens: (!public).then_some(max_tokens),
        max_completion_tokens: public.then_some(max_tokens),
        stream_options: request.stream.then_some(StreamOptions {
            include_usage: true,
        }),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ResponseRole {
    Assistant,
}

#[derive(Deserialize)]
struct Reply {
    choices: Vec<Choice>,
    usage: Option<Value>,
}

#[derive(Deserialize)]
struct Choice {
    index: u32,
    message: AssistantMessage,
    finish_reason: String,
}

#[derive(Deserialize)]
struct AssistantMessage {
    #[serde(rename = "role")]
    _role: ResponseRole,
    content: Option<String>,
    #[serde(flatten)]
    unsupported: UnsupportedOutput,
}

#[derive(Default, Deserialize)]
struct UnsupportedOutput {
    tool_calls: Option<serde::de::IgnoredAny>,
    function_call: Option<serde::de::IgnoredAny>,
    refusal: Option<serde::de::IgnoredAny>,
    audio: Option<serde::de::IgnoredAny>,
}

impl UnsupportedOutput {
    fn present(&self) -> bool {
        self.tool_calls.is_some()
            || self.function_call.is_some()
            || self.refusal.is_some()
            || self.audio.is_some()
    }
}

fn finish(value: &str) -> Result<FinishReason, Failure> {
    match value {
        "stop" => Ok(FinishReason::Stop),
        "length" => Ok(FinishReason::Length),
        "content_filter" => Ok(FinishReason::ContentFilter),
        _ => Err(F::Unsupported.into()),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct NativeUsage {
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    total_tokens: Option<u64>,
    prompt_tokens_details: Option<PromptDetails>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct PromptDetails {
    cached_tokens: Option<u64>,
}

impl NativeUsage {
    pub(crate) fn downstream(self) -> Option<Usage> {
        let (prompt_tokens, completion_tokens, total_tokens) = (
            self.prompt_tokens?,
            self.completion_tokens?,
            self.total_tokens?,
        );
        (prompt_tokens.checked_add(completion_tokens) == Some(total_tokens)).then_some(Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens,
        })
    }

    pub(crate) fn cached_tokens(self) -> Option<u64> {
        self.prompt_tokens_details?.cached_tokens
    }
}

fn native_usage(value: Option<Value>) -> Option<NativeUsage> {
    let counts: NativeUsage = serde_json::from_value(value?).ok()?;
    (counts != NativeUsage::default()).then_some(counts)
}

pub(crate) fn extract_usage(bytes: &[u8]) -> UsageEvidence {
    #[derive(Deserialize)]
    struct Envelope {
        usage: Option<Value>,
    }
    serde_json::from_slice::<Envelope>(bytes)
        .ok()
        .and_then(|envelope| native_usage(envelope.usage))
        .map_or(UsageEvidence::Unknown, UsageEvidence::OpenAi)
}

pub(crate) fn complete(bytes: &[u8]) -> Result<Completion, Failure> {
    let Reply { choices, usage } = serde_json::from_slice(bytes).map_err(|_| F::Malformed)?;
    let [choice]: [Choice; 1] = choices.try_into().map_err(|_| F::Malformed)?;
    if choice.message.unsupported.present() {
        return Err(F::Unsupported.into());
    }
    if choice.index != 0 {
        return Err(F::Malformed.into());
    }
    Ok(Completion {
        text: choice.message.content.ok_or(F::Malformed)?,
        finish: finish(&choice.finish_reason)?,
        usage: native_usage(usage).map_or(UsageEvidence::Unknown, UsageEvidence::OpenAi),
    })
}

#[derive(Deserialize)]
struct Chunk {
    choices: Vec<DeltaChoice>,
    usage: Option<Value>,
}

#[derive(Deserialize)]
struct DeltaChoice {
    index: u32,
    delta: Delta,
    finish_reason: Option<String>,
}

#[derive(Deserialize)]
struct Delta {
    #[serde(rename = "role")]
    _role: Option<ResponseRole>,
    content: Option<String>,
    #[serde(flatten)]
    unsupported: UnsupportedOutput,
}

#[derive(Default)]
pub(crate) struct Stream {
    finish: Option<FinishReason>,
    usage: Option<NativeUsage>,
}

impl Stream {
    pub(crate) fn evidence(&self) -> UsageEvidence {
        self.usage
            .map_or(UsageEvidence::Unknown, UsageEvidence::OpenAi)
    }
    pub(crate) fn event(&mut self, data: &[u8]) -> Result<Option<StreamEvent>, Failure> {
        if data == b"[DONE]" {
            let finish = self.finish.ok_or(F::Malformed)?;
            let usage = self
                .usage
                .map_or(UsageEvidence::Unknown, UsageEvidence::OpenAi);
            return Ok(Some(StreamEvent::Complete(finish, usage)));
        }
        let Chunk { choices, usage } = serde_json::from_slice(data).map_err(|_| F::Malformed)?;
        if let Some(next) = native_usage(usage) {
            if self.usage.is_some_and(|previous| previous != next) {
                return Err(F::Malformed.into());
            }
            self.usage = Some(next);
        }
        if choices.is_empty() {
            return Ok(None);
        }
        let [choice]: [DeltaChoice; 1] = choices.try_into().map_err(|_| F::Malformed)?;
        if choice.delta.unsupported.present() {
            return Err(F::Unsupported.into());
        }
        if self.finish.is_some() || choice.index != 0 {
            return Err(F::Malformed.into());
        }
        self.finish = choice.finish_reason.as_deref().map(finish).transpose()?;
        Ok(choice
            .delta
            .content
            .filter(|text| !text.is_empty())
            .map(StreamEvent::Text))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn usage_requires_checked_consistent_counters() {
        for value in [
            json!({"prompt_tokens": 1, "completion_tokens": 2}),
            json!({"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 4}),
            json!({"prompt_tokens": u64::MAX, "completion_tokens": 1, "total_tokens": 0}),
        ] {
            assert!(
                native_usage(Some(value))
                    .and_then(NativeUsage::downstream)
                    .is_none()
            );
        }
        assert!(
            native_usage(Some(
                json!({"prompt_tokens":1,"completion_tokens":2,"total_tokens":3})
            ))
            .and_then(NativeUsage::downstream)
            .is_some()
        );
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;

    #[test]
    fn public_chat_payload_uses_the_documented_completion_budget() {
        let request: ChatRequest = serde_json::from_value(serde_json::json!({
            "model":"chat","stream":true,"messages":[{"role":"user","content":"fixture"}]
        }))
        .unwrap();
        let body = serde_json::to_value(payload(&request, "upstream-model", 25, true)).unwrap();
        assert_eq!(body["model"], "upstream-model");
        assert_eq!(body["max_completion_tokens"], 25);
        assert_eq!(body["stream_options"]["include_usage"], true);
        assert!(body.get("max_tokens").is_none());
        let mock = serde_json::to_value(payload(&request, "mock", 25, false)).unwrap();
        assert_eq!(mock["max_tokens"], 25);
        assert!(mock.get("max_completion_tokens").is_none());
    }
}
