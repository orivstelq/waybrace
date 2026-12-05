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
    max_tokens: u32,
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
) -> impl Serialize + 'a {
    ChatPayload {
        model,
        messages: &request.messages,
        stream: request.stream,
        max_tokens,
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

fn reported_usage(value: Option<Value>) -> Option<Usage> {
    let usage: Usage = serde_json::from_value(value?).ok()?;
    (usage.prompt_tokens.checked_add(usage.completion_tokens) == Some(usage.total_tokens))
        .then_some(usage)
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
        usage: reported_usage(usage).map_or(UsageEvidence::Unknown, UsageEvidence::OpenAi),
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
    usage: Option<Usage>,
}

impl Stream {
    pub(crate) fn event(&mut self, data: &[u8]) -> Result<Option<StreamEvent>, Failure> {
        if data == b"[DONE]" {
            let finish = self.finish.ok_or(F::Malformed)?;
            let usage = self
                .usage
                .map_or(UsageEvidence::Unknown, UsageEvidence::OpenAi);
            return Ok(Some(StreamEvent::Complete(finish, usage)));
        }
        let Chunk { choices, usage } = serde_json::from_slice(data).map_err(|_| F::Malformed)?;
        if choices.is_empty() {
            if self.finish.is_some() && self.usage.is_none() {
                self.usage = reported_usage(usage);
            }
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
        if self.finish.is_some() {
            self.usage = reported_usage(usage);
        }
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
            assert!(reported_usage(Some(value)).is_none());
        }
        assert!(
            reported_usage(Some(
                json!({"prompt_tokens":1,"completion_tokens":2,"total_tokens":3})
            ))
            .is_some()
        );
    }
}
