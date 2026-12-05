use axum::{
    body::{Body, Bytes},
    http::header,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::time::Instant;

use crate::{
    api_error::ApiError,
    chat::{ChatRequest, Message},
    config::{Limits, Timeouts},
    sse::{Event, Framer},
    transport::{BoundedResponse, Transport},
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

#[derive(Clone)]
pub(crate) struct RequestContext {
    pub(crate) request_id: String,
    pub(crate) deadline: Instant,
    pub(crate) created: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct StreamDeadline(pub(crate) Instant);

pub(crate) struct OpenAi {
    pub(crate) transport: Transport,
    pub(crate) limits: Limits,
    pub(crate) timeouts: Timeouts,
}

impl OpenAi {
    pub(crate) async fn chat(
        &self,
        request: ChatRequest,
        upstream_model: &str,
        max_tokens: u32,
        context: &RequestContext,
    ) -> Result<Response, ApiError> {
        let payload = ChatPayload {
            model: upstream_model,
            messages: &request.messages,
            stream: request.stream,
            max_tokens,
            stream_options: request.stream.then_some(StreamOptions {
                include_usage: true,
            }),
        };
        let upstream = self
            .transport
            .post(&payload, request.stream, context.deadline)
            .await?;
        let identity = Identity {
            id: format!("chatcmpl-{}", context.request_id),
            model: request.model,
            created: context.created,
        };
        if request.stream {
            streaming(
                upstream,
                identity,
                self.limits,
                Instant::now() + self.timeouts.first_event,
            )
            .await
        } else {
            completion(upstream, identity, self.limits.response_bytes).await
        }
    }
}

struct Identity {
    id: String,
    model: String,
    created: u64,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum FinishReason {
    Stop,
    Length,
    ContentFilter,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ResponseRole {
    Assistant,
}

#[derive(Deserialize)]
struct Completion {
    choices: Vec<Choice>,
    usage: Option<Value>,
}

#[derive(Deserialize)]
struct Choice {
    index: u32,
    message: AssistantMessage,
    finish_reason: FinishReason,
}

#[derive(Deserialize)]
struct AssistantMessage {
    #[serde(rename = "role")]
    _role: ResponseRole,
    content: String,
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

#[derive(Deserialize, Serialize)]
struct Usage {
    prompt_tokens: u64,
    completion_tokens: u64,
    total_tokens: u64,
}

fn reported_usage(value: Option<Value>) -> Option<Usage> {
    let usage: Usage = serde_json::from_value(value?).ok()?;
    (usage.prompt_tokens.checked_add(usage.completion_tokens) == Some(usage.total_tokens))
        .then_some(usage)
}

async fn completion(
    upstream: BoundedResponse,
    identity: Identity,
    max_size: usize,
) -> Result<Response, ApiError> {
    let deadline = upstream.deadline();
    let bytes = upstream.collect().await?;
    let Completion { choices, usage } =
        serde_json::from_slice(&bytes).map_err(|_| ApiError::UpstreamResponse)?;
    let [choice]: [Choice; 1] = choices.try_into().map_err(|_| ApiError::UpstreamResponse)?;
    if choice.index != 0 || choice.message.unsupported.present() {
        return Err(ApiError::UpstreamResponse);
    }
    let mut output = json!({
        "id": identity.id, "object": "chat.completion", "created": identity.created,
        "model": identity.model, "choices": [{
            "index": 0, "message": {"role": "assistant", "content": choice.message.content},
            "finish_reason": choice.finish_reason
        }]
    });
    if let Some(usage) = reported_usage(usage) {
        output["usage"] = json!(usage);
    }
    let output = serde_json::to_vec(&output).map_err(|_| ApiError::UpstreamResponse)?;
    if output.len() > max_size {
        return Err(ApiError::UpstreamResponse);
    }
    if Instant::now() >= deadline {
        return Err(ApiError::UpstreamTimeout);
    }
    Ok(([(header::CONTENT_TYPE, "application/json")], output).into_response())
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
    finish_reason: Option<FinishReason>,
}

#[derive(Deserialize)]
struct Delta {
    #[serde(rename = "role")]
    _role: Option<ResponseRole>,
    content: Option<String>,
    #[serde(flatten)]
    unsupported: UnsupportedOutput,
}

struct StreamReader {
    response: BoundedResponse,
    framer: Framer,
    input: Bytes,
    finish: Option<FinishReason>,
    usage: Option<Usage>,
}

enum StreamEvent {
    Text(String),
    Complete(FinishReason, Option<Usage>),
}

impl StreamReader {
    async fn next(&mut self, until: Instant) -> Result<StreamEvent, ApiError> {
        loop {
            if Instant::now() >= until {
                return Err(ApiError::UpstreamTimeout);
            }
            let Some(event) = self.framer.next(&mut self.input)? else {
                self.input = self
                    .response
                    .chunk(until)
                    .await?
                    .ok_or(ApiError::UpstreamResponse)?;
                continue;
            };
            let Event::Data(data) = event else { continue };
            if data == b"[DONE]" {
                let finish = self.finish.ok_or(ApiError::UpstreamResponse)?;
                return Ok(StreamEvent::Complete(finish, self.usage.take()));
            }
            let Chunk { choices, usage } =
                serde_json::from_slice(&data).map_err(|_| ApiError::UpstreamResponse)?;
            if choices.is_empty() {
                if self.finish.is_some() && self.usage.is_none() {
                    self.usage = reported_usage(usage);
                }
                continue;
            }
            let [choice]: [DeltaChoice; 1] =
                choices.try_into().map_err(|_| ApiError::UpstreamResponse)?;
            if self.finish.is_some() || choice.index != 0 || choice.delta.unsupported.present() {
                return Err(ApiError::UpstreamResponse);
            }
            self.finish = choice.finish_reason;
            if self.finish.is_some() {
                self.usage = reported_usage(usage);
            }
            if let Some(text) = choice.delta.content.filter(|text| !text.is_empty()) {
                return Ok(StreamEvent::Text(text));
            }
        }
    }
}

fn append_chunk(output: &mut String, identity: &Identity, choices: Value, usage: Option<Usage>) {
    use std::fmt::Write;

    let mut value = json!({
        "id": identity.id, "object": "chat.completion.chunk", "created": identity.created,
        "model": identity.model, "choices": choices
    });
    if let Some(usage) = usage {
        value["usage"] = json!(usage);
    }
    // Writing to String is infallible.
    let _ = write!(output, "data: {value}\n\n");
}

fn encode_event(
    event: StreamEvent,
    identity: &Identity,
    first: bool,
    remaining: &mut usize,
) -> Result<(Bytes, bool), ApiError> {
    let mut output = String::new();
    let mut delta = if first {
        json!({"role": "assistant"})
    } else {
        json!({})
    };
    let (finish, usage, terminal) = match event {
        StreamEvent::Text(text) => {
            delta["content"] = Value::String(text);
            (None, None, false)
        }
        StreamEvent::Complete(finish, usage) => (Some(finish), usage, true),
    };
    append_chunk(
        &mut output,
        identity,
        json!([{"index": 0, "delta": delta, "finish_reason": finish}]),
        None,
    );
    if let Some(usage) = usage {
        append_chunk(&mut output, identity, json!([]), Some(usage));
    }
    if terminal {
        output.push_str("data: [DONE]\n\n");
    }
    *remaining = remaining
        .checked_sub(output.len())
        .ok_or(ApiError::UpstreamResponse)?;
    Ok((Bytes::from(output), terminal))
}

async fn streaming(
    upstream: BoundedResponse,
    identity: Identity,
    limits: Limits,
    first_deadline: Instant,
) -> Result<Response, ApiError> {
    let deadline = upstream.deadline();
    let mut reader = StreamReader {
        response: upstream,
        framer: Framer::new(limits.frame_bytes),
        input: Bytes::new(),
        finish: None,
        usage: None,
    };
    let first = reader.next(first_deadline.min(deadline)).await?;
    let mut remaining = limits.response_bytes;
    let (first, mut terminal) = encode_event(first, &identity, true, &mut remaining)?;

    // Returning this response hands success headers to Hyper. Body failures then
    // abort the HTTP message, with no path back to an HTTP error or a new attempt.
    let body = async_stream::stream! {
        yield Ok::<_, ApiError>(first);
        // Give Hyper a flush point even when the mock sent a later bad event
        // in the same TCP read as the first valid event.
        tokio::task::yield_now().await;
        while !terminal {
            let next = match reader.next(deadline).await {
                Ok(event) => encode_event(event, &identity, false, &mut remaining),
                Err(error) => Err(error),
            };
            match next {
                Ok((chunk, finished)) => {
                    terminal = finished;
                    yield Ok(chunk);
                }
                Err(error) => {
                    yield Err(error);
                    break;
                }
            }
        }
    };
    let mut response = (
        [
            (header::CONTENT_TYPE, "text/event-stream"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        Body::from_stream(body),
    )
        .into_response();
    response.extensions_mut().insert(StreamDeadline(deadline));
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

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
                json!({"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3})
            ))
            .is_some()
        );
    }
}
