use axum::body::Bytes;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::{
    anthropic,
    chat::{ChatRequest, Role},
    failure::{Failure, FailureKind as F},
    ollama, openai, sse,
    transport::{BoundedResponse, Destination, Transport},
};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum ProviderKind {
    OpenAi,
    Anthropic,
    Ollama,
}

impl ProviderKind {
    pub(crate) const fn path(self) -> &'static str {
        match self {
            Self::OpenAi => "/v1/chat/completions",
            Self::Anthropic => "/v1/messages",
            Self::Ollama => "/api/chat",
        }
    }

    pub(crate) const fn credential_prefix(self) -> Option<&'static str> {
        match self {
            Self::OpenAi => Some("wb_mock_"),
            Self::Anthropic => Some("wb_anthropic_"),
            Self::Ollama => None,
        }
    }

    pub(crate) fn compatible(self, request: &ChatRequest) -> bool {
        self != Self::Anthropic
            || request
                .messages
                .last()
                .is_some_and(|message| message.role == Role::User)
    }

    pub(crate) async fn dispatch(
        self,
        transport: &Transport,
        destination: &Destination,
        request: &ChatRequest,
        model: &str,
        cap: u32,
        deadline: Instant,
    ) -> Result<BoundedResponse, Failure> {
        let content_type = match (self, request.stream) {
            (_, false) => "application/json",
            (Self::Ollama, true) => "application/x-ndjson",
            (_, true) => "text/event-stream",
        };
        match self {
            Self::OpenAi => {
                transport
                    .post(
                        destination,
                        &openai::payload(request, model, cap),
                        content_type,
                        deadline,
                    )
                    .await
            }
            Self::Anthropic => {
                transport
                    .post(
                        destination,
                        &anthropic::payload(request, model, cap),
                        content_type,
                        deadline,
                    )
                    .await
            }
            Self::Ollama => {
                transport
                    .post(
                        destination,
                        &ollama::payload(request, model, cap),
                        content_type,
                        deadline,
                    )
                    .await
            }
        }
    }

    pub(crate) fn complete(self, bytes: &[u8]) -> Result<Completion, Failure> {
        match self {
            Self::OpenAi => openai::complete(bytes),
            Self::Anthropic => anthropic::complete(bytes),
            Self::Ollama => ollama::complete(bytes),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FinishReason {
    Stop,
    Length,
    ContentFilter,
}

// Provider-specific counters survive normalization until an attempt has its final outcome.
// OpenAI includes cached reads in prompt_tokens; Anthropic reports them separately.
#[derive(Clone, Copy)]
pub(crate) enum UsageEvidence {
    Unknown,
    OpenAi(Usage),
    Anthropic(anthropic::Usage),
    Ollama {
        prompt: Option<u64>,
        output: Option<u64>,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Usage {
    pub(crate) prompt_tokens: u64,
    pub(crate) completion_tokens: u64,
    pub(crate) total_tokens: u64,
}

impl UsageEvidence {
    pub(crate) fn downstream(self) -> Option<Usage> {
        let (prompt_tokens, completion_tokens) = match self {
            Self::Unknown => return None,
            Self::OpenAi(usage) => return Some(usage),
            Self::Anthropic(usage) => (usage.prompt_total()?, usage.output_tokens?),
            Self::Ollama { prompt, output } => (prompt?, output?),
        };
        Some(Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens.checked_add(completion_tokens)?,
        })
    }
}

pub(crate) struct Completion {
    pub(crate) text: String,
    pub(crate) finish: FinishReason,
    pub(crate) usage: UsageEvidence,
}

pub(crate) enum StreamEvent {
    Text(String),
    Complete(FinishReason, UsageEvidence),
}

enum Decoder {
    OpenAi(sse::Framer, openai::Stream),
    Anthropic(sse::Framer, anthropic::Stream),
    Ollama(ollama::Lines, Option<StreamEvent>),
}

pub(crate) struct StreamReader {
    response: BoundedResponse,
    decoder: Decoder,
    input: Bytes,
}

impl StreamReader {
    pub(crate) fn new(kind: ProviderKind, response: BoundedResponse, frame_cap: usize) -> Self {
        let decoder = match kind {
            ProviderKind::OpenAi => {
                Decoder::OpenAi(sse::Framer::new(frame_cap), openai::Stream::default())
            }
            ProviderKind::Anthropic => {
                Decoder::Anthropic(sse::Framer::new(frame_cap), anthropic::Stream::default())
            }
            ProviderKind::Ollama => Decoder::Ollama(ollama::Lines::new(frame_cap), None),
        };
        Self {
            response,
            decoder,
            input: Bytes::new(),
        }
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.response.deadline()
    }

    pub(crate) async fn next(&mut self, until: Instant) -> Result<StreamEvent, Failure> {
        loop {
            if Instant::now() >= until {
                return Err(F::Timeout.into());
            }
            while !self.input.is_empty() {
                if let Some(event) = self.decode()? {
                    return Ok(event);
                }
                if Instant::now() >= until {
                    return Err(F::Timeout.into());
                }
            }
            if let Decoder::Ollama(_, pending) = &mut self.decoder
                && let Some(event) = pending.take()
            {
                return Ok(event);
            }
            self.input = self.response.chunk(until).await?.ok_or(F::Malformed)?;
        }
    }

    fn decode(&mut self) -> Result<Option<StreamEvent>, Failure> {
        match &mut self.decoder {
            Decoder::OpenAi(framer, stream) => match framer.next(&mut self.input)? {
                Some(sse::Event::Data(data, name)) if name.is_empty() || name == "message" => {
                    stream.event(&data)
                }
                Some(sse::Event::Data(_, name)) if name == "ping" => Ok(None),
                Some(sse::Event::Data(_, _)) => Err(F::Malformed.into()),
                _ => Ok(None),
            },
            Decoder::Anthropic(framer, stream) => match framer.next(&mut self.input)? {
                Some(sse::Event::Data(data, name)) => stream.event(&name, &data),
                _ => Ok(None),
            },
            Decoder::Ollama(lines, pending) => {
                if let Some(event) = pending.take() {
                    return Ok(Some(event));
                }
                let Some(line) = lines.next(&mut self.input)? else {
                    return Ok(None);
                };
                ollama::stream_event(&line, pending)
            }
        }
    }
}
