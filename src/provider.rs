use axum::body::Bytes;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::{
    anthropic,
    chat::{ChatRequest, Role},
    destination::Mode,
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

    pub(crate) const fn code(self) -> &'static str {
        match self {
            Self::OpenAi => "openai",
            Self::Anthropic => "anthropic",
            Self::Ollama => "ollama",
        }
    }

    pub(crate) fn encode(
        self,
        request: &ChatRequest,
        model: &str,
        cap: u32,
        mode: Mode,
    ) -> Result<Vec<u8>, Failure> {
        match self {
            Self::OpenAi => serde_json::to_vec(&openai::payload(
                request,
                model,
                cap,
                mode == Mode::PublicHttps,
            )),
            Self::Anthropic => serde_json::to_vec(&anthropic::payload(request, model, cap)),
            Self::Ollama => serde_json::to_vec(&ollama::payload(request, model, cap)),
        }
        .map_err(|_| F::Internal.into())
    }

    pub(crate) async fn dispatch(
        self,
        transport: &Transport,
        destination: &Destination,
        payload: Vec<u8>,
        stream: bool,
        deadline: Instant,
        dispatch: impl FnOnce(),
    ) -> Result<BoundedResponse, Failure> {
        let content_type = match (self, stream) {
            (_, false) => "application/json",
            (Self::Ollama, true) => "application/x-ndjson",
            (_, true) => "text/event-stream",
        };
        transport
            .post(destination, payload, content_type, deadline, dispatch)
            .await
    }

    pub(crate) fn extract_usage(self, bytes: &[u8]) -> UsageEvidence {
        match self {
            Self::OpenAi => openai::extract_usage(bytes),
            Self::Anthropic => anthropic::extract_usage(bytes),
            Self::Ollama => ollama::extract_usage(bytes),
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
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "provider", content = "counters", rename_all = "lowercase")]
pub(crate) enum UsageEvidence {
    #[default]
    Unknown,
    OpenAi(openai::NativeUsage),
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
    pub(crate) fn accounting(
        self,
        differentiated_read: bool,
        differentiated_write: bool,
    ) -> Option<TokenBreakdown> {
        let usage = self.downstream()?;
        let (input, read, write) = match self {
            Self::OpenAi(native) if differentiated_read => {
                let read = native.cached_tokens()?;
                (usage.prompt_tokens.checked_sub(read)?, read, 0)
            }
            Self::OpenAi(native) => {
                if native
                    .cached_tokens()
                    .is_some_and(|count| count > usage.prompt_tokens)
                {
                    return None;
                }
                (usage.prompt_tokens, 0, 0)
            }
            Self::Anthropic(native) if differentiated_read || differentiated_write => {
                native.categories()?
            }
            _ => (usage.prompt_tokens, 0, 0),
        };
        Some(TokenBreakdown {
            input,
            read,
            write,
            output: usage.completion_tokens,
        })
    }

    pub(crate) fn downstream(self) -> Option<Usage> {
        let (prompt_tokens, completion_tokens) = match self {
            Self::Unknown => return None,
            Self::OpenAi(usage) => return usage.downstream(),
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

pub(crate) struct TokenBreakdown {
    pub(crate) input: u64,
    pub(crate) read: u64,
    pub(crate) write: u64,
    pub(crate) output: u64,
}

pub(crate) struct Completion {
    pub(crate) text: String,
    pub(crate) finish: FinishReason,
    pub(crate) usage: UsageEvidence,
}

pub(crate) enum StreamEvent {
    Text(String),
    Observation(UsageEvidence),
    Complete(FinishReason, UsageEvidence),
}

enum Decoder {
    OpenAi(sse::Framer, openai::Stream),
    Anthropic(sse::Framer, anthropic::Stream),
    Ollama(ollama::Lines, Option<StreamEvent>, UsageEvidence),
}

pub(crate) struct StreamReader {
    response: BoundedResponse,
    decoder: Decoder,
    input: Bytes,
    observed: UsageEvidence,
    pending: Option<Result<StreamEvent, Failure>>,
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
            ProviderKind::Ollama => {
                Decoder::Ollama(ollama::Lines::new(frame_cap), None, UsageEvidence::Unknown)
            }
        };
        Self {
            response,
            decoder,
            input: Bytes::new(),
            observed: UsageEvidence::Unknown,
            pending: None,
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
            if let Some(pending) = self.pending.take() {
                return pending;
            }
            while !self.input.is_empty() {
                let result = self.decode().transpose();
                let evidence = match &self.decoder {
                    Decoder::OpenAi(_, stream) => stream.evidence(),
                    Decoder::Anthropic(_, stream) => stream.evidence(),
                    Decoder::Ollama(_, _, evidence) => *evidence,
                };
                if evidence != UsageEvidence::Unknown && self.observed != evidence {
                    self.observed = evidence;
                    self.pending = result;
                    return Ok(StreamEvent::Observation(evidence));
                }
                if let Some(event) = result {
                    return event;
                }
                if Instant::now() >= until {
                    return Err(F::Timeout.into());
                }
            }
            if let Decoder::Ollama(_, pending, _) = &mut self.decoder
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
            Decoder::Ollama(lines, pending, evidence) => {
                if let Some(event) = pending.take() {
                    return Ok(Some(event));
                }
                let Some(line) = lines.next(&mut self.input)? else {
                    return Ok(None);
                };
                ollama::stream_event(&line, pending, evidence)
            }
        }
    }
}
