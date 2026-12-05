use axum::body::Bytes;
use serde::{Deserialize, Serialize};

use crate::{
    chat::{ChatRequest, Message},
    failure::{Failure, FailureKind as F},
    provider::{Completion, FinishReason, StreamEvent, UsageEvidence},
};

#[derive(Serialize)]
struct Payload<'a> {
    model: &'a str,
    messages: &'a [Message],
    stream: bool,
    think: bool,
    options: Options,
}

#[derive(Serialize)]
struct Options {
    num_predict: u32,
}

pub(crate) fn payload<'a>(
    request: &'a ChatRequest,
    model: &'a str,
    cap: u32,
) -> impl Serialize + 'a {
    Payload {
        model,
        messages: &request.messages,
        stream: request.stream,
        think: false,
        options: Options { num_predict: cap },
    }
}

#[derive(Deserialize)]
struct Reply {
    #[serde(rename = "error")]
    provider_error: Option<serde::de::IgnoredAny>,
    message: Option<AssistantMessage>,
    done: Option<bool>,
    done_reason: Option<String>,
    prompt_eval_count: Option<u64>,
    eval_count: Option<u64>,
}

#[derive(Deserialize)]
struct AssistantMessage {
    role: String,
    content: String,
    thinking: Option<String>,
    images: Option<Vec<serde::de::IgnoredAny>>,
    tool_calls: Option<Vec<serde::de::IgnoredAny>>,
}

impl Reply {
    fn normalize(self) -> Result<(String, Option<FinishReason>, UsageEvidence), Failure> {
        if self.provider_error.is_some() {
            return Err(F::NativeError.into());
        }
        let done = self.done.ok_or(F::Malformed)?;
        let text = match self.message {
            Some(message) => {
                if message.role != "assistant" {
                    return Err(F::Malformed.into());
                }
                if message.thinking.is_some_and(|text| !text.is_empty())
                    || message.images.is_some_and(|values| !values.is_empty())
                    || message.tool_calls.is_some_and(|values| !values.is_empty())
                {
                    return Err(F::Unsupported.into());
                }
                message.content
            }
            None if done => String::new(),
            None => return Err(F::Malformed.into()),
        };
        let finish = match (done, self.done_reason.as_deref()) {
            (false, None | Some("")) => None,
            (true, Some("stop")) => Some(FinishReason::Stop),
            (true, Some("length")) => Some(FinishReason::Length),
            (false, Some(_)) | (true, None) => return Err(F::Malformed.into()),
            (true, Some(_)) => return Err(F::Unsupported.into()),
        };
        Ok((
            text,
            finish,
            UsageEvidence::Ollama {
                prompt: self.prompt_eval_count,
                output: self.eval_count,
            },
        ))
    }
}

pub(crate) fn extract_usage(bytes: &[u8]) -> UsageEvidence {
    #[derive(Deserialize)]
    struct Envelope {
        prompt_eval_count: Option<u64>,
        eval_count: Option<u64>,
    }
    let Ok(value) = serde_json::from_slice::<Envelope>(bytes) else {
        return UsageEvidence::Unknown;
    };
    if value.prompt_eval_count.is_none() && value.eval_count.is_none() {
        return UsageEvidence::Unknown;
    }
    UsageEvidence::Ollama {
        prompt: value.prompt_eval_count,
        output: value.eval_count,
    }
}

pub(crate) fn complete(bytes: &[u8]) -> Result<Completion, Failure> {
    let reply: Reply = serde_json::from_slice(bytes).map_err(|_| F::Malformed)?;
    let (text, finish, usage) = reply.normalize()?;
    Ok(Completion {
        text,
        finish: finish.ok_or(F::Malformed)?,
        usage,
    })
}

pub(crate) fn stream_event(
    bytes: &[u8],
    pending: &mut Option<StreamEvent>,
    evidence: &mut UsageEvidence,
) -> Result<Option<StreamEvent>, Failure> {
    let reply: Reply = serde_json::from_slice(bytes).map_err(|_| F::Malformed)?;
    if reply.done == Some(true) {
        *evidence = extract_usage(bytes);
    }
    let (text, finish, usage) = reply.normalize()?;
    let usage = if *evidence == UsageEvidence::Unknown {
        UsageEvidence::Unknown
    } else {
        usage
    };
    let terminal = finish.map(|finish| StreamEvent::Complete(finish, usage));
    if text.is_empty() {
        return Ok(terminal);
    }
    *pending = terminal;
    Ok(Some(StreamEvent::Text(text)))
}

pub(crate) struct Lines {
    line: Vec<u8>,
    limit: usize,
}

impl Lines {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            line: Vec::new(),
            limit,
        }
    }

    pub(crate) fn next(&mut self, input: &mut Bytes) -> Result<Option<Vec<u8>>, Failure> {
        while !input.is_empty() {
            let newline = input.iter().position(|&byte| byte == b'\n');
            let len = newline.map_or(input.len(), |index| index + 1);
            if self
                .line
                .len()
                .checked_add(len)
                .is_none_or(|size| size > self.limit)
            {
                return Err(F::Malformed.into());
            }
            let part = input.split_to(len);
            if let Some(index) = newline {
                self.line.extend_from_slice(&part[..index]);
                if self.line.last() == Some(&b'\r') {
                    self.line.pop();
                }
                if !self.line.is_empty() {
                    return Ok(Some(std::mem::take(&mut self.line)));
                }
            } else {
                self.line.extend_from_slice(&part);
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn translation_sets_native_output_cap_and_disables_thinking() {
        let request =
            serde_json::from_value(json!({"model":"alias","messages":[],"stream":true})).unwrap();
        assert_eq!(
            serde_json::to_value(payload(&request, "native", 17)).unwrap(),
            json!({"model":"native","messages":[],"stream":true,"think":false,"options":{"num_predict":17}})
        );
    }

    #[test]
    fn lines_handle_fragmentation_and_bounds() {
        let mut lines = Lines::new(12);
        assert!(
            lines
                .next(&mut Bytes::from_static(b"\r\ncaf\xc3"))
                .unwrap()
                .is_none()
        );
        let mut tail = Bytes::from_static(b"\xa9\r\nnext\n");
        assert_eq!(lines.next(&mut tail).unwrap().unwrap(), "café".as_bytes());
        assert_eq!(lines.next(&mut tail).unwrap().unwrap(), b"next");
        assert!(
            lines
                .next(&mut Bytes::from_static(b"1234567890123"))
                .is_err()
        );
    }

    #[test]
    fn terminal_counts_and_unsupported_output() {
        let value=b"{\"message\":{\"role\":\"assistant\",\"content\":\"x\"},\"done\":true,\"done_reason\":\"length\",\"prompt_eval_count\":2,\"eval_count\":3}";
        let result = complete(value).unwrap();
        assert_eq!(result.finish, FinishReason::Length);
        assert_eq!(result.usage.downstream().unwrap().total_tokens, 5);
        assert!(complete(br#"{"done":true}"#).is_err());
        assert!(complete(br#"{"done":true,"done_reason":"stop","message":{"role":"assistant","content":"","thinking":"hidden"}}"#).is_err());
        assert!(
            UsageEvidence::Ollama {
                prompt: Some(u64::MAX),
                output: Some(1)
            }
            .downstream()
            .is_none()
        );
    }
}
