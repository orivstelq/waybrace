use crate::{
    breaker::Outcome,
    failure::{Failure, FailureKind as F},
    ledger::Account,
    provider::{Completion, StreamEvent, StreamReader, Usage, UsageEvidence},
    routing::Attempt,
};
use axum::{
    body::{Body, Bytes},
    http::header,
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use tokio::time::Instant;

#[derive(Clone)]
pub(crate) struct RequestContext {
    pub(crate) request_id: String,
    pub(crate) deadline: Instant,
    pub(crate) started: Instant,
    pub(crate) observation: Option<std::sync::Arc<crate::operations::RequestObservation>>,
    pub(crate) created: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct StreamDeadline(pub(crate) Instant);

#[derive(Clone)]
pub(crate) struct Identity {
    id: String,
    model: String,
    created: u64,
}

impl Identity {
    pub(crate) fn new(context: &RequestContext, model: &str) -> Self {
        Self {
            id: format!("chatcmpl-{}", context.request_id),
            model: model.to_owned(),
            created: context.created,
        }
    }
}

pub(crate) enum Prepared {
    Complete(Vec<u8>),
    Streaming(Box<PreparedStream>),
}

pub(crate) struct PreparedStream {
    reader: StreamReader,
    first: Bytes,
    terminal: bool,
    remaining: usize,
    identity: Identity,
}

pub(crate) fn prepare_completion(
    completion: Completion,
    identity: &Identity,
    limit: usize,
) -> Result<Prepared, Failure> {
    let mut output = json!({
        "id":identity.id,"object":"chat.completion","created":identity.created,"model":identity.model,
        "choices":[{"index":0,"message":{"role":"assistant","content":completion.text},"finish_reason":completion.finish}]
    });
    if let Some(usage) = completion.usage.downstream() {
        output["usage"] = json!(usage);
    }
    let bytes = serde_json::to_vec(&output).map_err(|_| F::Internal)?;
    if bytes.len() > limit {
        return Err(F::Malformed.into());
    }
    Ok(Prepared::Complete(bytes))
}

pub(crate) fn prepare_stream(
    reader: StreamReader,
    first: StreamEvent,
    identity: &Identity,
    mut remaining: usize,
) -> Result<Prepared, Failure> {
    let (first, terminal) = encode_event(first, identity, true, &mut remaining)?;
    Ok(Prepared::Streaming(Box::new(PreparedStream {
        reader,
        first,
        terminal,
        remaining,
        identity: identity.clone(),
    })))
}

impl Prepared {
    pub(crate) fn respond(self, attempt: Attempt, account: Account) -> Response {
        match self {
            Self::Complete(bytes) => {
                attempt.complete(Outcome::Succeeded);
                ([(header::CONTENT_TYPE, "application/json")], bytes).into_response()
            }
            Self::Streaming(prepared) => prepared.respond(attempt, account),
        }
    }
}

// Field order matters on an unpolled or cancelled body. Drop the upstream
// response before returning target capacity and applying the breaker outcome.
struct Selected {
    reader: Option<StreamReader>,
    attempt: Option<Attempt>,
}

impl Selected {
    fn finish(&mut self, outcome: Outcome) {
        drop(self.reader.take());
        if let Some(attempt) = self.attempt.take() {
            attempt.complete(outcome);
        }
    }
}

impl PreparedStream {
    fn respond(self, attempt: Attempt, account: Account) -> Response {
        let Self {
            reader,
            first,
            terminal,
            mut remaining,
            identity,
        } = self;
        let deadline = reader.deadline();
        let mut selected = Selected {
            reader: Some(reader),
            attempt: Some(attempt),
        };
        if terminal {
            selected.finish(Outcome::Succeeded);
        }
        let body = async_stream::stream! {
            if terminal { account.stream_terminal(); }
            yield Ok::<_,Failure>(first);
            // Let Hyper flush the initial headers and data even if a later
            // malformed event already shares the upstream socket buffer.
            tokio::task::yield_now().await;
            while let Some(reader)=selected.reader.as_mut(){
                let event=match account.next(reader,deadline).await{
                    Ok(event)=>event,
                    Err(error)=>{
                        account.stream_error();
                        selected.finish(Outcome::Failed(error));
                        let error=if error.kind!=F::Ledger && account.finalize(UsageEvidence::Unknown,false,deadline).await.is_err(){
                            F::Ledger.into()
                        }else{error};
                        yield Err(error);
                        break;
                    }
                };
                let terminal_usage=match &event{
                    StreamEvent::Complete(_,usage)=>Some(*usage),
                    _=>None,
                };
                if let Some(usage)=terminal_usage{
                    if let Some(attempt) = &mut selected.attempt {
                        attempt.provider_succeeded();
                    }
                    selected.finish(Outcome::Succeeded);
                    if let Err(error)=account.finalize(usage,true,deadline).await{
                        account.stream_error();
                        yield Err(error);
                        break;
                    }
                }
                match encode_event(event,&identity,false,&mut remaining){
                    Ok((bytes,finished))=>{
                        if finished { account.stream_terminal(); }
                        yield Ok(bytes);
                    }
                    Err(error)=>{
                        account.stream_error();
                        selected.finish(Outcome::Failed(error));
                        let error=if terminal_usage.is_none() && account.finalize(UsageEvidence::Unknown,false,deadline).await.is_err(){
                            F::Ledger.into()
                        }else{error};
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
        response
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
) -> Result<(Bytes, bool), Failure> {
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
        StreamEvent::Complete(finish, usage) => (Some(finish), usage.downstream(), true),
        StreamEvent::Observation(_) => return Err(F::Internal.into()),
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
    *remaining = remaining.checked_sub(output.len()).ok_or(F::Malformed)?;
    Ok((Bytes::from(output), terminal))
}
