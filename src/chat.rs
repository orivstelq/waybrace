use serde::{Deserialize, Serialize};

use crate::{api_error::ApiError, config::Limits};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChatRequest {
    pub(crate) model: String,
    pub(crate) messages: Vec<Message>,
    #[serde(default)]
    pub(crate) stream: bool,
    #[serde(default, deserialize_with = "present_token_count")]
    max_tokens: Option<u32>,
}

fn present_token_count<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<u32>, D::Error> {
    u32::deserialize(de).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Message {
    role: Role,
    content: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Role {
    System,
    User,
    Assistant,
}

impl ChatRequest {
    pub(crate) fn output_tokens(&self, limits: Limits) -> Result<u32, ApiError> {
        let max_tokens = self.max_tokens.unwrap_or(limits.max_output_tokens);
        if self.model.is_empty()
            || self.messages.len() > limits.messages
            || !(1..=limits.max_output_tokens).contains(&max_tokens)
        {
            return Err(ApiError::InvalidRequest);
        }

        let mut saw_user = false;
        for message in &self.messages {
            match message.role {
                Role::System if !saw_user => {}
                Role::User => saw_user = true,
                Role::Assistant if saw_user => {}
                _ => return Err(ApiError::InvalidRequest),
            }
        }
        if !saw_user {
            return Err(ApiError::InvalidRequest);
        }
        Ok(max_tokens)
    }
}
