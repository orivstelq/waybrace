use axum::http::{HeaderMap, header::AUTHORIZATION};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::config::KeyConfig;

pub(crate) fn authenticate<'a>(
    headers: &HeaderMap,
    keys: &'a BTreeMap<String, KeyConfig>,
) -> Option<&'a KeyConfig> {
    let mut headers = headers.get_all(AUTHORIZATION).iter();
    let (scheme, token) = headers.next()?.to_str().ok()?.split_once(' ')?;
    if headers.next().is_some()
        || !scheme.eq_ignore_ascii_case("Bearer")
        || !has_token_format(token, "wb_dev_")
    {
        return None;
    }

    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut matched = None;
    for key in keys.values() {
        if bool::from(key.digest.ct_eq(&digest)) {
            matched = Some(key);
        }
    }
    matched
}

pub(crate) fn has_token_format(token: &str, prefix: &str) -> bool {
    token.strip_prefix(prefix).is_some_and(|suffix| {
        suffix.len() == 64 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit())
    })
}
use std::collections::BTreeMap;
