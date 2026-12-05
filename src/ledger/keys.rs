use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

use super::{Error, Ledger, unix_time};
use crate::config::{GatewayConfig, KeyConfig, identifier};

pub(crate) const MAX_ACTIVE_KEYS: i64 = 64;

#[derive(Serialize)]
pub(crate) struct KeyListing {
    id: String,
    aliases: BTreeSet<String>,
    created_at: i64,
    revoked_at: Option<i64>,
}

type KeyRow = (String, Vec<u8>, String, u32, u32, i64);

impl Ledger {
    pub(crate) async fn active_keys(
        &self,
        gateway: &GatewayConfig,
    ) -> Result<BTreeMap<String, KeyConfig>, Error> {
        let rows:Vec<KeyRow>=sqlx::query_as("SELECT id,digest,aliases,rate,burst,concurrency FROM gateway_keys WHERE revoked_at IS NULL ORDER BY id LIMIT 65")
            .fetch_all(&self.pool).await?;
        if rows.len() > MAX_ACTIVE_KEYS as usize {
            return Err(Error::Invalid);
        }
        rows.into_iter()
            .map(|(id, digest, aliases, rate, burst, concurrency)| {
                let mut aliases: BTreeSet<String> =
                    serde_json::from_str(&aliases).map_err(|_| Error::Invalid)?;
                aliases.retain(|alias| gateway.models.contains_key(alias));
                Ok((
                    id,
                    KeyConfig {
                        digest: digest.try_into().map_err(|_| Error::Invalid)?,
                        aliases,
                        rate_per_second: rate,
                        burst,
                        concurrency: usize::try_from(concurrency)
                            .map_err(|_| Error::Invalid)?
                            .min(gateway.limits.requests),
                    },
                ))
            })
            .collect()
    }

    pub(crate) async fn create_key(
        &self,
        id: &str,
        aliases: Vec<String>,
        gateway: &GatewayConfig,
    ) -> Result<String, Error> {
        let count = aliases.len();
        let aliases: BTreeSet<_> = aliases.into_iter().collect();
        if !identifier(id, 64)
            || aliases.is_empty()
            || aliases.len() != count
            || aliases
                .iter()
                .any(|alias| !gateway.models.contains_key(alias))
        {
            return Err(Error::Invalid);
        }
        let mut random = [0_u8; 32];
        getrandom::fill(&mut random).map_err(|_| Error::Database)?;
        let mut token = String::from("wb_dev_");
        for byte in random {
            write!(token, "{byte:02x}").map_err(|_| Error::Database)?;
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let key = KeyConfig {
            digest,
            aliases,
            concurrency: gateway.limits.requests,
            burst: 1000,
            rate_per_second: 1000,
        };
        let mut keys = BTreeMap::new();
        keys.insert(id.to_owned(), key);
        self.insert_keys(&keys, false).await?;
        Ok(token)
    }

    pub(crate) async fn import_keys(&self, gateway: &GatewayConfig) -> Result<usize, Error> {
        self.insert_keys(&gateway.keys, true).await
    }

    async fn insert_keys(
        &self,
        keys: &BTreeMap<String, KeyConfig>,
        repeatable: bool,
    ) -> Result<usize, Error> {
        let mut tx = self.writer().await?;
        let mut added = 0;
        let active: i64 =
            sqlx::query_scalar("SELECT count(*) FROM gateway_keys WHERE revoked_at IS NULL")
                .fetch_one(&mut *tx)
                .await?;
        for (id, key) in keys {
            let aliases = serde_json::to_string(&key.aliases).map_err(|_| Error::Invalid)?;
            let concurrency = i64::try_from(key.concurrency).map_err(|_| Error::Invalid)?;
            let existing:Option<KeyRow>=sqlx::query_as("SELECT id,digest,aliases,rate,burst,concurrency FROM gateway_keys WHERE id=? OR digest=? LIMIT 1")
                .bind(id).bind(key.digest.as_slice()).fetch_optional(&mut *tx).await?;
            if let Some((old_id, digest, old_aliases, rate, burst, limit)) = existing {
                if repeatable
                    && old_id == *id
                    && digest == key.digest
                    && old_aliases == aliases
                    && rate == key.rate_per_second
                    && burst == key.burst
                    && limit == concurrency
                {
                    continue;
                }
                return Err(Error::Conflict);
            }
            if active + added as i64 >= MAX_ACTIVE_KEYS {
                return Err(Error::Invalid);
            }
            sqlx::query("INSERT INTO gateway_keys(id,digest,aliases,rate,burst,concurrency,created_at) VALUES(?,?,?,?,?,?,?)")
                .bind(id).bind(key.digest.as_slice()).bind(aliases).bind(i64::from(key.rate_per_second))
                .bind(i64::from(key.burst)).bind(concurrency).bind(unix_time()).execute(&mut *tx).await?;
            added += 1;
        }
        tx.commit().await?;
        Ok(added)
    }

    pub(crate) async fn revoke(&self, id: &str) -> Result<(), Error> {
        if !identifier(id, 64) {
            return Err(Error::Invalid);
        }
        let mut tx = self.writer().await?;
        let n = sqlx::query("UPDATE gateway_keys SET revoked_at=coalesce(revoked_at,?) WHERE id=?")
            .bind(unix_time())
            .bind(id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        if n != 1 {
            return Err(Error::Missing);
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn list_keys(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<Vec<KeyListing>, Error> {
        if (!after.is_empty() && !identifier(after, 64)) || !(1..=200).contains(&limit) {
            return Err(Error::Invalid);
        }
        let rows:Vec<(String,String,i64,Option<i64>)>=sqlx::query_as("SELECT id,aliases,created_at,revoked_at FROM gateway_keys WHERE id>? ORDER BY id LIMIT ?")
            .bind(after).bind(i64::from(limit)).fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|(id, aliases, created_at, revoked_at)| {
                Ok(KeyListing {
                    id,
                    aliases: serde_json::from_str(&aliases).map_err(|_| Error::Invalid)?,
                    created_at,
                    revoked_at,
                })
            })
            .collect()
    }
}
