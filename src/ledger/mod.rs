mod keys;
#[cfg(test)]
pub(crate) mod tests;

use serde::{Deserialize, Serialize};
use sqlx::{
    ConnectOptions, Connection, Sqlite, SqliteConnection, SqlitePool, Transaction,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{
    fs::File,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, timeout, timeout_at};

use crate::{
    pricing::{LedgerConfig, RateCard},
    provider::UsageEvidence,
};

const DAY: i64 = 86_400;
const RECOVERY_BATCH: i64 = 100;
static MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!();

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Evidence {
    Unknown,
    Partial,
    Reported,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Financial {
    Settled,
    Uncertain,
    Failed,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("Ledger database is unavailable.")]
    Database,
    #[error("Ledger storage requires a private directory and regular private files.")]
    Storage,
    #[error("Ledger database is already owned by Waybrace.")]
    Owned,
    #[error("Ledger operation exceeded its deadline.")]
    Timeout,
    #[error("Budget exceeded.")]
    BudgetExceeded,
    #[error("The ledger identity or evidence conflicts with existing state.")]
    Conflict,
    #[error("Invalid ledger entry, adjustment, or key policy.")]
    Invalid,
    #[error("Ledger entry does not exist.")]
    Missing,
    #[error("Ledger settings are required.")]
    MissingConfig,
}

impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        Self::Database
    }
}

pub(crate) struct Ledger {
    // Drop/close the pool before releasing the advisory owner file.
    pool: SqlitePool,
    _ownership: File,
    pub(crate) config: LedgerConfig,
}

pub(crate) struct Reservation<'a> {
    pub(crate) request_id: &'a str,
    pub(crate) ordinal: usize,
    pub(crate) key: &'a str,
    pub(crate) target: &'a str,
    pub(crate) provider: &'a str,
    pub(crate) model: &'a str,
    pub(crate) rates: &'a RateCard,
    pub(crate) input_estimate: i64,
    pub(crate) output_allowance: u32,
    pub(crate) exposure: i64,
}

#[derive(Clone, Copy, Default, Serialize, Deserialize, sqlx::FromRow)]
pub(crate) struct Exposure {
    pub(crate) settled_micro: i64,
    pub(crate) reserved_micro: i64,
    pub(crate) unresolved_micro: i64,
}

impl Exposure {
    fn available(self, limit: i64) -> i128 {
        i128::from(limit)
            - i128::from(self.settled_micro)
            - i128::from(self.reserved_micro)
            - i128::from(self.unresolved_micro)
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Summary {
    pub(crate) day_utc: i64,
    pub(crate) scope: String,
    pub(crate) limit_micro: i64,
    #[serde(flatten)]
    pub(crate) exposure: Exposure,
    pub(crate) remaining_micro: i64,
    pub(crate) exhausted: bool,
}

#[derive(Serialize, sqlx::FromRow)]
pub(crate) struct Unresolved {
    pub(crate) id: String,
    request_id: String,
    ordinal: i64,
    key_id: String,
    target: String,
    provider: String,
    model: String,
    day_utc: i64,
    pricing_revision: String,
    evidence_kind: String,
    reserved_micro: i64,
    state: String,
}

#[derive(sqlx::FromRow)]
struct CurrentAttempt {
    state: String,
    rates: String,
    evidence: Option<String>,
    charge_micro: Option<i64>,
}

pub(crate) fn unix_time() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_secs()).ok())
        .unwrap_or(0)
}

pub(crate) fn attempt_id(request: &str, ordinal: usize) -> String {
    format!("{request}-{ordinal:02}")
}

impl Ledger {
    pub(crate) async fn open(config: LedgerConfig) -> Result<Self, Error> {
        Self::open_owned(config, false).await
    }

    pub(crate) async fn open_read(config: LedgerConfig) -> Result<Self, Error> {
        Self::open_owned(config, true).await
    }

    async fn open_owned(mut config: LedgerConfig, read_only: bool) -> Result<Self, Error> {
        let (path, ownership) = open_storage(&config.path, !read_only)?;
        config.path = path;
        let busy = Duration::from_millis(config.busy_ms);
        let connect = SqliteConnectOptions::new()
            .filename(&config.path)
            .create_if_missing(false)
            .read_only(read_only)
            .foreign_keys(true)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(busy)
            .command_buffer_size(8)
            .row_buffer_size(32)
            .statement_cache_capacity(48)
            .disable_statement_logging();
        if !read_only {
            // Initialize WAL once under exclusive ownership. Opening later
            // connections must neither change journal mode nor re-run recovery.
            let bootstrap = timeout(Duration::from_secs(30), async {
                let mut connection = connect
                    .clone()
                    .journal_mode(SqliteJournalMode::Wal)
                    .connect()
                    .await?;
                let initialized = async {
                    verify_connection(&mut connection, busy).await?;
                    MIGRATIONS
                        .run(&mut connection)
                        .await
                        .map_err(|_| Error::Database)?;
                    Self::recover_connection(&mut connection).await
                }
                .await;
                let closed = connection.close().await;
                initialized?;
                closed?;
                Ok::<_, Error>(())
            })
            .await;
            match bootstrap {
                Ok(result) => result?,
                Err(_) => {
                    // SQLx's SQLite worker may still be winding down after
                    // cancellation. Keep exclusive ownership until process exit.
                    std::mem::forget(ownership);
                    return Err(Error::Timeout);
                }
            }
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(config.connections)
            .acquire_timeout(Duration::from_millis(config.acquire_ms))
            .after_connect(move |connection, _| Box::pin(verify_connection(connection, busy)))
            .connect_lazy_with(connect);
        Ok(Self {
            pool,
            _ownership: ownership,
            config,
        })
    }

    pub(crate) async fn close(self) {
        let deadline = Instant::now() + self.config.operation_timeout();
        self.close_by(deadline).await;
    }

    pub(crate) async fn close_by(self, deadline: Instant) {
        if timeout_at(deadline, self.pool.close()).await.is_err() {
            // A queued SQLite operation can outlive its waiting future. Keep
            // ownership until process exit if the pool cannot drain in time.
            std::mem::forget(self._ownership);
        }
    }

    pub(crate) async fn bounded<T>(
        &self,
        deadline: Instant,
        future: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::Timeout);
        }
        timeout_at(deadline.min(now + self.config.operation_timeout()), future)
            .await
            .map_err(|_| Error::Timeout)?
    }

    async fn writer(&self) -> Result<Transaction<'static, Sqlite>, Error> {
        Ok(self.pool.begin_with("BEGIN IMMEDIATE").await?)
    }

    pub(crate) async fn reserve(
        &self,
        request: Reservation<'_>,
        now: i64,
    ) -> Result<String, Error> {
        let ordinal = i64::try_from(request.ordinal).map_err(|_| Error::Invalid)?;
        let id = attempt_id(request.request_id, request.ordinal);
        let rates = serde_json::to_string(request.rates).map_err(|_| Error::Invalid)?;
        let mut tx = self.writer().await?;
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM gateway_keys WHERE id=? AND revoked_at IS NULL)",
        )
        .bind(request.key)
        .fetch_one(&mut *tx)
        .await?;
        if !active {
            return Err(Error::Invalid);
        }
        let wall_day = now / DAY;
        let day=sqlx::query_scalar!("UPDATE ledger_clock SET newest_day=max(newest_day,?) WHERE singleton=1 RETURNING newest_day AS \"newest_day!: i64\"",wall_day)
            .fetch_one(&mut *tx).await?;
        let instance = self.config.instance_limit_micro;
        let key_limit = self.config.key_limit(request.key);
        let all = exposure(&mut tx, day, None).await?;
        let per_key = exposure(&mut tx, day, Some(request.key)).await?;
        if all.available(instance) < i128::from(request.exposure)
            || per_key.available(key_limit) < i128::from(request.exposure)
        {
            tx.rollback().await?;
            return Err(Error::BudgetExceeded);
        }
        for (scope, limit) in [
            ("instance".to_owned(), instance),
            (format!("key:{}", request.key), key_limit),
        ] {
            sqlx::query("INSERT INTO budget_windows VALUES (?,?,?) ON CONFLICT(scope,day) DO UPDATE SET limit_micro=excluded.limit_micro")
                .bind(scope).bind(day).bind(limit).execute(&mut *tx).await?;
        }
        sqlx::query("INSERT INTO attempts
            (id,request_id,ordinal,key_id,target,provider,model,day,pricing_revision,rates,input_estimate,
            output_allowance,reserved_micro,instance_limit_micro,key_limit_micro,state,evidence_kind,reserved_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'reserved','estimated',?)")
            .bind(&id).bind(request.request_id).bind(ordinal).bind(request.key).bind(request.target)
            .bind(request.provider).bind(request.model).bind(day).bind(&request.rates.revision)
            .bind(rates).bind(request.input_estimate).bind(i64::from(request.output_allowance))
            .bind(request.exposure).bind(instance).bind(key_limit).bind(now).execute(&mut *tx).await?;
        journal(&mut tx, &id, "reserve", now, Some(request.exposure), None).await?;
        tx.commit().await?;
        Ok(id)
    }

    pub(crate) async fn dispatch(&self, id: &str, now: i64) -> Result<(), Error> {
        let mut tx = self.writer().await?;
        let changed=sqlx::query!("UPDATE attempts SET state='dispatched',dispatched_at=?,evidence_kind='unknown' WHERE id=? AND state='reserved'",now,id)
            .execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            return Err(Error::Conflict);
        }
        journal(&mut tx, id, "dispatch", now, None, None).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn release_unused(&self, id: &str, now: i64) -> Result<(), Error> {
        let mut tx = self.writer().await?;
        let changed = sqlx::query(
            "UPDATE attempts SET state='released',finalized_at=? WHERE id=? AND state='reserved'",
        )
        .bind(now)
        .bind(id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if changed != 1 {
            return Err(Error::Conflict);
        }
        journal(&mut tx, id, "release", now, None, None).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn observe(&self, id: &str, evidence: UsageEvidence) -> Result<(), Error> {
        if evidence == UsageEvidence::Unknown {
            return Ok(());
        }
        let serialized = serde_json::to_string(&evidence).map_err(|_| Error::Invalid)?;
        let mut tx = self.writer().await?;
        // The decoder has not authenticated a terminal sequence yet, even
        // when some counters look complete. This is still provisional.
        let changed=sqlx::query("UPDATE attempts SET evidence=?,evidence_kind='partial' WHERE id=? AND state='dispatched'")
            .bind(serialized).bind(id).execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            return Err(Error::Conflict);
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn finalize(
        &self,
        id: &str,
        evidence: UsageEvidence,
        terminal: bool,
        now: i64,
    ) -> Result<
        (
            crate::operations::replay::Financial,
            crate::operations::replay::Evidence,
        ),
        Error,
    > {
        let mut tx = self.writer().await?;
        let row = sqlx::query_as::<_, CurrentAttempt>(
            "SELECT state,rates,evidence,charge_micro FROM attempts WHERE id=?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::Missing)?;
        let rates: RateCard = serde_json::from_str(&row.rates).map_err(|_| Error::Invalid)?;
        let supplied = if evidence == UsageEvidence::Unknown {
            None
        } else {
            Some(serde_json::to_string(&evidence).map_err(|_| Error::Invalid)?)
        };
        let charge = if terminal {
            rates.charge(evidence)
        } else {
            None
        };
        let (state, kind, event) = match (charge, supplied.as_ref().or(row.evidence.as_ref())) {
            (Some(_), _) => ("settled", "reported", "settle"),
            (None, Some(_)) => ("uncertain", "partial", "uncertain"),
            (None, None) => ("uncertain", "unknown", "uncertain"),
        };
        let result = (
            if charge.is_some() {
                Financial::Settled
            } else {
                Financial::Uncertain
            },
            match kind {
                "reported" => Evidence::Reported,
                "partial" => Evidence::Partial,
                _ => Evidence::Unknown,
            },
        );
        let stored = supplied.or_else(|| row.evidence.clone());
        if row.state != "dispatched" {
            if row.state == state && row.evidence == stored && row.charge_micro == charge {
                tx.rollback().await?;
                return Ok(result);
            }
            return Err(Error::Conflict);
        }
        let changed=sqlx::query("UPDATE attempts SET state=?,evidence_kind=?,evidence=?,charge_micro=?,finalized_at=? WHERE id=? AND state='dispatched'")
            .bind(state).bind(kind).bind(stored).bind(charge).bind(now).bind(id)
            .execute(&mut *tx).await?.rows_affected();
        if changed != 1 {
            return Err(Error::Conflict);
        }
        journal(&mut tx, id, event, now, charge, None).await?;
        tx.commit().await?;
        Ok(result)
    }

    #[cfg(test)]
    async fn recover(&self) -> Result<(), Error> {
        let mut connection = self.pool.acquire().await?;
        Self::recover_connection(&mut connection).await
    }

    async fn recover_connection(connection: &mut SqliteConnection) -> Result<(), Error> {
        loop {
            let mut tx = connection.begin_with("BEGIN IMMEDIATE").await?;
            let batch = sqlx::query_as::<_, (String, String)>(
                "SELECT id,state FROM attempts WHERE state IN ('reserved','dispatched') LIMIT ?",
            )
            .bind(RECOVERY_BATCH)
            .fetch_all(&mut *tx)
            .await?;
            if batch.is_empty() {
                tx.rollback().await?;
                return Ok(());
            }
            let now = unix_time();
            for (id, state) in batch {
                let (next, event) = if state == "reserved" {
                    ("released", "recover_release")
                } else {
                    ("uncertain", "recover_uncertain")
                };
                sqlx::query("UPDATE attempts SET state=?,finalized_at=? WHERE id=? AND state=?")
                    .bind(next)
                    .bind(now)
                    .bind(&id)
                    .bind(state)
                    .execute(&mut *tx)
                    .await?;
                journal(&mut tx, &id, event, now, None, None).await?;
            }
            tx.commit().await?;
        }
    }

    pub(crate) async fn summary(&self, key: Option<&str>, now: i64) -> Result<Summary, Error> {
        self.summary_from(&self.pool, key, now).await
    }

    pub(crate) async fn summary_from(
        &self,
        pool: &SqlitePool,
        key: Option<&str>,
        now: i64,
    ) -> Result<Summary, Error> {
        let mut tx = pool.begin().await?;
        if let Some(key) = key {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM gateway_keys WHERE id=?)")
                    .bind(key)
                    .fetch_one(&mut *tx)
                    .await?;
            if !exists {
                return Err(Error::Missing);
            }
        }
        let recorded: i64 =
            sqlx::query_scalar("SELECT newest_day FROM ledger_clock WHERE singleton=1")
                .fetch_one(&mut *tx)
                .await?;
        let day = recorded.max(now / DAY);
        let exposure = exposure(&mut tx, day, key).await?;
        tx.commit().await?;
        let limit = key.map_or(self.config.instance_limit_micro, |key| {
            self.config.key_limit(key)
        });
        let available = exposure.available(limit);
        Ok(Summary {
            day_utc: day,
            scope: key.map_or_else(|| "instance".into(), |key| format!("key:{key}")),
            limit_micro: limit,
            exposure,
            remaining_micro: available.max(0) as i64,
            exhausted: available < 0,
        })
    }

    pub(crate) async fn unresolved(
        &self,
        after: &str,
        limit: u32,
    ) -> Result<Vec<Unresolved>, Error> {
        if after.len() > 100 || !(1..=200).contains(&limit) {
            return Err(Error::Invalid);
        }
        Ok(sqlx::query_as(
            "SELECT id,request_id,ordinal,key_id,target,provider,model,day AS day_utc,
            pricing_revision,evidence_kind,reserved_micro,state FROM attempts
            WHERE state IN ('dispatched','uncertain') AND id>? ORDER BY id LIMIT ?",
        )
        .bind(after)
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?)
    }

    pub(crate) async fn reconcile(
        &self,
        id: &str,
        amount: i64,
        reason: &str,
        now: i64,
    ) -> Result<(), Error> {
        if amount < 0
            || !matches!(
                reason,
                "provider-confirmed" | "invoice-reviewed" | "operator-waiver"
            )
            || id.len() > 100
        {
            return Err(Error::Invalid);
        }
        let mut tx = self.writer().await?;
        let row: Option<(String, Option<i64>)> =
            sqlx::query_as("SELECT state,charge_micro FROM attempts WHERE id=?")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?;
        let (state, charge) = row.ok_or(Error::Missing)?;
        if state == "reconciled" {
            let previous: Option<String> = sqlx::query_scalar(
                "SELECT reason FROM ledger_journal WHERE attempt_id=? AND event='reconcile'",
            )
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
            if charge == Some(amount) && previous.as_deref() == Some(reason) {
                tx.rollback().await?;
                return Ok(());
            }
            return Err(Error::Conflict);
        }
        if state != "uncertain" {
            return Err(Error::Conflict);
        }
        sqlx::query("UPDATE attempts SET state='reconciled',charge_micro=?,finalized_at=? WHERE id=? AND state='uncertain'")
            .bind(amount).bind(now).bind(id).execute(&mut *tx).await?;
        journal(&mut tx, id, "reconcile", now, Some(amount), Some(reason)).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn verify_connection(
    connection: &mut SqliteConnection,
    busy: Duration,
) -> Result<(), sqlx::Error> {
    let (wal, full, keys, wait): (String, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT journal_mode FROM pragma_journal_mode),
                (SELECT synchronous FROM pragma_synchronous),
                (SELECT foreign_keys FROM pragma_foreign_keys),
                (SELECT timeout FROM pragma_busy_timeout)",
    )
    .fetch_one(connection)
    .await?;
    if wal != "wal" || full != 2 || keys != 1 || u128::try_from(wait).ok() != Some(busy.as_millis())
    {
        return Err(sqlx::Error::Protocol("SQLite policy mismatch".into()));
    }
    Ok(())
}

async fn exposure(
    connection: &mut SqliteConnection,
    day: i64,
    key: Option<&str>,
) -> Result<Exposure, Error> {
    // STRICT columns and integer SUM reject overflow instead of promoting to REAL.
    // Open exposure includes all windows, with each attempt present in one bucket.
    let scope=sqlx::query_as("SELECT
        coalesce(sum(CASE WHEN state IN ('settled','reconciled') THEN charge_micro ELSE 0 END),0) AS settled_micro,
        coalesce(sum(CASE WHEN state='reserved' THEN reserved_micro ELSE 0 END),0) AS reserved_micro,
        coalesce(sum(CASE WHEN state IN ('dispatched','uncertain') THEN reserved_micro ELSE 0 END),0) AS unresolved_micro
        FROM attempts
        WHERE ((state IN ('settled','reconciled') AND day=?) OR state IN ('reserved','dispatched','uncertain'))
          AND (? IS NULL OR key_id=?)")
        .bind(day).bind(key).bind(key).fetch_one(connection).await?;
    Ok(scope)
}

async fn journal(
    connection: &mut SqliteConnection,
    id: &str,
    event: &'static str,
    now: i64,
    amount: Option<i64>,
    reason: Option<&str>,
) -> Result<(), Error> {
    sqlx::query(
        "INSERT INTO ledger_journal(attempt_id,event,at,amount_micro,reason) VALUES (?,?,?,?,?)",
    )
    .bind(id)
    .bind(event)
    .bind(now)
    .bind(amount)
    .bind(reason)
    .execute(connection)
    .await?;
    Ok(())
}

#[cfg(unix)]
fn open_storage(input: &Path, create: bool) -> Result<(std::path::PathBuf, File), Error> {
    use std::{
        fs::{self, OpenOptions, TryLockError},
        os::unix::fs::{MetadataExt, OpenOptionsExt},
    };
    fn private_file(path: &Path, create: bool) -> Result<File, Error> {
        if let Ok(metadata) = fs::symlink_metadata(path)
            && (!metadata.is_file() || metadata.nlink() != 1 || metadata.mode() & 0o077 != 0)
        {
            return Err(Error::Storage);
        }
        let file = OpenOptions::new()
            .create(create)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .map_err(|_| Error::Storage)?;
        let metadata = file.metadata().map_err(|_| Error::Storage)?;
        if !metadata.is_file() || metadata.nlink() != 1 || metadata.mode() & 0o077 != 0 {
            return Err(Error::Storage);
        }
        Ok(file)
    }
    let directory = input
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .map_err(|_| Error::Storage)?;
    let metadata = directory.metadata().map_err(|_| Error::Storage)?;
    if !metadata.is_dir() || metadata.mode() & 0o077 != 0 {
        return Err(Error::Storage);
    }
    let name = input.file_name().ok_or(Error::Storage)?;
    let path = directory.join(name);
    // Use a distinct file from SQLite's own lock domain. The operator must
    // not remove or replace this file or move the database while it is open.
    let mut lock_name = name.to_owned();
    lock_name.push(".waybrace-lock");
    let lock = private_file(&directory.join(lock_name), create)?;
    lock.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => Error::Owned,
        _ => Error::Storage,
    })?;
    drop(private_file(&path, create)?);
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = name.to_owned();
        sidecar.push(suffix);
        if let Ok(metadata) = fs::symlink_metadata(directory.join(sidecar))
            && (!metadata.is_file() || metadata.nlink() != 1 || metadata.mode() & 0o077 != 0)
        {
            return Err(Error::Storage);
        }
    }
    Ok((path, lock))
}

#[cfg(not(unix))]
fn open_storage(_: &Path, _: bool) -> Result<(std::path::PathBuf, File), Error> {
    Err(Error::Storage)
}

pub(crate) struct Account {
    pub(crate) ledger: std::sync::Arc<Ledger>,
    pub(crate) id: String,
    pub(crate) ordinal: usize,
    pub(crate) observer: Option<std::sync::Arc<crate::operations::RequestObservation>>,
}

impl Account {
    pub(crate) async fn next(
        &self,
        reader: &mut crate::provider::StreamReader,
        until: Instant,
    ) -> Result<crate::provider::StreamEvent, crate::failure::Failure> {
        use crate::provider::StreamEvent;
        loop {
            match reader.next(until).await? {
                StreamEvent::Observation(usage) => self.observe(usage, until).await?,
                event => return Ok(event),
            }
        }
    }

    pub(crate) async fn observe(
        &self,
        usage: UsageEvidence,
        until: Instant,
    ) -> Result<(), crate::failure::Failure> {
        if usage == UsageEvidence::Unknown {
            return Ok(());
        }
        self.ledger
            .bounded(until, self.ledger.observe(&self.id, usage))
            .await
            .map_err(|_| crate::failure::FailureKind::Ledger.into())
    }

    pub(crate) async fn finalize(
        &self,
        usage: UsageEvidence,
        terminal: bool,
        until: Instant,
    ) -> Result<(), crate::failure::Failure> {
        let result = self
            .ledger
            .bounded(
                until,
                self.ledger.finalize(&self.id, usage, terminal, unix_time()),
            )
            .await;
        if let Some(observer) = &self.observer {
            let (state, evidence) = result.as_ref().copied().unwrap_or((
                Financial::Failed,
                if usage == UsageEvidence::Unknown {
                    Evidence::Unknown
                } else {
                    Evidence::Partial
                },
            ));
            observer.accounting(self.ordinal, state, evidence);
        }
        result
            .map(|_| ())
            .map_err(|_| crate::failure::FailureKind::Ledger.into())
    }

    pub(crate) fn stream_terminal(&self) {
        if let Some(observer) = &self.observer {
            observer.stream_terminal();
        }
    }

    pub(crate) fn stream_error(&self) {
        if let Some(observer) = &self.observer {
            observer.stream_error();
        }
    }
}
