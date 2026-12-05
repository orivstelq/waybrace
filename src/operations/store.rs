use std::time::Duration;

use serde::{Deserialize, Serialize};
use sqlx::{
    ConnectOptions, SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteSynchronous},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
    time::{Instant, interval, timeout, timeout_at},
};

use crate::ledger::{Ledger, unix_time};

use super::{
    config::Records,
    metrics::Metrics,
    replay::{self, Trace},
};

const WRITE_TIMEOUT: Duration = Duration::from_millis(100);

pub(crate) struct Workers {
    stop: watch::Sender<bool>,
    tasks: JoinSet<()>,
}

impl Default for Workers {
    fn default() -> Self {
        Self {
            stop: watch::channel(false).0,
            tasks: JoinSet::new(),
        }
    }
}

impl Workers {
    pub(crate) fn spawn<F>(&mut self, start: impl FnOnce(watch::Receiver<bool>) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.tasks.spawn(start(self.stop.subscribe()));
    }

    pub(crate) async fn finish(mut self, deadline: Instant) {
        self.stop.send_replace(true);
        if timeout_at(deadline, async {
            while self.tasks.join_next().await.is_some() {}
        })
        .await
        .is_err()
        {
            self.tasks.shutdown().await;
        }
    }
}

pub(crate) fn pool(ledger: &Ledger, read_only: bool, wait: Duration) -> SqlitePool {
    // The gateway owns the advisory lock throughout the lifetime of these
    // connections. A reader uses SQLite's read-only open mode independently.
    SqlitePoolOptions::new()
        .max_connections(if read_only { 2 } else { 1 })
        .acquire_timeout(wait)
        .connect_lazy_with(
            SqliteConnectOptions::new()
                .filename(&ledger.config.path)
                .read_only(read_only)
                .foreign_keys(true)
                .synchronous(SqliteSynchronous::Normal)
                .busy_timeout(Duration::ZERO)
                .command_buffer_size(4)
                .row_buffer_size(64)
                .disable_statement_logging(),
        )
}

pub(super) fn start(
    ledger: &Ledger,
    cfg: Records,
    metrics: &Metrics,
    workers: &mut Workers,
) -> mpsc::Sender<Trace> {
    let (tx, mut rx) = mpsc::channel(cfg.queue);
    let dropped = metrics.dropped.clone();
    let pool = pool(ledger, false, WRITE_TIMEOUT);
    workers.spawn(move |mut stop| async move {
        let mut cleanup = interval(Duration::from_secs(10));
        cleanup.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => {
                    rx.close();
                    while let Some(trace) = rx.recv().await {
                        persist(&pool, trace, cfg, &dropped).await;
                    }
                    break;
                }
                _ = cleanup.tick() => {
                    if !timeout(WRITE_TIMEOUT, expire(&pool, cfg)).await.is_ok_and(|r| r.is_ok()) {
                        dropped.with_label_values(&["retention_error"]).inc();
                    }
                }
                record = rx.recv() => {
                    let Some(trace) = record else { break };
                    persist(&pool, trace, cfg, &dropped).await;
                }
            }
        }
        pool.close().await;
    });
    tx
}

async fn expire(pool: &SqlitePool, cfg: Records) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM operational_records WHERE sequence IN
        (SELECT sequence FROM operational_records WHERE captured_at < ?
         ORDER BY captured_at, sequence LIMIT ?)",
    )
    .bind(unix_time().saturating_sub(cfg.max_age_seconds))
    .bind(cfg.cleanup_batch)
    .execute(pool)
    .await?;
    Ok(())
}

async fn persist(
    pool: &SqlitePool,
    mut trace: Trace,
    cfg: Records,
    dropped: &prometheus::IntCounterVec,
) {
    // Keep a surviving record explicitly incomplete after any dropped events.
    if !trace.complete {
        dropped.with_label_values(&["record_events"]).inc();
    }
    if trace.complete && trace.verify().is_err() {
        trace.complete = false;
        dropped.with_label_values(&["record_incomplete"]).inc();
    }
    let Ok(mut body) = serde_json::to_vec(&trace) else {
        dropped.with_label_values(&["record_encode"]).inc();
        return;
    };
    if body.len() > replay::MAX_BYTES {
        dropped.with_label_values(&["record_size"]).inc();
        trace.complete = false;
        trace.events.clear();
        let Ok(short) = serde_json::to_vec(&trace) else {
            return;
        };
        body = short;
    }
    let inserted = timeout(
        WRITE_TIMEOUT,
        sqlx::query(
            "INSERT INTO operational_records
        (request_id, captured_at, alias, complete, body)
        SELECT ?,?,?,?,? WHERE (SELECT count(*) FROM operational_records) < ?",
        )
        .bind(&trace.request_id)
        .bind(trace.captured_at)
        .bind(&trace.alias)
        .bind(trace.complete)
        .bind(body)
        .bind(cfg.max_records)
        .execute(pool),
    )
    .await;
    match inserted {
        Ok(Ok(result)) if result.rows_affected() == 1 => {}
        Ok(Ok(_)) => dropped.with_label_values(&["record_capacity"]).inc(),
        _ => dropped.with_label_values(&["record_storage"]).inc(),
    }
}

#[derive(Serialize, Deserialize, sqlx::FromRow)]
pub(crate) struct Recent {
    pub(crate) request_id: String,
    pub(crate) alias: String,
    pub(crate) captured_at: i64,
    pub(crate) complete: bool,
    pub(crate) delivery: Option<String>,
    pub(crate) ordinal: Option<i64>,
    pub(crate) target: Option<String>,
    pub(crate) accounting: Option<String>,
}

pub(crate) async fn recent(
    pool: &SqlitePool,
    limit: usize,
    cutoff: i64,
) -> Result<Vec<Recent>, sqlx::Error> {
    sqlx::query_as(
        "SELECT r.request_id, r.alias, r.captured_at, r.complete,
        json_extract(CAST(r.body AS TEXT), '$.delivery') AS delivery,
        a.ordinal, a.target, a.state AS accounting
        FROM (SELECT * FROM operational_records WHERE captured_at >= ?
              ORDER BY sequence DESC LIMIT ?) AS r
        LEFT JOIN attempts a ON a.id = (SELECT id FROM attempts
          WHERE request_id = r.request_id ORDER BY ordinal DESC LIMIT 1)
        ORDER BY r.sequence DESC",
    )
    .bind(cutoff)
    .bind(limit as i64)
    .fetch_all(pool)
    .await
}

#[derive(Serialize, Deserialize, sqlx::FromRow)]
pub(crate) struct Accounting {
    pub(crate) id: String,
    pub(crate) ordinal: i64,
    pub(crate) target: String,
    pub(crate) provider: String,
    pub(crate) state: String,
    pub(crate) pricing_revision: String,
    pub(crate) evidence_kind: String,
    pub(crate) reserved_micro: i64,
    pub(crate) charge_micro: Option<i64>,
    pub(crate) dispatched_at: Option<i64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Inspection {
    pub(crate) trace_status: String,
    pub(crate) trace: Option<Trace>,
    pub(crate) accounting: Vec<Accounting>,
}

pub(crate) async fn inspect(
    pool: &SqlitePool,
    id: &str,
    cutoff: Option<i64>,
) -> Result<Inspection, sqlx::Error> {
    let mut connection = pool.acquire().await?;
    let rows = sqlx::query_as(
        "SELECT id, ordinal, target, provider, state, pricing_revision,
        evidence_kind, reserved_micro, charge_micro, dispatched_at FROM attempts
        WHERE request_id = ? ORDER BY ordinal LIMIT 16",
    )
    .bind(id)
    .fetch_all(&mut *connection)
    .await?;
    let body: Option<Vec<u8>> = if let Some(cutoff) = cutoff {
        sqlx::query_scalar(
            "SELECT body FROM operational_records WHERE request_id = ? AND captured_at >= ?",
        )
        .bind(id)
        .bind(cutoff)
        .fetch_optional(&mut *connection)
        .await?
    } else {
        None
    };
    let trace = body.and_then(|b| serde_json::from_slice::<Trace>(&b).ok());
    let trace_status = match &trace {
        Some(trace) if trace.complete => "complete",
        Some(_) => "incomplete",
        None if !rows.is_empty() => "accounting_only",
        None => "missing_or_expired",
    };
    Ok(Inspection {
        trace_status: trace_status.into(),
        trace,
        accounting: rows,
    })
}
