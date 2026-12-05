use std::{
    io::{self, Write},
    sync::{
        Arc, Mutex,
        mpsc::{self, SyncSender},
    },
    thread::{self, JoinHandle},
};

use tracing_subscriber::{filter::filter_fn, layer::SubscriberExt, util::SubscriberInitExt};

use super::{
    TARGET,
    config::{LogFormat, Settings, Verbosity},
    metrics::Metrics,
};

const MAX_EVENT_BYTES: usize = 4096;
type Sender = Arc<Mutex<Option<SyncSender<Vec<u8>>>>>;

pub(crate) struct Logs {
    queue: Sender,
    worker: Option<JoinHandle<()>>,
}

impl Logs {
    pub(crate) fn start(config: &Settings, metrics: &Metrics) -> Option<Self> {
        if matches!(config.logs, LogFormat::Off) {
            return None;
        }
        let drops = metrics.dropped.with_label_values(&["log_queue"]);
        let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(128);
        let queue = Arc::new(Mutex::new(Some(tx)));
        let worker = thread::Builder::new()
            .name("waybrace-logs".into())
            .spawn(move || {
                let mut diagnostics = io::stderr().lock();
                while let Ok(event) = rx.recv() {
                    if diagnostics.write_all(&event).is_err() {
                        break;
                    }
                }
            })
            .ok();
        let owner = Self {
            queue: queue.clone(),
            worker,
        };
        if owner.worker.is_none() {
            drops.inc();
            return None;
        }
        let max = match config.verbosity {
            Verbosity::Warn => tracing::Level::WARN,
            Verbosity::Info => tracing::Level::INFO,
            Verbosity::Debug => tracing::Level::DEBUG,
        };
        let filter =
            filter_fn(move |metadata| metadata.target() == TARGET && *metadata.level() <= max);
        let log = tracing_subscriber::fmt::layer()
            .with_writer(move || Message {
                queue: queue.clone(),
                bytes: Vec::new(),
                overflow: false,
                drops: drops.clone(),
            })
            .with_ansi(false)
            .with_target(false);
        let installed = match config.logs {
            LogFormat::Text => tracing_subscriber::registry()
                .with(filter)
                .with(log.compact())
                .try_init(),
            LogFormat::Json => tracing_subscriber::registry()
                .with(filter)
                .with(log.json().flatten_event(true))
                .try_init(),
            LogFormat::Off => return None,
        };
        installed.ok().map(|()| owner)
    }

    pub(crate) async fn finish(mut self, deadline: tokio::time::Instant) {
        self.close();
        if let Some(worker) = self.worker.take() {
            while !worker.is_finished() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            if worker.is_finished() {
                let _ = worker.join();
            }
            // An undrained external stderr pipe may block the OS write.
            // The dedicated thread cannot delay process shutdown.
        }
    }

    fn close(&self) {
        if let Ok(mut queue) = self.queue.lock() {
            queue.take();
        }
    }
}

impl Drop for Logs {
    fn drop(&mut self) {
        self.close();
    }
}

struct Message {
    queue: Sender,
    bytes: Vec<u8>,
    overflow: bool,
    drops: prometheus::IntCounter,
}

impl Write for Message {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_EVENT_BYTES.saturating_sub(self.bytes.len()) {
            self.overflow = true;
        }
        if !self.overflow {
            self.bytes.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for Message {
    fn drop(&mut self) {
        if self.bytes.is_empty() && !self.overflow {
            return;
        }
        if !self.overflow
            && let Ok(queue) = self.queue.try_lock()
            && let Some(sender) = queue.as_ref()
            && sender.try_send(std::mem::take(&mut self.bytes)).is_ok()
        {
            return;
        }
        self.drops.inc();
    }
}
