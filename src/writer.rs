use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use clickhouse::Client;
use tokio::sync::mpsc;
use tokio::time::interval;
use tokio_util::sync::CancellationToken;

use crate::clickhouse::{classify_error, ErrorKind};
use crate::config::Config;
use crate::health::BackendHealth;
use crate::metrics::Metrics;
use crate::model::RawRow;
use crate::sqlite::Queue;

pub async fn run(
    cfg: Arc<Config>,
    client: Client,
    health: Arc<BackendHealth>,
    queue: Queue,
    mut rx: mpsc::Receiver<RawRow>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) {
    let batch_size = cfg.clickhouse.batch_size;
    let mut buf: Vec<RawRow> = Vec::with_capacity(batch_size);
    let mut ticker = interval(Duration::from_millis(cfg.clickhouse.flush_interval_ms));
    ticker.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = ticker.tick() => {
                if !buf.is_empty() {
                    flush(&cfg, &client, &health, &queue, &mut buf, &metrics).await;
                }
            }
            maybe = rx.recv() => {
                match maybe {
                    Some(row) => {
                        buf.push(row);
                        if buf.len() >= batch_size {
                            flush(&cfg, &client, &health, &queue, &mut buf, &metrics).await;
                        }
                    }
                    None => {
                        tracing::info!("ch_writer: input channel closed");
                        break;
                    }
                }
            }
        }
    }

    // Drain any remaining rows so they are either sent to CH or persisted in SQLite.
    while let Ok(row) = rx.try_recv() {
        buf.push(row);
    }
    if !buf.is_empty() {
        tracing::info!(pending = buf.len(), "ch_writer: final flush before shutdown");
        flush(&cfg, &client, &health, &queue, &mut buf, &metrics).await;
    }
    tracing::info!("ch_writer: shutdown complete");
}

async fn flush(
    cfg: &Config,
    client: &Client,
    health: &BackendHealth,
    queue: &Queue,
    buf: &mut Vec<RawRow>,
    metrics: &Metrics,
) {
    let batch: Vec<RawRow> = std::mem::take(buf);
    if batch.is_empty() {
        return;
    }
    let n = batch.len() as u64;

    if health.should_attempt_direct() {
        let timeout = Duration::from_millis(cfg.clickhouse.insert_timeout_ms);
        let insert_fut = crate::clickhouse::insert::insert_batch(client, &batch);
        match tokio::time::timeout(timeout, insert_fut).await {
            Ok(Ok(())) => {
                metrics
                    .clickhouse_rows_inserted
                    .fetch_add(n, Ordering::Relaxed);
                health.record_success();
                return;
            }
            Ok(Err(e)) => {
                match classify_error(&e) {
                    ErrorKind::Transient => {
                        metrics
                            .clickhouse_insert_failures_transient
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    ErrorKind::Permanent => {
                        metrics
                            .clickhouse_insert_failures_permanent
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
                tracing::warn!(
                    error = %e,
                    rows = batch.len(),
                    "ClickHouse insert failed — falling back to SQLite queue"
                );
                health.record_failure();
            }
            Err(_) => {
                metrics
                    .clickhouse_insert_failures_transient
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    rows = batch.len(),
                    timeout_ms = cfg.clickhouse.insert_timeout_ms,
                    "ClickHouse insert timed out — falling back to SQLite queue"
                );
                health.record_failure();
            }
        }
    }

    // SQLite fallback path.
    match queue.insert_batch(batch).await {
        Ok(()) => {
            metrics.queue_rows_enqueued.fetch_add(n, Ordering::Relaxed);
        }
        Err(e) => {
            tracing::error!(
                error = %e,
                rows = n,
                "SQLite queue insert failed — rows lost; check disk and permissions"
            );
        }
    }
}
