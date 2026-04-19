use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use clickhouse::Client;
use tokio::time::interval;
use tokio_util::sync::CancellationToken;

use crate::clickhouse::{classify_error, ErrorKind};
use crate::config::Config;
use crate::health::BackendHealth;
use crate::metrics::Metrics;
use crate::model::RawRow;
use crate::sqlite::Queue;

pub async fn run_worker(
    worker_id: String,
    cfg: Arc<Config>,
    client: Client,
    health: Arc<BackendHealth>,
    queue: Queue,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) {
    let mut backoff_ms = cfg.replay.backoff_min_ms;

    loop {
        if shutdown.is_cancelled() {
            tracing::info!(worker = %worker_id, "replay: shutdown signaled");
            return;
        }

        let claimed = match queue
            .claim_batch(worker_id.clone(), cfg.replay.claim_batch_size)
            .await
        {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(worker = %worker_id, error = %e, "replay: claim failed");
                sleep_with_cancel(Duration::from_millis(backoff_ms), &shutdown).await;
                backoff_ms = next_backoff(backoff_ms, cfg.replay.backoff_max_ms);
                continue;
            }
        };

        if claimed.is_empty() {
            // Queue is idle — sleep at min backoff and try again.
            sleep_with_cancel(Duration::from_millis(cfg.replay.backoff_min_ms), &shutdown).await;
            backoff_ms = cfg.replay.backoff_min_ms;
            continue;
        }

        let ids: Vec<i64> = claimed.iter().map(|q| q.id).collect();
        let rows: Vec<RawRow> = claimed.into_iter().map(|q| q.row).collect();
        let n = rows.len() as u64;

        let timeout = Duration::from_millis(cfg.clickhouse.insert_timeout_ms);
        let result = tokio::time::timeout(
            timeout,
            crate::clickhouse::insert::insert_batch(&client, &rows),
        )
        .await;

        match result {
            Ok(Ok(())) => {
                metrics
                    .clickhouse_rows_inserted
                    .fetch_add(n, Ordering::Relaxed);
                health.record_success();
                if let Err(e) = queue.ack_batch(ids).await {
                    tracing::error!(
                        worker = %worker_id,
                        error = %e,
                        "replay: ack_batch failed after successful ClickHouse insert"
                    );
                }
                backoff_ms = cfg.replay.backoff_min_ms;
            }
            Ok(Err(e)) => {
                metrics
                    .replay_retry_attempts
                    .fetch_add(1, Ordering::Relaxed);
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
                    worker = %worker_id,
                    error = %e,
                    rows = n,
                    "replay: ClickHouse insert failed — marking failed"
                );
                health.record_failure();
                if let Err(me) = queue.mark_failed(ids, format!("{e}")).await {
                    tracing::error!(worker = %worker_id, error = %me, "replay: mark_failed failed");
                }
                sleep_with_cancel(Duration::from_millis(backoff_ms), &shutdown).await;
                backoff_ms = next_backoff(backoff_ms, cfg.replay.backoff_max_ms);
            }
            Err(_) => {
                metrics
                    .replay_retry_attempts
                    .fetch_add(1, Ordering::Relaxed);
                metrics
                    .clickhouse_insert_failures_transient
                    .fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    worker = %worker_id,
                    rows = n,
                    timeout_ms = cfg.clickhouse.insert_timeout_ms,
                    "replay: ClickHouse insert timed out — marking failed"
                );
                health.record_failure();
                if let Err(me) = queue.mark_failed(ids, "timeout".to_string()).await {
                    tracing::error!(worker = %worker_id, error = %me, "replay: mark_failed failed");
                }
                sleep_with_cancel(Duration::from_millis(backoff_ms), &shutdown).await;
                backoff_ms = next_backoff(backoff_ms, cfg.replay.backoff_max_ms);
            }
        }
    }
}

pub async fn run_requeue(
    cfg: Arc<Config>,
    queue: Queue,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) {
    let mut ticker = interval(Duration::from_millis(cfg.replay.requeue_interval_ms));
    ticker.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = ticker.tick() => {
                match queue.requeue_failed(cfg.replay.max_retries).await {
                    Ok(n) if n > 0 => {
                        tracing::info!(requeued = n, "replay: requeued failed rows");
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "replay: requeue_failed failed"),
                }
                match queue.count_by_state().await {
                    Ok(c) => {
                        metrics.queue_rows_queued.store(c.queued, Ordering::Relaxed);
                        metrics.queue_rows_sending.store(c.sending, Ordering::Relaxed);
                        metrics.queue_rows_failed.store(c.failed, Ordering::Relaxed);
                    }
                    Err(e) => tracing::warn!(error = %e, "replay: count_by_state failed"),
                }
                if let Err(e) = queue.vacuum().await {
                    tracing::debug!(error = %e, "replay: vacuum failed");
                }
            }
        }
    }
}

fn next_backoff(current: u64, max: u64) -> u64 {
    current.saturating_mul(2).min(max)
}

async fn sleep_with_cancel(dur: Duration, shutdown: &CancellationToken) {
    tokio::select! {
        _ = tokio::time::sleep(dur) => {}
        _ = shutdown.cancelled() => {}
    }
}
