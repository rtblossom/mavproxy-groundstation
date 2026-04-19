use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::interval;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub struct Metrics {
    pub packets_received: AtomicU64,
    pub messages_decoded_ok: AtomicU64,
    pub messages_decoded_error: AtomicU64,
    pub queue_rows_enqueued: AtomicU64,
    pub queue_rows_queued: AtomicU64,
    pub queue_rows_sending: AtomicU64,
    pub queue_rows_failed: AtomicU64,
    pub clickhouse_rows_inserted: AtomicU64,
    pub clickhouse_insert_failures_transient: AtomicU64,
    pub clickhouse_insert_failures_permanent: AtomicU64,
    pub replay_retry_attempts: AtomicU64,
    pub channel_depth_udp: AtomicU64,
    pub channel_depth_decoder: AtomicU64,
    pub channel_depth_sqlite: AtomicU64,
    pub dropped_rows_udp: AtomicU64,
    pub dropped_rows_decoder: AtomicU64,
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Metrics::default())
    }
}

pub async fn stats_logger(metrics: Arc<Metrics>, interval_ms: u64, shutdown: CancellationToken) {
    let mut ticker = interval(Duration::from_millis(interval_ms));
    ticker.tick().await; // immediate
    loop {
        tokio::select! {
            _ = ticker.tick() => emit(&metrics),
            _ = shutdown.cancelled() => {
                emit(&metrics);
                return;
            }
        }
    }
}

fn emit(m: &Metrics) {
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    tracing::info!(
        target: "stats",
        name = "stats",
        packets_received = load(&m.packets_received),
        messages_decoded_ok = load(&m.messages_decoded_ok),
        messages_decoded_error = load(&m.messages_decoded_error),
        queue_rows_enqueued = load(&m.queue_rows_enqueued),
        queue_rows_queued = load(&m.queue_rows_queued),
        queue_rows_sending = load(&m.queue_rows_sending),
        queue_rows_failed = load(&m.queue_rows_failed),
        clickhouse_rows_inserted = load(&m.clickhouse_rows_inserted),
        clickhouse_insert_failures_transient = load(&m.clickhouse_insert_failures_transient),
        clickhouse_insert_failures_permanent = load(&m.clickhouse_insert_failures_permanent),
        replay_retry_attempts = load(&m.replay_retry_attempts),
        channel_depth_udp = load(&m.channel_depth_udp),
        channel_depth_decoder = load(&m.channel_depth_decoder),
        channel_depth_sqlite = load(&m.channel_depth_sqlite),
        dropped_rows_udp = load(&m.dropped_rows_udp),
        dropped_rows_decoder = load(&m.dropped_rows_decoder),
        "stats snapshot"
    );
}
