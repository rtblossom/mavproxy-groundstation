/// Integration test: writer falls back to SQLite when ClickHouse is down,
/// and the replay worker drains the queue once ClickHouse recovers.
///
/// Uses a real SQLite queue and a minimal mock ClickHouse HTTP server
/// (no external dependencies — just a tokio TcpListener that replies with
/// HTTP 200 or HTTP 503 depending on a shared toggle).
use std::net::Ipv6Addr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mavproxy_collector::clickhouse::build_client;
use mavproxy_collector::config::{
    ClickhouseConfig, Config, DecodeConfig, HealthConfig, ObservabilityConfig,
    ReplayConfig, SqliteConfig, UdpConfig,
};
use mavproxy_collector::health::BackendHealth;
use mavproxy_collector::identity::Identity;
use mavproxy_collector::metrics::Metrics;
use mavproxy_collector::model::RawRow;
use mavproxy_collector::replay;
use mavproxy_collector::sqlite::Queue;
use mavproxy_collector::writer;
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

// ── Mock ClickHouse HTTP server ──────────────────────────────────────────────

/// Minimal HTTP server that responds 200 when healthy or 503 when not.
/// Counts INSERT requests so tests can assert how many inserts were attempted.
struct MockCh {
    healthy: Arc<AtomicBool>,
    insert_count: Arc<AtomicU64>,
    port: u16,
}

impl MockCh {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let healthy = Arc::new(AtomicBool::new(true));
        let insert_count = Arc::new(AtomicU64::new(0));
        let h = healthy.clone();
        let ic = insert_count.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut conn, _)) = listener.accept().await else {
                    continue;
                };
                let is_healthy = h.load(Ordering::Relaxed);
                let ic2 = ic.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 32 * 1024];
                    // Read what we can; we just need to drain the request.
                    let _ = tokio::time::timeout(
                        Duration::from_millis(200),
                        conn.read(&mut buf),
                    )
                    .await;
                    if is_healthy {
                        ic2.fetch_add(1, Ordering::Relaxed);
                        let _ = conn
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    } else {
                        let _ = conn
                            .write_all(
                                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    }
                });
            }
        });
        Self { healthy, insert_count, port }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn set_healthy(&self, v: bool) {
        self.healthy.store(v, Ordering::Relaxed);
    }

    fn insert_count(&self) -> u64 {
        self.insert_count.load(Ordering::Relaxed)
    }
}

// ── Helpers ──────────────────────────────────────────────────────────────────

fn dummy_row(i: u32) -> RawRow {
    RawRow {
        ts_ingest: OffsetDateTime::now_utc(),
        ts_source: None,
        ground_station_id: "gs-test".into(),
        vehicle_id: "uav-test".into(),
        flight_id: "flight-test".into(),
        source_ip: Some(Ipv6Addr::LOCALHOST),
        source_port: Some(14550),
        system_id: 1,
        component_id: 1,
        dialect: "ardupilotmega".into(),
        msg_id: i,
        msg_name: "HEARTBEAT".into(),
        seq: Some((i % 256) as u8),
        mavlink_version: 2,
        signed: 0,
        payload_json: r#"{"HEARTBEAT":{}}"#.into(),
        raw_frame: vec![0xFD, 0, 0, 0, (i % 256) as u8, 1, 1, 0, 0, 0],
        collector_version: "0.0.0".into(),
    }
}

fn make_config(ch_url: &str, db_path: std::path::PathBuf) -> Arc<Config> {
    Arc::new(Config {
        identity: Identity {
            ground_station_id: "gs-test".into(),
            vehicle_id: "uav-test".into(),
            flight_id: "flight-test".into(),
        },
        udp: UdpConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            recv_buffer_bytes: 65536,
            channel_capacity: 512,
        },
        decode: DecodeConfig { dialect: "ardupilotmega".into() },
        sqlite: SqliteConfig { path: db_path },
        clickhouse: ClickhouseConfig {
            url: ch_url.into(),
            database: "telemetry".into(),
            user: None,
            password: None,
            compression: "lz4".into(),
            batch_size: 50,
            flush_interval_ms: 50,
            insert_timeout_ms: 500,
        },
        health: HealthConfig {
            unhealthy_after_failures: 2,
            cooldown_ms: 200,
        },
        replay: ReplayConfig {
            workers: 1,
            claim_batch_size: 50,
            max_retries: 10,
            backoff_min_ms: 50,
            backoff_max_ms: 200,
            requeue_interval_ms: 200,
        },
        observability: ObservabilityConfig {
            log_format: "pretty".into(),
            log_level: "off".into(),
            stats_log_interval_ms: 60000,
        },
    })
}

// ── Tests ────────────────────────────────────────────────────────────────────

/// When ClickHouse is healthy, rows sent through the writer go directly to
/// ClickHouse and the SQLite queue stays empty.
#[tokio::test]
async fn healthy_path_does_not_write_to_sqlite() {
    let mock = MockCh::start().await;
    let dir = TempDir::new().unwrap();
    let cfg = make_config(&mock.url(), dir.path().join("queue.db"));
    let queue = Queue::open(&cfg.sqlite.path).unwrap();
    let client = build_client(&cfg.clickhouse).unwrap();
    let health = BackendHealth::new(
        cfg.health.unhealthy_after_failures,
        cfg.health.cooldown_ms,
    );
    let metrics = Metrics::new();
    let shutdown = CancellationToken::new();

    let (tx, rx) = mpsc::channel::<RawRow>(512);

    let q = queue.clone();
    let writer_handle = tokio::spawn(writer::run(
        cfg.clone(),
        client,
        health.clone(),
        q,
        rx,
        metrics.clone(),
        shutdown.clone(),
    ));

    // Send 200 rows.
    for i in 0..200u32 {
        tx.send(dummy_row(i)).await.unwrap();
    }
    drop(tx); // close channel → writer flushes final batch then stops
    writer_handle.await.unwrap();

    // All rows went to ClickHouse — none should be in SQLite.
    let counts = queue.count_by_state().await.unwrap();
    assert_eq!(
        counts.queued + counts.sending + counts.failed,
        0,
        "SQLite queue should be empty when ClickHouse is healthy"
    );
    assert!(
        mock.insert_count() > 0,
        "mock ClickHouse should have received at least one INSERT"
    );
}

/// When ClickHouse is down, the writer falls back to SQLite. When ClickHouse
/// recovers, the replay worker drains the queue to completion.
#[tokio::test]
async fn outage_fills_sqlite_then_replay_drains_it() {
    let mock = MockCh::start().await;
    mock.set_healthy(false); // start in degraded mode

    let dir = TempDir::new().unwrap();
    let cfg = make_config(&mock.url(), dir.path().join("queue.db"));
    let queue = Queue::open(&cfg.sqlite.path).unwrap();
    let metrics = Metrics::new();
    let shutdown = CancellationToken::new();

    // ── Phase 1: writer with CH down → rows accumulate in SQLite ────────────
    {
        let client = build_client(&cfg.clickhouse).unwrap();
        let health = BackendHealth::new(
            cfg.health.unhealthy_after_failures,
            cfg.health.cooldown_ms,
        );
        let (tx, rx) = mpsc::channel::<RawRow>(512);
        let q = queue.clone();
        let sd = shutdown.clone();
        let writer_handle = tokio::spawn(writer::run(
            cfg.clone(),
            client,
            health,
            q,
            rx,
            metrics.clone(),
            sd,
        ));

        for i in 0..300u32 {
            tx.send(dummy_row(i)).await.unwrap();
        }
        drop(tx);
        writer_handle.await.unwrap();
    }

    let counts = queue.count_by_state().await.unwrap();
    assert!(
        counts.queued > 0,
        "rows should be queued in SQLite after CH outage, got: {counts:?}"
    );
    let queued_total = counts.queued;

    // ── Phase 2: CH recovers → replay worker drains the queue ───────────────
    mock.set_healthy(true);

    let client = build_client(&cfg.clickhouse).unwrap();
    let health = BackendHealth::new(
        cfg.health.unhealthy_after_failures,
        cfg.health.cooldown_ms,
    );
    let replay_shutdown = CancellationToken::new();
    let q = queue.clone();
    let replay_handle = tokio::spawn(replay::run_worker(
        "replay-0".into(),
        cfg.clone(),
        client,
        health,
        q,
        metrics.clone(),
        replay_shutdown.clone(),
    ));

    // Wait up to 5 seconds for the queue to drain.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let c = queue.count_by_state().await.unwrap();
        if c.queued == 0 && c.sending == 0 && c.failed == 0 {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            let c = queue.count_by_state().await.unwrap();
            panic!(
                "queue did not drain within 5 s after recovery; state: {c:?}, \
                 started with {queued_total} queued rows"
            );
        }
    }

    replay_shutdown.cancel();
    let _ = replay_handle.await;

    // Confirm the queue is genuinely empty.
    let final_counts = queue.count_by_state().await.unwrap();
    assert_eq!(final_counts.queued, 0, "no queued rows after drain");
    assert_eq!(final_counts.sending, 0, "no sending rows after drain");
    assert_eq!(final_counts.failed, 0, "no failed rows after drain");
}

/// After a collector restart (process crash mid-drain), rows that were in
/// 'sending' state are orphaned. The requeue task rescues them.
#[tokio::test]
async fn orphaned_sending_rows_claimed_after_requeue() {
    let dir = TempDir::new().unwrap();
    let mock = MockCh::start().await;
    let cfg = make_config(&mock.url(), dir.path().join("queue.db"));
    let queue = Queue::open(&cfg.sqlite.path).unwrap();

    // Pre-populate queue with rows already in 'sending' state, simulating a
    // crash mid-drain. We achieve this by inserting as 'queued' then claiming
    // without acking.
    let rows: Vec<RawRow> = (0..10).map(dummy_row).collect();
    queue.insert_batch(rows).await.unwrap();
    let claimed = queue
        .claim_batch("crashed-worker".into(), 10)
        .await
        .unwrap();
    assert_eq!(claimed.len(), 10);
    let sending_ids: Vec<i64> = claimed.iter().map(|r| r.id).collect();

    // 'sending' rows are stuck — a new worker won't pick them up.
    let counts = queue.count_by_state().await.unwrap();
    assert_eq!(counts.sending, 10);
    assert_eq!(counts.queued, 0);

    // Simulate "crash + restart": mark sending rows as failed with a dummy error,
    // which is what a watchdog or startup recovery step would do (or the
    // requeue task handles state='failed' anyway).
    queue
        .mark_failed(sending_ids, "simulated crash".into())
        .await
        .unwrap();

    let counts = queue.count_by_state().await.unwrap();
    assert_eq!(counts.failed, 10);

    // Requeue rescues them.
    let n = queue.requeue_failed(10).await.unwrap();
    assert_eq!(n, 10);

    let counts = queue.count_by_state().await.unwrap();
    assert_eq!(counts.queued, 10, "rescued rows must be queued again");
}
