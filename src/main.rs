use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use mavproxy_collector::clickhouse;
use mavproxy_collector::config::Config;
use mavproxy_collector::decode;
use mavproxy_collector::health::BackendHealth;
use mavproxy_collector::metrics::{self, Metrics};
use mavproxy_collector::model::{self, COLLECTOR_VERSION};
use mavproxy_collector::replay;
use mavproxy_collector::shutdown;
use mavproxy_collector::sqlite;
use mavproxy_collector::udp;
use mavproxy_collector::writer;

#[derive(Parser, Debug)]
#[command(version, about = "MAVProxy → ClickHouse telemetry collector", long_about = None)]
struct Args {
    /// Path to the TOML config file.
    #[arg(short, long, default_value = "config/collector.example.toml")]
    config: PathBuf,

    /// Validate config and exit.
    #[arg(long)]
    check_config: bool,

    /// Print the collector version and exit.
    #[arg(long)]
    print_schema_version: bool,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    if args.print_schema_version {
        println!("collector_version={COLLECTOR_VERSION}");
        println!("clickhouse_migration=0001_mavlink_raw");
        println!("sqlite_migration=0001_telemetry_queue");
        return Ok(());
    }

    let cfg = Config::load(&args.config)?;
    init_logger(&cfg.observability.log_level, &cfg.observability.log_format);

    tracing::info!(
        version = COLLECTOR_VERSION,
        ground_station_id = %cfg.identity.ground_station_id,
        vehicle_id = %cfg.identity.vehicle_id,
        flight_id = %cfg.identity.flight_id,
        clickhouse_url = %cfg.clickhouse.redacted_url(),
        "mavproxy-collector starting"
    );

    if args.check_config {
        tracing::info!("--check-config: configuration is valid");
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(run(Arc::new(cfg)))
}

async fn run(cfg: Arc<Config>) -> anyhow::Result<()> {
    let shutdown = CancellationToken::new();
    shutdown::signal_listener(shutdown.clone());

    // SQLite queue + migrations.
    let queue = sqlite::Queue::open(&cfg.sqlite.path)?;
    tracing::info!(path = %cfg.sqlite.path.display(), "SQLite queue ready");

    // ClickHouse client + migrations. Migrations are best-effort on startup;
    // if the backend is unreachable we log and continue — the replay worker
    // will retry and the fallback path keeps us durable.
    let client = clickhouse::build_client(&cfg.clickhouse)?;
    match clickhouse::migrate::apply(&client).await {
        Ok(()) => tracing::info!("ClickHouse migrations applied"),
        Err(e) => tracing::warn!(error = %e, "ClickHouse migration failed at startup — continuing in degraded mode"),
    }

    let health = BackendHealth::new(
        cfg.health.unhealthy_after_failures,
        cfg.health.cooldown_ms,
    );
    let metrics = Metrics::new();

    // Bind UDP socket.
    let socket = UdpSocket::bind(cfg.udp.bind).await?;
    if let Err(e) = set_recv_buffer(&socket, cfg.udp.recv_buffer_bytes) {
        tracing::warn!(error = %e, "could not set UDP recv buffer size");
    }
    tracing::info!(bind = %cfg.udp.bind, "UDP listener bound");

    // Wire up channels.
    let (udp_tx, udp_rx_ch) = mpsc::channel::<udp::Datagram>(cfg.udp.channel_capacity);
    let (row_tx, row_rx) = mpsc::channel::<model::RawRow>(cfg.udp.channel_capacity);

    let mut handles = Vec::new();

    handles.push(tokio::spawn(udp::run(
        socket,
        udp_tx,
        metrics.clone(),
        shutdown.clone(),
    )));

    handles.push(tokio::spawn(decode::run(
        cfg.clone(),
        udp_rx_ch,
        row_tx,
        metrics.clone(),
        shutdown.clone(),
    )));

    handles.push(tokio::spawn(writer::run(
        cfg.clone(),
        client.clone(),
        health.clone(),
        queue.clone(),
        row_rx,
        metrics.clone(),
        shutdown.clone(),
    )));

    for i in 0..cfg.replay.workers {
        let worker_id = format!("replay-{i}");
        handles.push(tokio::spawn(replay::run_worker(
            worker_id,
            cfg.clone(),
            client.clone(),
            health.clone(),
            queue.clone(),
            metrics.clone(),
            shutdown.clone(),
        )));
    }

    handles.push(tokio::spawn(replay::run_requeue(
        cfg.clone(),
        queue.clone(),
        metrics.clone(),
        shutdown.clone(),
    )));

    handles.push(tokio::spawn(metrics::stats_logger(
        metrics.clone(),
        cfg.observability.stats_log_interval_ms,
        shutdown.clone(),
    )));

    tracing::info!(
        workers = cfg.replay.workers,
        batch_size = cfg.clickhouse.batch_size,
        flush_interval_ms = cfg.clickhouse.flush_interval_ms,
        "all tasks spawned"
    );

    shutdown.cancelled().await;
    tracing::info!("shutdown: waiting for tasks");

    for h in handles {
        let _ = h.await;
    }
    tracing::info!("shutdown complete");
    Ok(())
}

fn init_logger(level: &str, format: &str) {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));
    match format {
        "pretty" => {
            let _ = fmt().with_env_filter(filter).try_init();
        }
        _ => {
            // json is default
            let _ = fmt().with_env_filter(filter).json().try_init();
        }
    }
}

fn set_recv_buffer(socket: &UdpSocket, size: usize) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let fd = socket.as_raw_fd();
    let size: libc_like::c_int = size.min(i32::MAX as usize) as libc_like::c_int;
    unsafe {
        let ret = libc_like::setsockopt(
            fd,
            libc_like::SOL_SOCKET,
            libc_like::SO_RCVBUF,
            &size as *const _ as *const libc_like::c_void,
            std::mem::size_of_val(&size) as libc_like::socklen_t,
        );
        if ret != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

// Minimal libc shim so we don't add a new dependency just for one setsockopt.
#[allow(non_camel_case_types, non_upper_case_globals)]
mod libc_like {
    pub type c_int = i32;
    pub type c_void = core::ffi::c_void;
    pub type socklen_t = u32;
    pub const SOL_SOCKET: c_int = 1;
    pub const SO_RCVBUF: c_int = 8;
    extern "C" {
        pub fn setsockopt(
            sockfd: c_int,
            level: c_int,
            optname: c_int,
            optval: *const c_void,
            optlen: socklen_t,
        ) -> c_int;
    }
}
