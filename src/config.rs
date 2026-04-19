use std::net::SocketAddr;
use std::path::PathBuf;

use figment::providers::{Env, Format, Toml};
use figment::Figment;
use serde::Deserialize;
use url::Url;

use crate::identity::Identity;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub identity: Identity,
    pub udp: UdpConfig,
    pub decode: DecodeConfig,
    pub sqlite: SqliteConfig,
    pub clickhouse: ClickhouseConfig,
    pub health: HealthConfig,
    pub replay: ReplayConfig,
    pub observability: ObservabilityConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UdpConfig {
    pub bind: SocketAddr,
    pub recv_buffer_bytes: usize,
    pub channel_capacity: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DecodeConfig {
    pub dialect: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SqliteConfig {
    pub path: PathBuf,
}

#[derive(Clone, Deserialize)]
pub struct ClickhouseConfig {
    pub url: String,
    pub database: String,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    pub compression: String,
    pub batch_size: usize,
    pub flush_interval_ms: u64,
    pub insert_timeout_ms: u64,
}

impl std::fmt::Debug for ClickhouseConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickhouseConfig")
            .field("url", &self.redacted_url())
            .field("database", &self.database)
            .field("user", &self.user.as_deref().map(|_| "<set>"))
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("compression", &self.compression)
            .field("batch_size", &self.batch_size)
            .field("flush_interval_ms", &self.flush_interval_ms)
            .field("insert_timeout_ms", &self.insert_timeout_ms)
            .finish()
    }
}

impl ClickhouseConfig {
    pub fn redacted_url(&self) -> String {
        match Url::parse(&self.url) {
            Ok(mut u) => {
                if u.password().is_some() {
                    let _ = u.set_password(Some("***"));
                }
                u.to_string()
            }
            Err(_) => "<invalid-url>".to_string(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct HealthConfig {
    pub unhealthy_after_failures: u32,
    pub cooldown_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ReplayConfig {
    pub workers: usize,
    pub claim_batch_size: usize,
    pub max_retries: u32,
    pub backoff_min_ms: u64,
    pub backoff_max_ms: u64,
    pub requeue_interval_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObservabilityConfig {
    pub log_format: String,
    pub log_level: String,
    pub stats_log_interval_ms: u64,
}

impl Config {
    pub fn load(path: &std::path::Path) -> Result<Self, anyhow::Error> {
        let mut cfg: Config = Figment::new()
            .merge(Toml::file(path))
            .merge(Env::prefixed("APP__").split("__"))
            .extract()?;

        if let Ok(u) = std::env::var("CH_USER") {
            cfg.clickhouse.user = Some(u);
        }
        if let Ok(p) = std::env::var("CH_PASSWORD") {
            cfg.clickhouse.password = Some(p);
        }

        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), anyhow::Error> {
        self.identity
            .validate()
            .map_err(anyhow::Error::msg)?;

        let url = Url::parse(&self.clickhouse.url)
            .map_err(|e| anyhow::anyhow!("clickhouse.url is not a valid URL: {e}"))?;
        let host = url.host_str().unwrap_or("");
        let is_loopback = matches!(host, "localhost" | "127.0.0.1" | "::1");
        if url.scheme() == "http" && !is_loopback {
            anyhow::bail!(
                "clickhouse.url uses plaintext http:// for non-loopback host '{host}' — refuse to send credentials in the clear. Use https:// or bind to loopback."
            );
        }
        if url.scheme() != "http" && url.scheme() != "https" {
            anyhow::bail!(
                "clickhouse.url scheme must be http or https, got '{}'",
                url.scheme()
            );
        }

        if self.clickhouse.batch_size == 0 {
            anyhow::bail!("clickhouse.batch_size must be > 0");
        }
        if self.clickhouse.flush_interval_ms == 0 {
            anyhow::bail!("clickhouse.flush_interval_ms must be > 0");
        }
        if self.replay.workers == 0 {
            anyhow::bail!("replay.workers must be >= 1");
        }
        if self.replay.claim_batch_size == 0 {
            anyhow::bail!("replay.claim_batch_size must be > 0");
        }
        if !self.udp.bind.ip().is_loopback() {
            tracing::warn!(
                bind = %self.udp.bind,
                "UDP listener bound to non-loopback address — ensure this is intentional"
            );
        }
        match self.observability.log_format.as_str() {
            "json" | "pretty" => {}
            other => anyhow::bail!("observability.log_format must be 'json' or 'pretty', got '{other}'"),
        }
        match self.decode.dialect.as_str() {
            "ardupilotmega" => {}
            other => anyhow::bail!("decode.dialect '{other}' not supported in this build (only 'ardupilotmega')"),
        }
        Ok(())
    }
}
