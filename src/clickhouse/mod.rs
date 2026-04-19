use clickhouse::Client;

use crate::config::ClickhouseConfig;

pub mod insert;
pub mod migrate;

pub fn build_client(cfg: &ClickhouseConfig) -> anyhow::Result<Client> {
    let mut client = Client::default()
        .with_url(&cfg.url)
        .with_database(&cfg.database);

    if let Some(u) = &cfg.user {
        client = client.with_user(u);
    }
    if let Some(p) = &cfg.password {
        client = client.with_password(p);
    }

    match cfg.compression.as_str() {
        "lz4" => client = client.with_compression(clickhouse::Compression::Lz4),
        "none" => client = client.with_compression(clickhouse::Compression::None),
        other => anyhow::bail!(
            "clickhouse.compression must be 'lz4' or 'none', got '{other}'"
        ),
    }

    client = client
        .with_option("insert_deduplicate", "1")
        .with_option("max_execution_time", (cfg.insert_timeout_ms / 1000).max(1).to_string());

    Ok(client)
}

/// Classify an insert error. Transient errors drive backoff; permanent errors
/// should be surfaced loudly and not retried forever.
pub fn classify_error(e: &clickhouse::error::Error) -> ErrorKind {
    use clickhouse::error::Error as E;
    match e {
        E::Network(_) | E::TimedOut => ErrorKind::Transient,
        E::BadResponse(msg) => {
            let lower = msg.to_ascii_lowercase();
            if lower.contains("auth")
                || lower.contains("unknown table")
                || lower.contains("cannot parse")
                || lower.contains("type mismatch")
                || lower.contains("unknown column")
            {
                ErrorKind::Permanent
            } else {
                ErrorKind::Transient
            }
        }
        _ => ErrorKind::Transient,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    Transient,
    Permanent,
}
