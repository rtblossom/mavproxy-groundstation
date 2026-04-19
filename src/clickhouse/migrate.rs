use clickhouse::Client;

const CH_0001: &str = include_str!("../../migrations/clickhouse/0001_mavlink_raw.sql");

pub async fn apply(client: &Client) -> anyhow::Result<()> {
    let statements: &[(&str, &str)] = &[("0001_mavlink_raw", CH_0001)];
    for (name, sql) in statements {
        tracing::info!(migration = name, "applying ClickHouse migration");
        client
            .query(sql)
            .execute()
            .await
            .map_err(|e| anyhow::anyhow!("migration {name} failed: {e}"))?;
    }
    Ok(())
}
