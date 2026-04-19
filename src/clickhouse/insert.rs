use clickhouse::Client;

use crate::model::RawRow;

pub const TABLE: &str = "mavlink_raw";

/// Insert a batch of rows. Returns the ClickHouse crate error on failure so
/// the caller can classify it.
pub async fn insert_batch(client: &Client, rows: &[RawRow]) -> Result<(), clickhouse::error::Error> {
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = client.insert(TABLE)?;
    for row in rows {
        insert.write(row).await?;
    }
    insert.end().await?;
    Ok(())
}
