use rusqlite::Connection;
use rusqlite_migration::{Migrations, M};

const SQL_0001: &str = include_str!("../../migrations/sqlite/0001_telemetry_queue.sql");

pub fn migrate(conn: &mut Connection) -> anyhow::Result<()> {
    let migrations = Migrations::new(vec![M::up(SQL_0001)]);
    migrations
        .to_latest(conn)
        .map_err(|e| anyhow::anyhow!("sqlite migrations failed: {e}"))?;
    Ok(())
}
