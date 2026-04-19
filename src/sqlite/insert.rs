use rusqlite::{params, Connection};

use crate::model::RawRow;
use super::fmt_ts;

const INSERT_SQL: &str = "INSERT INTO telemetry_queue (
    enqueued_at, ts_ingest, ts_source,
    ground_station_id, vehicle_id, flight_id,
    source_ip, source_port,
    system_id, component_id, dialect,
    msg_id, msg_name,
    seq, mavlink_version, signed,
    payload_json, raw_frame,
    collector_version
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

pub fn insert_batch(conn: &mut Connection, rows: &[RawRow]) -> anyhow::Result<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let tx = conn.transaction()?;
    let enqueued_at = fmt_ts(time::OffsetDateTime::now_utc());
    {
        let mut stmt = tx.prepare_cached(INSERT_SQL)?;
        for row in rows {
            let ts_ingest = fmt_ts(row.ts_ingest);
            let ts_source = row.ts_source.map(fmt_ts);
            let source_ip = row.source_ip.map(|ip| ip.to_string());
            stmt.execute(params![
                enqueued_at,
                ts_ingest,
                ts_source,
                row.ground_station_id,
                row.vehicle_id,
                row.flight_id,
                source_ip,
                row.source_port,
                row.system_id,
                row.component_id,
                row.dialect,
                row.msg_id,
                row.msg_name,
                row.seq,
                row.mavlink_version,
                row.signed,
                row.payload_json,
                row.raw_frame,
                row.collector_version,
            ])?;
        }
    }
    tx.commit()?;
    Ok(())
}
