use std::net::Ipv6Addr;
use std::str::FromStr;

use rusqlite::{params, Connection, Row};

use crate::model::RawRow;

use super::{parse_ts, QueuedRow, StateCounts};

const CLAIM_SQL: &str = "UPDATE telemetry_queue
SET state = 'sending', claimed_by = ?, claimed_at = CURRENT_TIMESTAMP
WHERE id IN (
    SELECT id FROM telemetry_queue
    WHERE state = 'queued'
    ORDER BY enqueued_at
    LIMIT ?
)
RETURNING
    id, ts_ingest, ts_source,
    ground_station_id, vehicle_id, flight_id,
    source_ip, source_port,
    system_id, component_id, dialect,
    msg_id, msg_name,
    seq, mavlink_version, signed,
    payload_json, raw_frame,
    collector_version";

pub fn claim_batch(
    conn: &mut Connection,
    worker_id: &str,
    limit: usize,
) -> anyhow::Result<Vec<QueuedRow>> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let out = {
        let mut stmt = tx.prepare_cached(CLAIM_SQL)?;
        let rows_iter = stmt.query_map(params![worker_id, limit as i64], row_to_queued)?;
        let mut out = Vec::new();
        for r in rows_iter {
            out.push(r?);
        }
        out
    };
    tx.commit()?;
    Ok(out)
}

pub fn ack_batch(conn: &mut Connection, ids: &[i64]) -> anyhow::Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let tx = conn.transaction()?;
    let placeholders = placeholders(ids.len());
    let sql = format!("DELETE FROM telemetry_queue WHERE id IN ({placeholders})");
    let params: Vec<&dyn rusqlite::ToSql> = ids.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    tx.execute(&sql, params.as_slice())?;
    tx.commit()?;
    Ok(())
}

pub fn mark_failed(conn: &mut Connection, ids: &[i64], error: &str) -> anyhow::Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    let tx = conn.transaction()?;
    let placeholders = placeholders(ids.len());
    let sql = format!(
        "UPDATE telemetry_queue
         SET state = 'failed',
             retry_count = retry_count + 1,
             last_error = ?
         WHERE id IN ({placeholders})"
    );
    let truncated = truncate_error(error);
    let mut params: Vec<&dyn rusqlite::ToSql> = Vec::with_capacity(ids.len() + 1);
    params.push(&truncated as &dyn rusqlite::ToSql);
    for id in ids {
        params.push(id as &dyn rusqlite::ToSql);
    }
    tx.execute(&sql, params.as_slice())?;
    tx.commit()?;
    Ok(())
}

pub fn requeue_failed(conn: &mut Connection, max_retries: u32) -> anyhow::Result<usize> {
    let tx = conn.transaction()?;
    let affected = tx.execute(
        "UPDATE telemetry_queue
         SET state = 'queued',
             claimed_by = NULL,
             claimed_at = NULL
         WHERE state = 'failed' AND retry_count < ?",
        params![max_retries],
    )?;
    tx.commit()?;
    Ok(affected)
}

pub fn count_by_state(conn: &Connection) -> anyhow::Result<StateCounts> {
    let mut stmt = conn
        .prepare_cached("SELECT state, COUNT(*) FROM telemetry_queue GROUP BY state")?;
    let mut out = StateCounts::default();
    let mut rows = stmt.query([])?;
    while let Some(r) = rows.next()? {
        let state: String = r.get(0)?;
        let n: i64 = r.get(1)?;
        let n = n.max(0) as u64;
        match state.as_str() {
            "queued" => out.queued = n,
            "sending" => out.sending = n,
            "failed" => out.failed = n,
            _ => {}
        }
    }
    Ok(out)
}

fn placeholders(n: usize) -> String {
    std::iter::repeat("?")
        .take(n)
        .collect::<Vec<_>>()
        .join(",")
}

fn truncate_error(e: &str) -> String {
    const MAX: usize = 512;
    if e.len() <= MAX {
        e.to_string()
    } else {
        let mut s = String::with_capacity(MAX + 1);
        for (i, c) in e.chars().enumerate() {
            if i >= MAX {
                break;
            }
            s.push(c);
        }
        s
    }
}

fn row_to_queued(r: &Row) -> rusqlite::Result<QueuedRow> {
    let id: i64 = r.get(0)?;
    let ts_ingest: String = r.get(1)?;
    let ts_source: Option<String> = r.get(2)?;
    let ground_station_id: String = r.get(3)?;
    let vehicle_id: String = r.get(4)?;
    let flight_id: String = r.get(5)?;
    let source_ip: Option<String> = r.get(6)?;
    let source_port: Option<u16> = r.get(7)?;
    let system_id: u8 = r.get(8)?;
    let component_id: u8 = r.get(9)?;
    let dialect: String = r.get(10)?;
    let msg_id: u32 = r.get(11)?;
    let msg_name: String = r.get(12)?;
    let seq: Option<u8> = r.get(13)?;
    let mavlink_version: u8 = r.get(14)?;
    let signed: u8 = r.get(15)?;
    let payload_json: String = r.get(16)?;
    let raw_frame: Vec<u8> = r.get(17)?;
    let collector_version: String = r.get(18)?;

    let ts_ingest = parse_ts(&ts_ingest).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            1,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "ts_ingest parse",
            )),
        )
    })?;
    let ts_source = ts_source.as_deref().and_then(parse_ts);
    let source_ip = source_ip.as_deref().and_then(|s| Ipv6Addr::from_str(s).ok());

    Ok(QueuedRow {
        id,
        row: RawRow {
            ts_ingest,
            ts_source,
            ground_station_id,
            vehicle_id,
            flight_id,
            source_ip,
            source_port,
            system_id,
            component_id,
            dialect,
            msg_id,
            msg_name,
            seq,
            mavlink_version,
            signed,
            payload_json,
            raw_frame,
            collector_version,
        },
    })
}
