use std::net::Ipv6Addr;

use clickhouse::Row;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

pub const COLLECTOR_VERSION: &str = env!("CARGO_PKG_VERSION");

/// One logical telemetry row. Field order and types mirror the `mavlink_raw`
/// ClickHouse table. The two `DEFAULT`-computed size columns are omitted so
/// ClickHouse fills them server-side.
#[derive(Debug, Clone, Row, Serialize, Deserialize)]
pub struct RawRow {
    #[serde(with = "clickhouse::serde::time::datetime64::millis")]
    pub ts_ingest: OffsetDateTime,

    #[serde(with = "clickhouse::serde::time::datetime64::millis::option")]
    pub ts_source: Option<OffsetDateTime>,

    pub ground_station_id: String,
    pub vehicle_id: String,
    pub flight_id: String,

    pub source_ip: Option<Ipv6Addr>,
    pub source_port: Option<u16>,

    pub system_id: u8,
    pub component_id: u8,
    pub dialect: String,

    pub msg_id: u32,
    pub msg_name: String,

    pub seq: Option<u8>,
    pub mavlink_version: u8,
    pub signed: u8,

    pub payload_json: String,
    pub raw_frame: Vec<u8>,

    pub collector_version: String,
}
