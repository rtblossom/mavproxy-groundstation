use std::io::Cursor;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use mavlink::ardupilotmega::MavMessage;
use mavlink::peek_reader::PeekReader;
use mavlink::{read_versioned_msg, MavlinkVersion, Message};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::metrics::Metrics;
use crate::model::{RawRow, COLLECTOR_VERSION};
use crate::udp::Datagram;

pub async fn run(
    cfg: Arc<Config>,
    mut rx: mpsc::Receiver<Datagram>,
    tx: mpsc::Sender<RawRow>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                // drain remaining datagrams best-effort
                while let Ok(dg) = rx.try_recv() {
                    handle(&cfg, dg, &tx, &metrics).await;
                }
                tracing::info!("decoder: shutdown complete");
                return;
            }
            maybe = rx.recv() => {
                match maybe {
                    Some(dg) => handle(&cfg, dg, &tx, &metrics).await,
                    None => {
                        tracing::info!("decoder: input channel closed");
                        return;
                    }
                }
            }
        }
    }
}

async fn handle(cfg: &Config, dg: Datagram, tx: &mpsc::Sender<RawRow>, metrics: &Metrics) {
    let row = decode(cfg, &dg);
    match &row.msg_name.as_str() {
        &"decode_error" => {
            metrics
                .messages_decoded_error
                .fetch_add(1, Ordering::Relaxed);
        }
        _ => {
            metrics.messages_decoded_ok.fetch_add(1, Ordering::Relaxed);
        }
    }

    match tx.try_send(row) {
        Ok(()) => {
            let depth = (tx.max_capacity() - tx.capacity()) as u64;
            metrics.channel_depth_decoder.store(depth, Ordering::Relaxed);
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
            metrics.dropped_rows_decoder.fetch_add(1, Ordering::Relaxed);
            tracing::warn!("writer channel full — dropped decoded row");
        }
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::error!("writer channel closed — decoder cannot forward");
        }
    }
}

fn decode(cfg: &Config, dg: &Datagram) -> RawRow {
    let (version, signed) = detect_version(&dg.bytes);
    let (source_ip, source_port) = split_addr(dg.addr);

    let (system_id, component_id, seq, msg_id, msg_name, payload_json) = match version {
        Some(v) => try_parse(v, &dg.bytes),
        None => (0, 0, None, 0, "unknown_frame".to_string(), json_err("no mavlink start byte")),
    };

    RawRow {
        ts_ingest: dg.ts_ingest,
        ts_source: None,
        ground_station_id: cfg.identity.ground_station_id.clone(),
        vehicle_id: cfg.identity.vehicle_id.clone(),
        flight_id: cfg.identity.flight_id.clone(),
        source_ip,
        source_port,
        system_id,
        component_id,
        dialect: cfg.decode.dialect.clone(),
        msg_id,
        msg_name,
        seq,
        mavlink_version: match version {
            Some(MavlinkVersion::V1) => 1,
            Some(MavlinkVersion::V2) => 2,
            None => 0,
        },
        signed: if signed { 1 } else { 0 },
        payload_json,
        raw_frame: dg.bytes.clone(),
        collector_version: COLLECTOR_VERSION.to_string(),
    }
}

fn try_parse(
    version: MavlinkVersion,
    bytes: &[u8],
) -> (u8, u8, Option<u8>, u32, String, String) {
    let mut reader = PeekReader::new(Cursor::new(bytes));
    match read_versioned_msg::<MavMessage, _>(&mut reader, version) {
        Ok((header, msg)) => {
            let msg_id = msg.message_id();
            let msg_name = msg.message_name().to_string();
            let payload_json = serde_json::to_string(&msg)
                .unwrap_or_else(|e| json_err(&format!("serialize: {e}")));
            (
                header.system_id,
                header.component_id,
                Some(header.sequence),
                msg_id,
                msg_name,
                payload_json,
            )
        }
        Err(e) => {
            // Preserve header bytes where possible so the row is still useful.
            let (system_id, component_id, seq, msg_id) = peek_header(version, bytes);
            (
                system_id,
                component_id,
                seq,
                msg_id,
                "decode_error".to_string(),
                json_err(&format!("{e}")),
            )
        }
    }
}

fn peek_header(version: MavlinkVersion, bytes: &[u8]) -> (u8, u8, Option<u8>, u32) {
    // v1: FE len seq sysid compid msgid payload... crc(2)
    // v2: FD len incompat compat seq sysid compid msgid(3) payload... crc(2) [sig(13)]
    match version {
        MavlinkVersion::V1 if bytes.len() >= 6 => (
            bytes[3],                   // sysid
            bytes[4],                   // compid
            Some(bytes[2]),             // seq
            bytes[5] as u32,            // msgid
        ),
        MavlinkVersion::V2 if bytes.len() >= 7 => (
            bytes[5],                   // sysid
            bytes[6],                   // compid
            Some(bytes[4]),             // seq
            if bytes.len() >= 10 {
                (bytes[7] as u32)
                    | ((bytes[8] as u32) << 8)
                    | ((bytes[9] as u32) << 16)
            } else {
                0
            },
        ),
        _ => (0, 0, None, 0),
    }
}

fn detect_version(bytes: &[u8]) -> (Option<MavlinkVersion>, bool) {
    match bytes.first() {
        Some(0xFE) => (Some(MavlinkVersion::V1), false),
        Some(0xFD) => {
            let signed = bytes.get(2).map_or(false, |b| b & 0x01 != 0);
            (Some(MavlinkVersion::V2), signed)
        }
        _ => (None, false),
    }
}

fn split_addr(addr: std::net::SocketAddr) -> (Option<Ipv6Addr>, Option<u16>) {
    let ip = match addr.ip() {
        IpAddr::V4(v4) => v4.to_ipv6_mapped(),
        IpAddr::V6(v6) => v6,
    };
    (Some(ip), Some(addr.port()))
}

fn json_err(msg: &str) -> String {
    let v = serde_json::json!({ "error": msg });
    serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string())
}

/// Public decode entry point for tests. Parses raw frame bytes into a RawRow.
pub fn decode_packet(
    cfg: &Config,
    bytes: &[u8],
    addr: std::net::SocketAddr,
    ts_ingest: time::OffsetDateTime,
) -> RawRow {
    let dg = Datagram {
        bytes: bytes.to_vec(),
        addr,
        ts_ingest,
    };
    decode(cfg, &dg)
}
