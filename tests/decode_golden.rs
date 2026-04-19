use std::net::SocketAddr;

use mavlink::ardupilotmega::{
    MavAutopilot, MavModeFlag, MavState, MavType, MavMessage, HEARTBEAT_DATA,
    MavCmd, COMMAND_LONG_DATA,
};
use mavlink::{write_versioned_msg, MavHeader, MavlinkVersion, Message};
use mavproxy_collector::config::{
    ClickhouseConfig, Config, DecodeConfig, HealthConfig, ObservabilityConfig,
    ReplayConfig, SqliteConfig, UdpConfig,
};
use mavproxy_collector::decode::decode_packet;
use mavproxy_collector::identity::Identity;

fn test_config() -> Config {
    Config {
        identity: Identity {
            ground_station_id: "gs-test".into(),
            vehicle_id: "uav-test".into(),
            flight_id: "flight-test".into(),
        },
        udp: UdpConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            recv_buffer_bytes: 65536,
            channel_capacity: 64,
        },
        decode: DecodeConfig {
            dialect: "ardupilotmega".into(),
        },
        sqlite: SqliteConfig {
            path: "/tmp/test.db".into(),
        },
        clickhouse: ClickhouseConfig {
            url: "http://127.0.0.1:8123".into(),
            database: "telemetry".into(),
            user: None,
            password: None,
            compression: "lz4".into(),
            batch_size: 100,
            flush_interval_ms: 250,
            insert_timeout_ms: 1000,
        },
        health: HealthConfig {
            unhealthy_after_failures: 3,
            cooldown_ms: 5000,
        },
        replay: ReplayConfig {
            workers: 1,
            claim_batch_size: 10,
            max_retries: 3,
            backoff_min_ms: 50,
            backoff_max_ms: 500,
            requeue_interval_ms: 1000,
        },
        observability: ObservabilityConfig {
            log_format: "pretty".into(),
            log_level: "off".into(),
            stats_log_interval_ms: 60000,
        },
    }
}

fn make_frame(version: MavlinkVersion, header: MavHeader, msg: &MavMessage) -> Vec<u8> {
    let mut buf = Vec::new();
    write_versioned_msg(&mut buf, version, header, msg).expect("serialise");
    buf
}

fn src() -> SocketAddr {
    "127.0.0.1:14550".parse().unwrap()
}

#[test]
fn heartbeat_v2_decoded() {
    let cfg = test_config();
    let header = MavHeader { system_id: 3, component_id: 1, sequence: 42 };
    let msg = MavMessage::HEARTBEAT(HEARTBEAT_DATA {
        custom_mode: 0,
        mavlink_version: 3,
        mavtype: MavType::MAV_TYPE_FIXED_WING,
        autopilot: MavAutopilot::MAV_AUTOPILOT_ARDUPILOTMEGA,
        base_mode: MavModeFlag::empty(),
        system_status: MavState::MAV_STATE_ACTIVE,
    });
    let frame = make_frame(MavlinkVersion::V2, header, &msg);

    let row = decode_packet(&cfg, &frame, src(), time::OffsetDateTime::now_utc());

    assert_eq!(row.system_id, 3);
    assert_eq!(row.component_id, 1);
    assert_eq!(row.seq, Some(42));
    assert_eq!(row.mavlink_version, 2);
    assert_eq!(row.signed, 0);
    assert_eq!(row.msg_id, MavMessage::HEARTBEAT(Default::default()).message_id());
    assert_eq!(row.msg_name, "HEARTBEAT");
    assert_eq!(row.ground_station_id, "gs-test");
    assert_eq!(row.vehicle_id, "uav-test");
    assert_eq!(row.dialect, "ardupilotmega");
    assert_eq!(row.collector_version, env!("CARGO_PKG_VERSION"));
    // raw frame preserved exactly
    assert_eq!(row.raw_frame, frame);
    // source IP is v4-mapped loopback
    let ip = row.source_ip.expect("source_ip set");
    assert!(ip.to_ipv4_mapped().is_some(), "expected v4-mapped IPv6");
    assert_eq!(row.source_port, Some(14550));
    // payload is valid JSON containing the message type discriminator
    let v: serde_json::Value =
        serde_json::from_str(&row.payload_json).expect("payload_json is valid JSON");
    assert!(
        v.get("HEARTBEAT").is_some() || v.to_string().contains("HEARTBEAT"),
        "payload_json should contain HEARTBEAT variant"
    );
}

#[test]
fn heartbeat_v1_decoded() {
    let cfg = test_config();
    let header = MavHeader { system_id: 7, component_id: 200, sequence: 0 };
    let msg = MavMessage::HEARTBEAT(HEARTBEAT_DATA {
        custom_mode: 0,
        mavlink_version: 3,
        mavtype: MavType::MAV_TYPE_QUADROTOR,
        autopilot: MavAutopilot::MAV_AUTOPILOT_ARDUPILOTMEGA,
        base_mode: MavModeFlag::empty(),
        system_status: MavState::MAV_STATE_STANDBY,
    });
    let frame = make_frame(MavlinkVersion::V1, header, &msg);
    assert_eq!(frame[0], 0xFE, "v1 start byte");

    let row = decode_packet(&cfg, &frame, src(), time::OffsetDateTime::now_utc());
    assert_eq!(row.mavlink_version, 1);
    assert_eq!(row.system_id, 7);
    assert_eq!(row.component_id, 200);
    assert_eq!(row.msg_name, "HEARTBEAT");
}

#[test]
fn command_long_v2_decoded() {
    let cfg = test_config();
    let header = MavHeader { system_id: 1, component_id: 1, sequence: 100 };
    let msg = MavMessage::COMMAND_LONG(COMMAND_LONG_DATA {
        param1: 0.0,
        param2: 0.0,
        param3: 0.0,
        param4: 0.0,
        param5: 0.0,
        param6: 0.0,
        param7: 0.0,
        command: MavCmd::MAV_CMD_NAV_TAKEOFF,
        target_system: 1,
        target_component: 1,
        confirmation: 0,
    });
    let frame = make_frame(MavlinkVersion::V2, header, &msg);
    let row = decode_packet(&cfg, &frame, src(), time::OffsetDateTime::now_utc());
    assert_eq!(row.msg_name, "COMMAND_LONG");
    assert_ne!(row.msg_id, 0);
}

#[test]
fn empty_bytes_produces_decode_error() {
    let cfg = test_config();
    let row = decode_packet(&cfg, &[], src(), time::OffsetDateTime::now_utc());
    assert_eq!(row.msg_name, "unknown_frame");
    assert_eq!(row.system_id, 0);
    assert_eq!(row.component_id, 0);
    assert_eq!(row.mavlink_version, 0);
    // payload_json should contain an error field
    let v: serde_json::Value =
        serde_json::from_str(&row.payload_json).expect("error payload is valid JSON");
    assert!(v.get("error").is_some(), "payload should have error key");
}

#[test]
fn truncated_v2_frame_produces_decode_error_with_partial_header() {
    let cfg = test_config();
    // Build a valid frame then truncate it so CRC/payload is missing.
    let header = MavHeader { system_id: 5, component_id: 2, sequence: 77 };
    let msg = MavMessage::HEARTBEAT(Default::default());
    let mut frame = make_frame(MavlinkVersion::V2, header, &msg);
    frame.truncate(8); // keep start + len + incompat + compat + seq + sysid + compid + msgid[0]

    let row = decode_packet(&cfg, &frame, src(), time::OffsetDateTime::now_utc());
    assert_eq!(row.msg_name, "decode_error");
    // Partial header should be recoverable.
    assert_eq!(row.system_id, 5);
    assert_eq!(row.component_id, 2);
    assert_eq!(row.seq, Some(77));
    assert_eq!(row.mavlink_version, 2);
    assert_eq!(row.raw_frame, frame);
}

#[test]
fn identity_fields_propagated() {
    let cfg = test_config();
    let msg = MavMessage::HEARTBEAT(Default::default());
    let frame = make_frame(
        MavlinkVersion::V2,
        MavHeader { system_id: 1, component_id: 1, sequence: 0 },
        &msg,
    );
    let row = decode_packet(&cfg, &frame, src(), time::OffsetDateTime::now_utc());
    assert_eq!(row.ground_station_id, cfg.identity.ground_station_id);
    assert_eq!(row.vehicle_id, cfg.identity.vehicle_id);
    assert_eq!(row.flight_id, cfg.identity.flight_id);
}
