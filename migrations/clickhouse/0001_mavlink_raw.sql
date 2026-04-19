CREATE TABLE IF NOT EXISTS mavlink_raw
(
    ts_ingest          DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(1)),
    ts_source          Nullable(DateTime64(3, 'UTC')) CODEC(Delta(8), ZSTD(1)),

    ground_station_id  LowCardinality(String) CODEC(ZSTD(1)),
    vehicle_id         LowCardinality(String) CODEC(ZSTD(1)),
    flight_id          LowCardinality(String) CODEC(ZSTD(1)),

    source_ip          Nullable(IPv6) CODEC(ZSTD(1)),
    source_port        Nullable(UInt16) CODEC(ZSTD(1)),

    system_id          UInt8 CODEC(ZSTD(1)),
    component_id       UInt8 CODEC(ZSTD(1)),
    dialect            LowCardinality(String) CODEC(ZSTD(1)),

    msg_id             UInt32 CODEC(ZSTD(1)),
    msg_name           LowCardinality(String) CODEC(ZSTD(1)),

    seq                Nullable(UInt8) CODEC(ZSTD(1)),
    mavlink_version    UInt8 CODEC(ZSTD(1)),
    signed             UInt8 CODEC(ZSTD(1)),

    payload_json       String CODEC(ZSTD(3)),
    raw_frame          String CODEC(ZSTD(3)),

    payload_size       UInt32 DEFAULT length(payload_json) CODEC(ZSTD(1)),
    raw_frame_size     UInt32 DEFAULT length(raw_frame) CODEC(ZSTD(1)),
    collector_version  LowCardinality(String) CODEC(ZSTD(1))
)
ENGINE = MergeTree
PARTITION BY toDate(ts_ingest)
ORDER BY (ground_station_id, vehicle_id, flight_id, msg_name, ts_ingest)
TTL ts_ingest + INTERVAL 180 DAY
SETTINGS index_granularity = 8192;
