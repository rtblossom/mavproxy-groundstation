CREATE TABLE telemetry_queue (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    enqueued_at       DATETIME NOT NULL,
    ts_ingest         DATETIME NOT NULL,
    ts_source         DATETIME NULL,

    ground_station_id TEXT NOT NULL,
    vehicle_id        TEXT NOT NULL,
    flight_id         TEXT NOT NULL,

    source_ip         TEXT NULL,
    source_port       INTEGER NULL,

    system_id         INTEGER NOT NULL,
    component_id      INTEGER NOT NULL,
    dialect           TEXT NOT NULL,

    msg_id            INTEGER NOT NULL,
    msg_name          TEXT NOT NULL,

    seq               INTEGER NULL,
    mavlink_version   INTEGER NOT NULL,
    signed            INTEGER NOT NULL,

    payload_json      TEXT NOT NULL,
    raw_frame         BLOB NOT NULL,

    collector_version TEXT NOT NULL,

    state             TEXT NOT NULL DEFAULT 'queued',
    claimed_by        TEXT NULL,
    claimed_at        DATETIME NULL,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    last_error        TEXT NULL
);

CREATE INDEX idx_telemetry_queue_state_enqueued
    ON telemetry_queue (state, enqueued_at);

CREATE INDEX idx_telemetry_queue_claimed
    ON telemetry_queue (state, claimed_at);
