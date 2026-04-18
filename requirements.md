# ClickHouse Raw Telemetry + SQLite Buffering Requirements

Create a rust-based client that takes in MAVLink data via UDP (from mavproxy). It runs using Docker-compose and has persistent storage. 

## 1. ClickHouse Raw Telemetry Schema

### Table: `mavlink_raw`

```sql
CREATE TABLE mavlink_raw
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
```

---

## 2. Scope

- Ingest all MAVLink telemetry forwarded by MAVProxy over UDP.
- Export raw telemetry to ClickHouse.
- Use `mavlink_raw` as the v1 source of truth.
- Use SQLite on the ground station as a durable outbound queue when ClickHouse is unreachable.
- Defer derived/normalized telemetry tables to later phases.

---

## 3. Raw Ingest Requirements

- Ingest **all** MAVLink messages received from MAVProxy.
- Do not use a message-type allowlist for raw ingest.
- Decode known messages for the configured dialect.
- Preserve unknown or partially decoded messages safely.
- Never crash on malformed packets.
- Preserve sufficient data for replay and reprocessing.

### Required row fields (logical model)

Each logical row (both in SQLite and ClickHouse) MUST include:

- `ts_ingest`
- `ts_source` (when available)
- `ground_station_id`
- `vehicle_id`
- `flight_id`
- `source_ip`
- `source_port`
- `system_id`
- `component_id`
- `dialect`
- `msg_id`
- `msg_name`
- `seq`
- `mavlink_version`
- `signed`
- `payload_json`
- `raw_frame`
- `collector_version`

---

## 4. Identity Requirements

- `ground_station_id` is required configuration.
- `vehicle_id` is required configuration.
- `flight_id` is required per flight session.
- `ground_station_id` identifies the telemetry uploader.
- `vehicle_id` identifies the aircraft across flights.
- `flight_id` identifies the flight session.
- MAVLink `system_id` and `component_id` MUST be preserved on every row.
- Long-term identity MUST NOT rely solely on MAVLink IDs.

---

## 5. ClickHouse Schema Requirements

- Use the predefined ClickHouse schema for `mavlink_raw` (see DDL above).
- Manage schema with versioned SQL migration files.
- Use `MergeTree` for `mavlink_raw`.
- Partition by `toDate(ts_ingest)`.
- ORDER BY `(ground_station_id, vehicle_id, flight_id, msg_name, ts_ingest)`.
- Use `LowCardinality(String)` for repeated IDs and names.
- Store payload as JSON text in `payload_json` for v1.
- Prefer additive schema changes (add columns) over breaking ones.

---

## 6. SQLite Buffering Design

### Purpose

- Provide durable local buffering on the ground station when ClickHouse is unreachable.
- Ensure no telemetry is lost due to backend outages.
- Decouple telemetry ingest from ClickHouse availability.
- Support future multiple replay workers via a `state` field.

### SQLite queue table (conceptual)

```sql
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

    -- queue coordination
    state             TEXT NOT NULL DEFAULT 'queued', -- queued | sending | failed
    claimed_by        TEXT NULL,
    claimed_at        DATETIME NULL,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    last_error        TEXT NULL
);

CREATE INDEX idx_telemetry_queue_state_enqueued
    ON telemetry_queue (state, enqueued_at);

CREATE INDEX idx_telemetry_queue_claimed
    ON telemetry_queue (state, claimed_at);
```

(Exact types and indexes can be tuned later; this is the conceptual shape.)

---

## 7. SQLite Queue Behavior

### Insert into SQLite

- When ClickHouse is healthy and write throughput is fine:
  - Option A (minimal): write only to ClickHouse.
  - Option B (extra safety): dual-write to ClickHouse and SQLite (configurable).
- When ClickHouse is unreachable or repeatedly failing:
  - For each decoded message, insert a row into `telemetry_queue` with:
    - `state = 'queued'`,
    - `claimed_by = NULL`,
    - `claimed_at = NULL`,
    - `retry_count = 0`,
    - `last_error = NULL`.
- SQLite writes MUST be transactional enough to survive process crashes.

### Claiming rows (multiple workers safe)

- Each replay worker SHALL:

  1. Start a transaction.
  2. Select a small batch of rows in `state = 'queued'` ordered by `enqueued_at` and not yet claimed.
  3. Update those rows to:
     - `state = 'sending'`,
     - `claimed_by = <worker_id>`,
     - `claimed_at = CURRENT_TIMESTAMP`.
  4. Commit the transaction.

- Only after a row is marked `sending` may the worker attempt to send it to ClickHouse.
- Other workers MUST skip rows not in `state = 'queued'`.

### Deletion after successful send

- For a given batch of rows in `state = 'sending'`:

  1. Attempt to insert the batch into ClickHouse.
  2. If successful:
     - In a transaction, `DELETE FROM telemetry_queue WHERE id IN (<batch_ids>)`.
  3. If failure:
     - In a transaction:
       - Set `state = 'failed'`,
       - Increment `retry_count`,
       - Set `last_error` to a truncated error message.

- Queue rows SHALL be deleted after successful ClickHouse insert.
- Queue rows SHALL NOT be retained indefinitely after delivery.

### Retry policy

- Workers MAY periodically scan for `state = 'failed'` rows and:
  - reset them to `state = 'queued'` when `retry_count` is below a configured threshold, or
  - leave them as `failed` for manual inspection if `retry_count` has exceeded the limit.
- A maximum retry count and backoff policy SHOULD be configurable.

---

## 8. Ingest → SQLite → ClickHouse Flow

### Normal operation (ClickHouse healthy)

1. Receive MAVLink packet from MAVProxy.
2. Decode to internal row model.
3. Add to in-memory batch destined for ClickHouse.
4. On batch flush:
   - Insert batch into ClickHouse.
5. Optional:
   - Also insert batch into `telemetry_queue` with `state = 'queued'` for extra durability.

### Backend degraded/unreachable

1. Detect ClickHouse insert failures (network error, timeout, etc.).
2. Mark backend as unhealthy for a cooldown period.
3. For each new message:
   - Decode to row model.
   - Insert into `telemetry_queue` with `state = 'queued'`.
4. Continue receiving telemetry without blocking on ClickHouse.

### Replay from SQLite

1. One or more replay workers periodically:

   - Claim batches of `state = 'queued'` rows (see claim algorithm above).
   - Insert claimed rows into ClickHouse.
   - On success, delete claimed rows.
   - On failure, mark rows as `state = 'failed'`, increment `retry_count`, and set `last_error`.

2. Workers MUST be idempotent and safe to run concurrently, relying on `state`/`claimed_by` to avoid double-sending.

---

## 9. ClickHouse Insert Contract

- Rust client inserts into `mavlink_raw`.
- Rust row model types MUST match ClickHouse column types.
- Inserts MUST use explicit column mapping.
- Collector MUST fail fast on schema mismatch (at or before first insert).
- Inserts MUST be batched, not one row per insert.
- Batch size MUST be configurable.
- Flush interval MUST be configurable.
- Collector MUST retry transient ClickHouse failures.
- Collector MUST use exponential backoff on repeated failures.
- UDP receive loop MUST NOT block on ClickHouse I/O.

---

## 10. Reliability Requirements

- Use bounded in-memory queues between UDP receive and persistence.
- Log and count queue overflows.
- Make dropped rows measurable; drops should only occur under an explicit, documented policy.
- Support graceful shutdown:
  - drain in-memory batches,
  - ensure SQLite transactions are committed.
- Telemetry MUST survive:
  - ClickHouse outages,
  - network outages,
  - collector restarts (via SQLite queue).
- Queue compaction:
  - Periodically vacuum SQLite (or similar maintenance) to keep file size reasonable.

---

## 11. Operability Requirements

- Single configuration file with environment-variable overrides.
- Validate configuration at startup, including:
  - ClickHouse DSN,
  - SQLite DB path,
  - `ground_station_id`, `vehicle_id`,
  - batch and flush settings,
  - replay worker settings (batch size, concurrency, retry limits).
- Use structured logging (JSON or key=value).
- Configurable log levels.
- Export metrics for:
  - packets received,
  - messages decoded,
  - rows inserted into ClickHouse (direct),
  - rows enqueued into SQLite,
  - queued rows by state (`queued`, `sending`, `failed`),
  - ClickHouse insert failures,
  - retry attempts and failures,
  - current in-memory queue depth,
  - dropped rows.

---

## 12. Security Requirements

- Bind UDP listener to localhost by default.
- Remote bind requires explicit configuration.
- Use TLS for remote ClickHouse connections when available.
- Read ClickHouse credentials from env vars or secure config.
- Never log secrets or full connection strings.
- SQLite file path MUST be configurable and protected via filesystem permissions.

---

## 13. Schema Evolution Requirements

- Track ClickHouse schema changes in versioned SQL migration files.
- Track SQLite schema changes using migrations and/or a schema version table.
- Add new columns with defaults or nullable types where possible.
- Apply backward-compatible DB changes BEFORE updating the collector.
- Use new ClickHouse table versions (e.g., `mavlink_raw_v2`) for breaking changes (partition key, ORDER BY, or type changes).
- Plan and document any migration that changes partitioning or ordering.
- Ensure SQLite schema changes do not corrupt existing queue data; use cautious migrations.

---

## 14. Downstream Processing

- Treat `mavlink_raw` as the central long-term source of truth.
- Support later extraction of fields into typed/derived tables (e.g., per-flight summaries, downsampled telemetry, feature tables).
- Support reprocessing of historical rows from `mavlink_raw`.
- Allow derived tables to be built by:
  - offline jobs reading `mavlink_raw`, and/or
  - ClickHouse materialized views once stable fields and patterns are identified.


## Links:
- rust-mavlink github repo: https://github.com/mavlink/rust-mavlink
- mavlink github repo: https://github.com/mavlink/mavlink
- mavproxy github repo: https://github.com/ardupilot/mavproxy