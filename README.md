# Real-time trade data platform (spec-aligned)

Kafka → **PyFlink** → **Apache Iceberg** (Nessie + MinIO) → **Trino** → **Superset**, with a Python **market simulator**, **late/invalid routing**, **1m OHLCV/VWAP** (approximate open/close in SQL), **River** anomaly scoring, and **GX-style** table validations.

## Description

This repository is a **local end-to-end demo** of a trade-data pipeline: synthetic trades land in Kafka, **Apache Flink** validates and routes them, writes **curated and aggregated** tables to **Iceberg** (catalog via **Nessie**, object storage via **MinIO**), and you can query and visualize results with **Trino** and **Apache Superset**. The goal is to exercise streaming ingestion, lakehouse storage, and operational analytics on realistic-but-fake market events.

### Anomaly detection

**Anomaly detection** here means automatically flagging trades whose **price dynamics or size** look unusual **relative to recent history for the same symbol**. The stack does that in two stages:

1. **River service** ([`intel/river_service.py`](intel/river_service.py)) consumes **`silver.trades.stream`** (clean, on-time trades emitted by Flink). For each symbol it tracks log returns and quantity, maintains a **Half-Space Trees** online model and a simple **rolling z-score** on returns, and emits JSON events to Kafka topic **`anomalies.detected`** when the score or z-score crosses a threshold.
2. **Flink anomaly sink** ([`jobs/pyflink/anomaly_iceberg_sink.py`](jobs/pyflink/anomaly_iceberg_sink.py)) reads **`anomalies.detected`** and appends rows to Iceberg **`gold.anomalies`** for SQL dashboards and audits.

So: **River** = lightweight, per-symbol **unsupervised** scoring in Python; **Flink + Iceberg** = durable storage and integration with the rest of the warehouse. It is **not** a production fraud system; it illustrates how to wire scoring on a stream into the lakehouse.

### Late and delayed data

In streaming, **late data** is when a record’s **event time** (when the trade happened) is **behind** processing time—often because of network delay, retries, or clock skew. The Flink job is configured to handle that in layers:

- **Event-time and watermarks** — Processing uses **`trade_ts_rt`** (from `trade_ts_ms`) with a **watermark** delayed by **10 seconds**, so Flink does not treat a time bucket as finished the instant wall clock passes; it waits a little for stragglers.
- **Allowed lateness** — Grouped **1-minute windows** allow up to **5 minutes** of lateness (`table.exec.emit.allow-lateness`), so moderately late trades can still **update** OHLCV/VWAP for the correct minute.
- **Beyond allowed lateness** — Trades whose **ingest time is more than five minutes after** their trade time are treated as **too late for the main silver/gold path** for this demo: they are sent to Kafka **`trades.late`** and logged in Iceberg **`ops.quarantine_trades`** (with reason `ingest_lag_over_5m`), so they are not silently dropped.
- **High lag signal** — Rows with **ingest lag** (`ingest_ts_ms - trade_ts_ms`) **greater than 10 seconds** still allowed in the 5-minute window also emit a **`late_event`** metric on **`pipeline.metrics`** for observability.

Invalid parses (missing fields, bad prices, etc.) go to **`trades.invalid`** and bronze with `parse_ok = false`. Details and tuning knobs are summarized below under **Late data & time semantics (Flink)**.

## Prerequisites

- Docker Compose v2
- Python 3.11+ (for producer, River service, GX runner)

## Quick start

```bash
cd trade-stream-platform
docker compose up -d --build
python3 -m pip install -e .
# ~10 minutes of simulated traffic (Kafka on localhost:9094)
./scripts/run_producer_10m.sh
# Flink job (from repo root)
FLINK_PARALLELISM=1 ./scripts/submit_flink_jobs.sh
```

Open **Flink UI**: http://localhost:8081 · **Trino**: http://localhost:8080 · **Superset**: http://localhost:8088 (`admin` / `admin`) · **MinIO console**: http://localhost:9001 (`minio` / `minio12345`).

### River anomalies → Kafka → Iceberg

River reads **`silver.trades.stream`**, which is written only by the **running Flink trade pipeline** after it ingests **`trades.raw`**. If nothing appears to happen, the usual causes are: Flink not running, producer not running, or the Kafka client not matching the broker’s advertised address.

**Order:** `docker compose up -d` → submit `./scripts/submit_flink_jobs.sh` → run `./scripts/run_producer_10m.sh` (or your producer) → **then** start River.

In a separate terminal:

```bash
python3 -m pip install -e .
python3 -m intel.river_service --bootstrap 127.0.0.1:9094
```

Use **`127.0.0.1:9094`** instead of `localhost:9094` if the consumer hangs or fails to connect (common when `localhost` resolves to IPv6 `::1` while the broker listens on IPv4).

Check that the silver topic is flowing (from the host, via the container):

```bash
docker compose exec -T kafka /opt/bitnami/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic silver.trades.stream --max-messages 1
```

Then submit the bridge job (consumes `anomalies.detected`):

```bash
docker compose exec -T jobmanager /opt/flink/bin/flink run -py /opt/flink/usrlib/pyflink/anomaly_iceberg_sink.py
```

Use `MODE=volatile_market ./scripts/run_producer_10m.sh` for noisier prices and more anomaly triggers.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the canonical diagram and rationale.

## Technology choices

**Kafka** was chosen as the event backbone because the platform needs durable, replayable streams so it can support live processing, backfills, and deterministic reprocessing from raw trade data.

**Flink** was chosen as the stream processor because the project depends on stateful event-time computation, watermark-based late-data handling, and exactly-once consistency for critical aggregations such as OHLCV and VWAP.

**Iceberg** was chosen as the lakehouse table format because it supports safe schema evolution, hidden partitioning, and partition evolution, which are important for an event model and workload that will change over time.

Exactly-once semantics were applied only on critical analytical paths because those outputs must remain trustworthy after retries or failures, while non-critical operational paths can tolerate at-least-once delivery in exchange for lower complexity.

## Topics

Canonical Kafka topics: `trades.raw`, `quotes.raw`, `instruments.ref`, `trades.invalid`, `trades.late`, `anomalies.detected`, plus internal `silver.trades.stream` and `pipeline.metrics`. Details: [docs/topics.md](docs/topics.md).

## Iceberg namespaces

| Namespace | Tables |
|-----------|--------|
| `bronze` | `trades_raw` |
| `silver` | `trades_clean` |
| `gold` | `ohlcv_1m`, `vwap_1m`, `anomalies` |
| `ops` | `quarantine_trades` |

Partitions: bronze by `day(flink_ingest_ts)`, silver by `day(trade_ts)`, gold by `day(window_start)` / `day(event_ts)`.

## Schema evolution demo (v2)

The producer mode `schema_v2_rollout` emits `schema_version=2`, `trade_condition`, `source_app_name`, and nested `source.app_name` (JSON).

After the pipeline has created `iceberg.silver.trades_clean`, evolve the table for analytics (Trino):

```sql
ALTER TABLE iceberg.silver.trades_clean ADD COLUMN IF NOT EXISTS trade_condition varchar;
ALTER TABLE iceberg.silver.trades_clean ADD COLUMN IF NOT EXISTS source_app_name varchar;
```

New columns read as `NULL` for older Parquet files; this demonstrates **Iceberg forward-compatible reads** without rewriting history. For a full migration narrative, add a Trino view that maps `quantity` to a display name `shares` without renaming the Iceberg column.

## Late data & time semantics (Flink)

- **Watermarks**: `trade_ts_rt` with **10s** skew.
- **Allowed lateness**: **5 minutes** for window updates (`table.exec.emit.allow-lateness`).
- **Very-late policy (demo)**: trades with `ingest_ts > trade_ts + 5 minutes` go to **`trades.late`** and **`ops.quarantine_trades`**.
- **State TTL**: **24h** via `table.exec.state.ttl` (for operators that use state).
- **Silver / gold inputs**: the SQL job reads **append-only** streams into Kafka silver and window aggregates; **ROW_NUMBER dedupe was removed** because its changelog stream is incompatible with append-only Kafka sinks and grouped windows in Flink 1.18 as wired here.
- **Metrics**: **`late_event`** rows on **`pipeline.metrics`** when `event_lag_ms > 10000` (duplicate-event metrics were removed with dedupe).

## Great Expectations–style checks

```bash
python3 -m gx.run_validations --trino-host localhost --trino-port 8080
```

Writes `gx/out/latest_validation.json` and `gx/out/gx_style_report.html`. Extend with full **Great Expectations Data Docs** by initializing a GE project pointed at the same Trino DSN.

## Superset

Chart SQL and four dashboard outlines: [docs/superset.md](docs/superset.md).

## Scenario modes

| Mode | Behavior |
|------|----------|
| `normal_market` | Baseline random walk |
| `volatile_market` | Wider swings, bursts |
| `opening_auction` | Sparse then surge |
| `late_event_storm` | Large event-time skew |
| `schema_v2_rollout` | v2 fields for evolution demos |

## Limitations (local demo)

- **Nessie** uses in-memory storage; catalog metadata resets when the container restarts.
- **PyFlink + Iceberg** JAR alignment is pinned in [infra/docker/Dockerfile.flink](infra/docker/Dockerfile.flink); bump versions together.
- **Correction upserts** for moderately late events are represented via Flink retractions within allowed lateness; separate `gold.ohlcv_1m_corrected` can be added for explicit audit if you enable Iceberg equality deletes / merge.
- **Security**: MinIO, Trino, Superset, and Kafka use **fixed demo credentials** in compose and [infra/trino/catalog/iceberg.properties](infra/trino/catalog/iceberg.properties); do not expose this stack on the public internet. Prefer a `.env` file (not committed) and secrets management for anything beyond local dev.
- **Testing**: there is **no automated test suite** yet; optional dev deps in [pyproject.toml](pyproject.toml) include `pytest` and `ruff`.

## License

Demo / educational use. Market data is synthetic.
