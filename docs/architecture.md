# Architecture

End-to-end flow: **simulated market data → Kafka → Apache Flink (PyFlink) → Apache Iceberg on MinIO (Nessie catalog) → Trino → Apache Superset**.

```mermaid
flowchart TB
  subgraph sim [MarketDataSimulator]
    Prod[producer]
  end
  subgraph kafka [Kafka topics]
    trades_raw[trades.raw]
    quotes_raw[quotes.raw]
    inst_ref[instruments.ref]
    trades_inv[trades.invalid]
    trades_late[trades.late]
    anom_det[anomalies.detected]
  end
  subgraph flink [Flink]
    J1[normalize_validate]
    J2[enrich_dedupe]
    J3[ohlcv_vwap_agg]
    J4[anomaly_scoring]
  end
  subgraph ice [Iceberg lakehouse]
    br[bronze.trades_raw]
    sv[silver.trades_clean]
    g1[gold.ohlcv_1m]
    g2[gold.vwap_1m]
    ga[gold.anomalies]
    oq[ops.quarantine_trades]
  end
  subgraph viz [Analytics]
    Trino[Trino]
    Super[Superset]
  end
  Prod --> trades_raw
  Prod --> quotes_raw
  Prod --> inst_ref
  trades_raw --> J1
  quotes_raw --> J2
  inst_ref --> J2
  J1 --> trades_inv
  J1 --> br
  J2 --> sv
  J3 --> g1
  J3 --> g2
  J4 --> anom_det
  J4 --> ga
  J1 --> trades_late
  J1 --> oq
  g1 --> Trino
  g2 --> Trino
  ga --> Trino
  sv --> Trino
  Trino --> Super
```

## Why these components

- **Apache Kafka** holds durable, ordered streams (`trades.raw`, `quotes.raw`, `instruments.ref`) and operational topics (`trades.invalid`, `trades.late`, `anomalies.detected`).
- **Apache Flink** is the **correctness engine**: event-time semantics, watermarks, keyed state (dedupe, windows), and **exactly-once** checkpoints for curated Iceberg sinks where the connector supports two-phase commit.
- **Apache Iceberg** on **MinIO** (S3 API) with **Nessie** as the catalog provides **schema evolution** (add/rename/nested fields with stable field IDs) without rewriting existing data files for additive changes.
- **Trino** queries Iceberg directly for BI and ad hoc SQL.
- **Superset** sits on Trino for portfolio-ready dashboards.

## Delivery semantics

- **Silver** (`silver.trades_clean`) and **gold** (`gold.ohlcv_1m`, `gold.vwap_1m`) are intended to use **exactly-once** Flink semantics with checkpointing and Iceberg sinks.
- **Invalid / late / metrics** side outputs may use **at-least-once** Kafka producers for simplicity; duplicate alerts on retries are acceptable for ops telemetry.

## Flink job layout (implementation)

1. **Single streaming job** (`jobs/pyflink/pipeline.py`): parse/validate `trades.raw` → bronze + invalid/late routes → dedupe → 1-minute tumbling windows → gold OHLCV/VWAP + silver + optional `silver.trades.stream` for the River consumer.
2. **Anomaly Iceberg bridge** (`jobs/pyflink/anomaly_iceberg_sink.py`): read `anomalies.detected` from Kafka and append to `gold.anomalies`.

## Resource hints (laptop)

- Flink TaskManager: ~2–3 GB process memory in `docker-compose.yml` (`deploy.resources.limits.memory`).
- Increase if PyFlink job fails with OOM during windows.

## Ports

| Service   | Host port |
|-----------|-----------|
| Kafka (external listener) | 9094 |
| Flink Web UI | 8081 |
| MinIO API | 9000 |
| MinIO Console | 9001 |
| Nessie | 19120 |
| Trino | 8080 |
| Superset | 8088 |
