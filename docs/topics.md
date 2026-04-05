# Kafka topics

## Primary topics

| Topic | Purpose | Key suggestion | Retention |
|-------|---------|----------------|-----------|
| `trades.raw` | Immutable trade ingest | `symbol` (hash for parallelism) | 7d default (tune in prod) |
| `quotes.raw` | BBO / bid-ask | `symbol` | 7d |
| `instruments.ref` | Reference / instrument updates | `symbol` | compacted (optional) |
| `trades.invalid` | Failed lightweight validation | null or `symbol` | 7d |
| `trades.late` | Very-late arrivals (policy) | `symbol` | 7d |
| `anomalies.detected` | Anomaly alerts (River + rules) | `symbol` | 7d |

## Internal / auxiliary topics

| Topic | Purpose |
|-------|---------|
| `silver.trades.stream` | JSON mirror of validated trades for the River anomaly service (avoids polling Iceberg). |
| `pipeline.metrics` | JSON lines for `late_events_total`, `duplicate_events_total`, `corrected_windows_total`, etc. |

## Consumer groups (Flink)

- `flink-trade-pipeline` — main PyFlink job consuming `trades.raw`.
- `flink-anomaly-sink` — optional job consuming `anomalies.detected`.

## Producer configuration

- **From host**: bootstrap `localhost:9094` (EXTERNAL listener).
- **From Docker network**: bootstrap `kafka:9092` (PLAINTEXT).

See [architecture.md](architecture.md) for the diagram.
