# Superset dashboards

## Connect Trino

1. Open Superset at **http://localhost:8088** and sign in (`admin` / `admin` in this compose stack).
2. Go to **Settings** (gear) → **Database connections** → **+ Database**.
3. Choose **Trino** (or **Other** and paste the URI below).
4. **SQLAlchemy URI** — use the **Docker service hostname** `trino`, not `localhost` (Superset runs inside a container; `localhost` would point at Superset itself):

   `trino://admin@trino:8080/iceberg`

   The username can be any string (this Trino has no password). Catalog `iceberg` matches `infra/trino/catalog/iceberg.properties`.

5. **Test connection** → **Connect**.

If you ever run Superset **on your host** while Trino is still in Docker with port `8080` published, use `trino://admin@localhost:8080/iceberg` instead.

## Suggested datasets (SQL Lab → Save dataset)

Use catalog `iceberg` and schemas `bronze`, `silver`, `gold`, `ops`.

### Market Overview

```sql
SELECT
  date_trunc('minute', trade_ts) AS minute,
  COUNT(*) AS trades,
  SUM(price * quantity) AS notional,
  AVG(date_diff('millisecond', trade_ts, ingest_ts)) AS avg_lag_ms
FROM iceberg.silver.trades_clean
GROUP BY 1
ORDER BY 1 DESC
LIMIT 500;
```

Top symbols:

```sql
SELECT symbol, COUNT(*) AS trades, SUM(price * quantity) AS notional
FROM iceberg.silver.trades_clean
GROUP BY 1
ORDER BY trades DESC
LIMIT 10;
```

### Symbol drilldown (OHLCV + VWAP)

```sql
SELECT window_start, open_price, high_price, low_price, close_price, volume, trade_count
FROM iceberg.gold.ohlcv_1m
WHERE symbol = 'AAPL'
ORDER BY window_start DESC
LIMIT 200;
```

```sql
SELECT window_start, vwap, volume, notional
FROM iceberg.gold.vwap_1m
WHERE symbol = 'AAPL'
ORDER BY window_start DESC
LIMIT 200;
```

### Data quality / ops

Invalid volume (approximate from bronze):

```sql
SELECT date_trunc('minute', flink_ingest_ts) AS m, COUNT(*) FILTER (WHERE NOT parse_ok) AS invalid_rows
FROM iceberg.bronze.trades_raw
GROUP BY 1
ORDER BY 1 DESC
LIMIT 200;
```

Late / duplicate metrics (if you ingest `pipeline.metrics` into a table, chart that; otherwise use silver lag):

```sql
SELECT
  symbol,
  AVG(event_lag_ms) AS avg_lag_ms,
  approx_percentile(event_lag_ms, 0.95) AS p95_lag_ms
FROM iceberg.silver.trades_clean
GROUP BY 1
ORDER BY p95_lag_ms DESC
LIMIT 30;
```

### Anomaly monitor

```sql
SELECT date_trunc('minute', event_ts) AS m, COUNT(*) AS anomaly_events
FROM iceberg.gold.anomalies
GROUP BY 1
ORDER BY 1 DESC
LIMIT 200;
```

```sql
SELECT symbol, MAX(anomaly_score) AS max_score, COUNT(*) AS events
FROM iceberg.gold.anomalies
GROUP BY 1
ORDER BY max_score DESC
LIMIT 20;
```

```sql
SELECT * FROM iceberg.gold.anomalies ORDER BY event_ts DESC LIMIT 100;
```

## Dashboard layout (four screens)

1. **Market Overview** — line chart trades/minute, notional/minute; table top 10 symbols; big number avg lag.
2. **Symbol Drilldown** — filter on `symbol`; mixed time series OHLCV (use separate metrics or line multi), VWAP, trade_count.
3. **Data Quality / Ops** — invalid rows/minute; lag percentiles by symbol; text panel describing Flink watermarks.
4. **Anomaly Monitor** — anomalies/minute; bar chart max score by symbol; table of latest events.

## Portfolio recording

After the producer, Flink pipeline, River service, and anomaly Iceberg sink are running, refresh datasets and record scrolling through all four dashboards.
