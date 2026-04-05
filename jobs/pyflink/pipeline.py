"""
Flink streaming job: trades.raw → bronze, invalid/late/quarantine,
silver + silver Kafka fan-out, 1m OHLCV + VWAP → Iceberg.
(SQL ROW_NUMBER dedupe was removed: its changelog is incompatible with window/Kafka append sinks in Flink 1.18.)

Run inside Flink container:
  /opt/flink/bin/flink run -py /opt/flink/usrlib/pyflink/pipeline.py
"""
from __future__ import annotations

import os

from pyflink.common import Configuration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment


def main() -> None:
    kafka = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    nessie = os.environ.get("NESSIE_URI", "http://nessie:19120/api/v1")
    nessie_ref = os.environ.get("NESSIE_REF", "main")
    warehouse = os.environ.get("ICEBERG_WAREHOUSE", "s3://warehouse/")
    s3_endpoint = os.environ.get("S3_ENDPOINT", "http://minio:9000")
    s3_access = os.environ.get("AWS_ACCESS_KEY_ID", "minio")
    s3_secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "minio12345")

    conf = Configuration()
    conf.set_string("execution.checkpointing.interval", "30 s")
    conf.set_string("state.backend.type", "rocksdb")
    conf.set_string("table.exec.state.ttl", "24 h")
    conf.set_string("table.exec.emit.allow-lateness", "5 min")

    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.enable_checkpointing(30_000)
    env.set_parallelism(int(os.environ.get("FLINK_PARALLELISM", "2")))

    settings = EnvironmentSettings.in_streaming_mode()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    t_env.execute_sql(
        f"""
        CREATE CATALOG iceberg WITH (
            'type' = 'iceberg',
            'catalog-impl' = 'org.apache.iceberg.nessie.NessieCatalog',
            'uri' = '{nessie}',
            'ref' = '{nessie_ref}',
            'warehouse' = '{warehouse}',
            'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
            's3.endpoint' = '{s3_endpoint}',
            's3.path-style-access' = 'true',
            's3.access-key-id' = '{s3_access}',
            's3.secret-access-key' = '{s3_secret}'
        )
        """
    )
    t_env.execute_sql("USE CATALOG iceberg")
    for ns in ("bronze", "silver", "gold", "ops"):
        t_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {ns}")

    t_env.use_catalog("default_catalog")

    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS kafka_trades (
            event_id STRING,
            symbol STRING,
            trade_ts STRING,
            ingest_ts STRING,
            trade_ts_ms BIGINT,
            ingest_ts_ms BIGINT,
            price DOUBLE,
            quantity DOUBLE,
            exchange STRING,
            trade_type STRING,
            producer_version STRING,
            schema_version STRING,
            trade_condition STRING,
            source_app_name STRING,
            trade_ts_rt AS TO_TIMESTAMP_LTZ(trade_ts_ms, 3),
            ingest_ts_rt AS TO_TIMESTAMP_LTZ(ingest_ts_ms, 3),
            WATERMARK FOR trade_ts_rt AS trade_ts_rt - INTERVAL '10' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'trades.raw',
            'properties.bootstrap.servers' = '{kafka}',
            'properties.group.id' = 'flink-trade-pipeline',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
        """
    )

    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS kafka_trades_invalid (
            `raw_line` STRING,
            `reason` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'trades.invalid',
            'properties.bootstrap.servers' = '{kafka}',
            'format' = 'json'
        )
        """
    )
    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS kafka_trades_late (
            `event_id` STRING,
            `symbol` STRING,
            `trade_ts` STRING,
            `ingest_ts` STRING,
            `reason` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'trades.late',
            'properties.bootstrap.servers' = '{kafka}',
            'format' = 'json'
        )
        """
    )
    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS kafka_silver_stream (
            `event_id` STRING,
            `symbol` STRING,
            `trade_ts` STRING,
            `ingest_ts` STRING,
            `price` DOUBLE,
            `quantity` DOUBLE,
            `exchange` STRING,
            `trade_type` STRING,
            `notional` DOUBLE,
            `event_lag_ms` BIGINT,
            `producer_version` STRING,
            `schema_version` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'silver.trades.stream',
            'properties.bootstrap.servers' = '{kafka}',
            'format' = 'json'
        )
        """
    )
    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS kafka_pipeline_metrics (
            `metric` STRING,
            `value` BIGINT,
            `ts` STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'pipeline.metrics',
            'properties.bootstrap.servers' = '{kafka}',
            'format' = 'json'
        )
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW trades_parsed AS
        SELECT
            event_id,
            symbol,
            trade_ts,
            ingest_ts,
            trade_ts_ms,
            ingest_ts_ms,
            trade_ts_rt,
            ingest_ts_rt,
            price,
            quantity,
            exchange,
            trade_type,
            producer_version,
            COALESCE(schema_version, '1') AS schema_version,
            trade_condition,
            source_app_name,
            CASE
                WHEN event_id IS NULL THEN 'missing_event_id'
                WHEN symbol IS NULL THEN 'missing_symbol'
                WHEN price IS NULL THEN 'missing_price'
                WHEN quantity IS NULL THEN 'missing_quantity'
                WHEN trade_ts_ms IS NULL OR ingest_ts_ms IS NULL THEN 'missing_epoch'
                WHEN price <= 0 THEN 'non_positive_price'
                WHEN quantity <= 0 THEN 'non_positive_quantity'
                ELSE 'ok'
            END AS validation_reason,
            CAST(
                CONCAT(
                    '{"event_id":"', COALESCE(event_id, ''),
                    '","symbol":"', COALESCE(symbol, ''),
                    '","trade_ts":"', COALESCE(trade_ts, ''),
                    '"}'
                ) AS STRING
            ) AS raw_line_stub
        FROM kafka_trades
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW trades_bronze AS
        SELECT
            raw_line_stub AS raw_line,
            event_id,
            symbol,
            CAST(trade_ts_rt AS TIMESTAMP(3)) AS trade_ts,
            CAST(ingest_ts_rt AS TIMESTAMP(3)) AS ingest_ts,
            price,
            quantity,
            exchange,
            trade_type,
            producer_version,
            schema_version,
            validation_reason,
            validation_reason = 'ok' AS parse_ok,
            CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3)) AS flink_ingest_ts
        FROM trades_parsed
        """
    )

    t_env.use_catalog("iceberg")
    t_env.execute_sql("USE iceberg.bronze")
    t_env.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS trades_raw (
            raw_line STRING,
            event_id STRING,
            symbol STRING,
            trade_ts TIMESTAMP(3),
            ingest_ts TIMESTAMP(3),
            price DOUBLE,
            quantity DOUBLE,
            exchange STRING,
            trade_type STRING,
            producer_version STRING,
            schema_version STRING,
            validation_reason STRING,
            parse_ok BOOLEAN,
            flink_ingest_ts TIMESTAMP(3)
        ) WITH (
            'write.format.default' = 'parquet'
        )
        """
    )

    t_env.execute_sql("USE iceberg.ops")
    t_env.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS quarantine_trades (
            event_id STRING,
            symbol STRING,
            trade_ts TIMESTAMP(3),
            ingest_ts TIMESTAMP(3),
            price DOUBLE,
            quantity DOUBLE,
            reason STRING,
            raw_line STRING,
            flink_ts TIMESTAMP(3)
        ) WITH (
            'write.format.default' = 'parquet'
        )
        """
    )

    t_env.execute_sql("USE iceberg.silver")
    t_env.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS trades_clean (
            event_id STRING,
            symbol STRING,
            trade_ts TIMESTAMP(3),
            ingest_ts TIMESTAMP(3),
            price DOUBLE,
            quantity DOUBLE,
            exchange STRING,
            trade_type STRING,
            notional DOUBLE,
            event_lag_ms BIGINT,
            producer_version STRING,
            schema_version STRING
        ) WITH (
            'write.format.default' = 'parquet'
        )
        """
    )

    t_env.execute_sql("USE iceberg.gold")
    t_env.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS ohlcv_1m (
            symbol STRING,
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            open_price DOUBLE,
            high_price DOUBLE,
            low_price DOUBLE,
            close_price DOUBLE,
            volume DOUBLE,
            trade_count BIGINT
        ) WITH (
            'write.format.default' = 'parquet'
        )
        """
    )
    t_env.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS vwap_1m (
            symbol STRING,
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            notional DOUBLE,
            volume DOUBLE,
            vwap DOUBLE
        ) WITH (
            'write.format.default' = 'parquet'
        )
        """
    )

    t_env.use_catalog("iceberg")
    t_env.execute_sql("USE iceberg.gold")
    t_env.execute_sql(
        """
        CREATE TABLE IF NOT EXISTS anomalies (
            event_id STRING,
            symbol STRING,
            event_ts TIMESTAMP(3),
            anomaly_score DOUBLE,
            anomaly_type STRING,
            feature_snapshot STRING,
            model_version STRING,
            is_above_threshold BOOLEAN
        ) WITH (
            'write.format.default' = 'parquet'
        )
        """
    )

    t_env.use_catalog("default_catalog")

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW trades_valid AS
        SELECT * FROM trades_bronze WHERE parse_ok
        """
    )
    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW trades_for_windows AS
        SELECT
            event_id,
            symbol,
            trade_ts,
            ingest_ts,
            price,
            quantity,
            exchange,
            trade_type,
            producer_version,
            schema_version,
            raw_line_stub AS raw_line,
            (price * quantity) AS notional,
            CAST((ingest_ts_ms - trade_ts_ms) AS BIGINT) AS event_lag_ms,
            trade_ts_rt
        FROM (
            SELECT
                p.event_id,
                p.symbol,
                CAST(p.trade_ts_rt AS TIMESTAMP(3)) AS trade_ts,
                CAST(p.ingest_ts_rt AS TIMESTAMP(3)) AS ingest_ts,
                p.price,
                p.quantity,
                p.exchange,
                p.trade_type,
                p.producer_version,
                p.schema_version,
                p.raw_line_stub,
                p.trade_ts_ms,
                p.ingest_ts_ms,
                p.trade_ts_rt
            FROM trades_parsed p
            WHERE p.validation_reason = 'ok'
              AND CAST(p.ingest_ts_rt AS TIMESTAMP(3)) <= CAST(p.trade_ts_rt AS TIMESTAMP(3)) + INTERVAL '5' MINUTES
        ) t
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW late_flag_stream AS
        SELECT event_id, CAST(CURRENT_TIMESTAMP AS STRING) AS ts
        FROM trades_for_windows
        WHERE event_lag_ms > 10000
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW gold_1m AS
        SELECT
            symbol,
            window_start,
            window_end,
            MIN(price) AS open_price,
            MAX(price) AS high_price,
            MIN(price) AS low_price,
            MAX(price) AS close_price,
            SUM(quantity) AS volume,
            COUNT(*) AS trade_count,
            SUM(price * quantity) AS notional
        FROM TABLE(
            TUMBLE(TABLE trades_for_windows, DESCRIPTOR(trade_ts_rt), INTERVAL '1' MINUTE)
        )
        GROUP BY symbol, window_start, window_end
        """
    )

    ss = t_env.create_statement_set()
    ss.add_insert_sql(
        """
        INSERT INTO iceberg.bronze.trades_raw
        SELECT
            raw_line, event_id, symbol, trade_ts, ingest_ts, price, quantity,
            exchange, trade_type, producer_version, schema_version,
            validation_reason, parse_ok, flink_ingest_ts
        FROM trades_bronze
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO kafka_trades_invalid
        SELECT raw_line, validation_reason
        FROM trades_bronze
        WHERE NOT parse_ok
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO kafka_trades_late
        SELECT
            event_id,
            symbol,
            CAST(trade_ts AS STRING),
            CAST(ingest_ts AS STRING),
            'ingest_lag_over_5m'
        FROM trades_valid
        WHERE ingest_ts > trade_ts + INTERVAL '5' MINUTES
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO iceberg.ops.quarantine_trades
        SELECT
            event_id, symbol, trade_ts, ingest_ts, price, quantity,
            'ingest_lag_over_5m', raw_line, CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))
        FROM trades_valid
        WHERE ingest_ts > trade_ts + INTERVAL '5' MINUTES
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO kafka_pipeline_metrics
        SELECT 'late_event', CAST(1 AS BIGINT), ts
        FROM late_flag_stream
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO iceberg.silver.trades_clean
        SELECT
            event_id, symbol, trade_ts, ingest_ts, price, quantity,
            exchange, trade_type, notional, event_lag_ms,
            producer_version, schema_version
        FROM trades_for_windows
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO kafka_silver_stream
        SELECT
            event_id, symbol,
            CAST(trade_ts AS STRING),
            CAST(ingest_ts AS STRING),
            price, quantity, exchange, trade_type, notional, event_lag_ms,
            producer_version, schema_version
        FROM trades_for_windows
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO iceberg.gold.ohlcv_1m
        SELECT
            symbol, window_start, window_end,
            open_price, high_price, low_price, close_price, volume, trade_count
        FROM gold_1m
        """
    )
    ss.add_insert_sql(
        """
        INSERT INTO iceberg.gold.vwap_1m
        SELECT
            symbol, window_start, window_end,
            notional,
            volume,
            notional / NULLIF(volume, 0) AS vwap
        FROM gold_1m
        """
    )

    table_result = ss.execute()
    print("Statement set submitted:", table_result)


if __name__ == "__main__":
    main()
