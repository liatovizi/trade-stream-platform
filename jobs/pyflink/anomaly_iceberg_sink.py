"""
Bridge anomalies.detected (Kafka JSON) → iceberg.gold.anomalies.

  /opt/flink/bin/flink run -py /opt/flink/usrlib/pyflink/anomaly_iceberg_sink.py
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
    env = StreamExecutionEnvironment.get_execution_environment(conf)
    env.enable_checkpointing(30_000)
    env.set_parallelism(1)

    t_env = StreamTableEnvironment.create(
        env, environment_settings=EnvironmentSettings.in_streaming_mode()
    )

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

    t_env.use_catalog("default_catalog")
    t_env.execute_sql(
        f"""
        CREATE TABLE IF NOT EXISTS kafka_anomalies (
            event_id STRING,
            symbol STRING,
            event_ts STRING,
            anomaly_score DOUBLE,
            anomaly_type STRING,
            feature_snapshot STRING,
            model_version STRING,
            is_above_threshold BOOLEAN,
            source_trade STRING
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'anomalies.detected',
            'properties.bootstrap.servers' = '{kafka}',
            'properties.group.id' = 'flink-anomaly-sink',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
        """
    )

    t_env.execute_sql(
        """
        CREATE TEMPORARY VIEW anomalies_norm AS
        SELECT
            event_id,
            symbol,
            CAST(
                REPLACE(REPLACE(TRIM(event_ts), 'T', ' '), 'Z', '')
                AS TIMESTAMP(3)
            ) AS event_ts,
            anomaly_score,
            anomaly_type,
            feature_snapshot,
            model_version,
            is_above_threshold
        FROM kafka_anomalies
        WHERE event_ts IS NOT NULL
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
        INSERT INTO iceberg.gold.anomalies
        SELECT
            event_id,
            symbol,
            event_ts,
            anomaly_score,
            anomaly_type,
            feature_snapshot,
            model_version,
            is_above_threshold
        FROM anomalies_norm
        WHERE is_above_threshold = TRUE
        """
    )


if __name__ == "__main__":
    main()
