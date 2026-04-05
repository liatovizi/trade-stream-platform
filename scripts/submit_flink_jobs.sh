#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
echo "Submitting main trade pipeline..."
docker compose exec -T jobmanager /opt/flink/bin/flink run -py /opt/flink/usrlib/pyflink/pipeline.py
echo "Pipeline job submitted. In another shell, after River emits anomalies, run:"
echo "  docker compose exec -T jobmanager /opt/flink/bin/flink run -py /opt/flink/usrlib/pyflink/anomaly_iceberg_sink.py"
