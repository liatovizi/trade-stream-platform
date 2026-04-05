#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH=.
# Default: host Kafka EXTERNAL listener
MODE="${MODE:-normal_market}"
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9094}"
python3 -m producer.main --bootstrap "$BOOTSTRAP" --mode "$MODE"
