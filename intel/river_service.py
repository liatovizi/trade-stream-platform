"""
Consume validated trades from Kafka (silver.trades.stream), score anomalies with River,
emit to anomalies.detected (JSON).

Run:
  python3 -m intel.river_service --bootstrap 127.0.0.1:9094

Requires: python3 -m pip install -e . (river, kafka-python)
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
from collections import deque
from datetime import UTC, datetime
from uuid import uuid4

from kafka import KafkaConsumer, KafkaProducer
from river import anomaly

FEATURE_VERSION = "river-hst-v1"


def parse_ts(s: str) -> datetime:
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument(
        "--bootstrap",
        default="127.0.0.1:9094",
        help="Kafka bootstrap (host:port). Prefer 127.0.0.1:9094 from the host if localhost fails.",
    )
    p.add_argument("--in-topic", default="silver.trades.stream")
    p.add_argument("--out-topic", default="anomalies.detected")
    p.add_argument("--threshold", type=float, default=0.65)
    p.add_argument(
        "--auto-offset-reset",
        choices=("earliest", "latest"),
        default="earliest",
        help="Use earliest for demos so you do not miss the first burst after startup.",
    )
    args = p.parse_args()

    consumer = KafkaConsumer(
        args.in_topic,
        bootstrap_servers=args.bootstrap,
        group_id="river-anomaly-scorer",
        enable_auto_commit=True,
        auto_offset_reset=args.auto_offset_reset,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(
        f"River service @ {args.bootstrap}: {args.in_topic} → {args.out_topic}\n"
        "  Input is only populated when the Flink trade job is RUNNING and a producer is on trades.raw.\n"
        "  This process stays quiet until it scores an anomaly (try MODE=volatile_market on the producer)."
    )

    try:
        _run_loop(consumer, producer, args)
    finally:
        producer.flush()
        consumer.close()
        producer.close()


def _run_loop(consumer, producer, args) -> None:
    trees: dict[str, anomaly.HalfSpaceTrees] = {}
    last_price: dict[str, float] = {}
    ret_window: dict[str, deque[float]] = {}

    for msg in consumer:
        row = msg.value
        sym = row.get("symbol")
        if not sym:
            continue
        try:
            price = float(row["price"])
            qty = float(row["quantity"])
            trade_ts = parse_ts(row["trade_ts"])
        except (KeyError, TypeError, ValueError):
            continue

        prev = last_price.get(sym)
        last_price[sym] = price
        if prev is None or prev <= 0:
            continue
        ret = math.log(price / prev)
        w = ret_window.setdefault(sym, deque(maxlen=60))
        w.append(ret)
        baseline = statistics.mean(w) if len(w) >= 5 else 0.0
        z = abs(ret - baseline) / (statistics.pstdev(w) + 1e-9) if len(w) >= 5 else 0.0

        if sym not in trees:
            trees[sym] = anomaly.HalfSpaceTrees(n_trees=4, height=4, window_size=100, seed=11)
        hst = trees[sym]
        x = {"r": ret, "lq": math.log1p(qty)}
        score = float(hst.score_one(x))
        hst.learn_one(x)

        is_anom = score >= args.threshold or z >= 4.0
        feat = {
            "ret": ret,
            "rolling_z": z,
            "hst_score": score,
            "qty": qty,
        }
        out = {
            "event_id": str(uuid4()),
            "symbol": sym,
            "event_ts": trade_ts.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "anomaly_score": max(score, min(z / 5.0, 1.0)),
            "anomaly_type": "HST" if score >= args.threshold else ("ZSCORE" if z >= 4.0 else "NONE"),
            "feature_snapshot": json.dumps(feat),
            "model_version": FEATURE_VERSION,
            "is_above_threshold": bool(is_anom),
            "source_trade": row.get("event_id"),
        }
        if is_anom:
            producer.send(args.out_topic, key=sym.encode(), value=out)


if __name__ == "__main__":
    main()
