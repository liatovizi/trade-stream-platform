"""
Simulated market data producer: trades, quotes, instruments.ref with scenario modes.

Run (~10 minutes of traffic):
  cd trade-stream-platform && python3 -m pip install -e . && python3 -m producer.main --bootstrap localhost:9094 --mode normal_market

From Docker host use EXTERNAL listener port 9094. From inside compose use kafka:9092.
"""

from __future__ import annotations

import argparse
import json
import random
import threading
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from kafka import KafkaProducer

from producer.generators.instruments import make_instrument
from producer.generators.quotes import make_quote
from producer.generators.trades import make_trade, step_mid
from producer.scenarios import base as scenario_base
from producer.scenarios.late_storm import params as late_params
from producer.scenarios.normal import params as normal_params
from producer.scenarios.opening_auction import params as opening_params
from producer.scenarios.schema_v2_rollout import params as schema_v2_params
from producer.scenarios.volatile import params as volatile_params


def load_scenario(mode: str) -> scenario_base.ScenarioParams:
    mapping = {
        "normal_market": normal_params,
        "volatile_market": volatile_params,
        "opening_auction": opening_params,
        "late_event_storm": late_params,
        "schema_v2_rollout": schema_v2_params,
    }
    if mode not in mapping:
        raise SystemExit(f"Unknown mode {mode}. Choose from {list(mapping)}")
    return mapping[mode]()


def _send(producer: KafkaProducer, topic: str, key: str | None, value: dict[str, Any]) -> None:
    producer.send(topic, key=key.encode() if key else None, value=json.dumps(value).encode("utf-8"))


def run(args: argparse.Namespace) -> None:
    sp = load_scenario(args.mode)
    cfg = scenario_base.trade_gen_config_for_mode(sp.mode, sp.symbols)
    mids: dict[str, float] = {s: cfg.base_price + random.random() * 20 for s in sp.symbols}
    last_trade_id: dict[str, str] = {}
    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",
        linger_ms=5,
        value_serializer=None,
        key_serializer=None,
    )

    stop_at = time.monotonic() + sp.duration_sec
    start_wall = datetime.now(tz=UTC)
    print(f"Starting producer mode={sp.mode} for {sp.duration_sec}s → {args.bootstrap}")

    def quote_loop() -> None:
        while time.monotonic() < stop_at:
            time.sleep(random.uniform(sp.quote_interval_ms[0], sp.quote_interval_ms[1]) / 1000.0)
            sym = random.choice(sp.symbols)
            q = make_quote(sym, mids[sym], spread_bps_mean=4.0 if sp.mode != "volatile_market" else 8.0)
            _send(producer, args.topic_quotes, sym, q)

    def instrument_loop() -> None:
        while time.monotonic() < stop_at:
            time.sleep(sp.instrument_every_sec)
            sym = random.choice(sp.symbols)
            _send(producer, args.topic_instruments, sym, make_instrument(sym))

    threading.Thread(target=quote_loop, daemon=True).start()
    threading.Thread(target=instrument_loop, daemon=True).start()

    trades_emitted = 0
    while time.monotonic() < stop_at:
        elapsed = time.monotonic() - (stop_at - sp.duration_sec)
        # Opening auction: sparse prints early, then surge
        if sp.mode == "opening_auction":
            if elapsed < 120:
                time.sleep(random.uniform(200, 800) / 1000.0)
            else:
                time.sleep(random.uniform(30, 120) / 1000.0)
        else:
            time.sleep(random.uniform(sp.trade_interval_ms[0], sp.trade_interval_ms[1]) / 1000.0)

        sym = random.choice(sp.symbols)
        mids[sym] = step_mid(mids[sym], cfg)

        trade_ts = datetime.now(tz=UTC)
        ingest_ts = trade_ts
        low, high = sp.late_skew_sec
        if high > 0 and random.random() < (0.35 if sp.mode == "late_event_storm" else 0.08):
            skew = random.randint(low, high)
            trade_ts = trade_ts - timedelta(seconds=skew)

        invalid = random.random() < sp.invalid_rate
        duplicate = random.random() < sp.duplicate_rate and sym in last_trade_id
        price = None
        quantity = None
        if random.random() < sp.price_jump_prob:
            price = mids[sym] * random.uniform(1.03, 1.12)
        if random.random() < sp.volume_burst_prob:
            quantity = random.uniform(2000, 8000)

        dup_id = last_trade_id[sym] if duplicate else None
        schema_v2 = sp.mode == "schema_v2_rollout" or (
            sp.mode != "schema_v2_rollout" and random.random() < 0.15
        )
        payload = make_trade(
            sym,
            mids[sym],
            trade_ts=trade_ts,
            ingest_ts=ingest_ts,
            quantity=quantity,
            price=price,
            producer_version="1.0",
            schema_version="2" if schema_v2 else "1",
            trade_condition="REGULAR" if schema_v2 else None,
            source_app="simulator" if schema_v2 else None,
            invalid_negative=invalid,
            duplicate_of=dup_id,
        )
        if duplicate and dup_id:
            payload["ingest_ts"] = datetime.now(tz=UTC).isoformat().replace("+00:00", "Z")

        _send(producer, args.topic_trades, sym, payload)
        if not duplicate:
            last_trade_id[sym] = payload["event_id"]
        trades_emitted += 1

        if trades_emitted % 500 == 0:
            print(f"trades emitted: {trades_emitted}")

    producer.flush()
    producer.close()
    print(f"Done. trades={trades_emitted}, wall_s={(datetime.now(tz=UTC) - start_wall).total_seconds():.1f}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9094", help="Kafka bootstrap servers")
    p.add_argument("--mode", default="normal_market")
    p.add_argument("--topic-trades", default="trades.raw")
    p.add_argument("--topic-quotes", default="quotes.raw")
    p.add_argument("--topic-instruments", default="instruments.ref")
    args = p.parse_args()
    run(args)


if __name__ == "__main__":
    main()
