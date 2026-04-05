"""Synthetic trade ticks: random walk + optional bursts and invalid rows."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any


@dataclass
class TradeGenConfig:
    symbols: list[str]
    base_price: float = 100.0
    volatility: float = 0.002
    drift: float = 0.0
    quantity_mean: float = 200.0
    quantity_std: float = 80.0


def _utc_now() -> datetime:
    return datetime.now(tz=UTC)


def make_trade(
    symbol: str,
    mid: float,
    *,
    trade_ts: datetime | None = None,
    ingest_ts: datetime | None = None,
    quantity: float | None = None,
    price: float | None = None,
    producer_version: str = "1.0",
    schema_version: str = "1",
    trade_condition: str | None = None,
    source_app: str | None = None,
    invalid_negative: bool = False,
    duplicate_of: str | None = None,
) -> dict[str, Any]:
    now = _utc_now()
    trade_ts = trade_ts or now
    ingest_ts = ingest_ts or now
    if quantity is None:
        quantity = max(1.0, random.gauss(200.0, 80.0))
    if price is None:
        price = max(0.01, mid + random.gauss(0, mid * 0.0005))
    if invalid_negative:
        price = -abs(price)
        quantity = -abs(quantity)
    event_id = duplicate_of or str(uuid.uuid4())
    trade_ts_ms = int(trade_ts.timestamp() * 1000)
    ingest_ts_ms = int(ingest_ts.timestamp() * 1000)
    payload: dict[str, Any] = {
        "event_id": event_id,
        "symbol": symbol,
        "trade_ts": trade_ts.isoformat().replace("+00:00", "Z"),
        "ingest_ts": ingest_ts.isoformat().replace("+00:00", "Z"),
        "trade_ts_ms": trade_ts_ms,
        "ingest_ts_ms": ingest_ts_ms,
        "price": round(price, 4),
        "quantity": round(quantity, 4),
        "exchange": "XNAS",
        "trade_type": "REGULAR",
        "producer_version": producer_version,
        "schema_version": schema_version,
    }
    if schema_version == "2" or trade_condition is not None or source_app is not None:
        payload["schema_version"] = "2"
        payload["trade_condition"] = trade_condition or "REGULAR"
        payload["source_app_name"] = source_app or "simulator"
        if source_app:
            payload["source"] = {"app_name": source_app}
    return payload


def step_mid(prev: float, cfg: TradeGenConfig) -> float:
    shock = random.gauss(cfg.drift, cfg.volatility)
    return max(0.01, prev * (1.0 + shock))
