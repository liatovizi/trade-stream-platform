"""BBO quotes around a mid price with variable spread."""

from __future__ import annotations

import random
import uuid
from datetime import UTC, datetime
from typing import Any


def make_quote(
    symbol: str,
    mid: float,
    *,
    quote_ts: datetime | None = None,
    spread_bps_mean: float = 3.0,
    spread_bps_std: float = 1.5,
) -> dict[str, Any]:
    now = datetime.now(tz=UTC)
    quote_ts = quote_ts or now
    spread_bps = max(0.1, random.gauss(spread_bps_mean, spread_bps_std))
    half = mid * spread_bps / 10_000 / 2
    bid = round(mid - half, 4)
    ask = round(mid + half, 4)
    return {
        "event_id": str(uuid.uuid4()),
        "symbol": symbol,
        "quote_ts": quote_ts.isoformat().replace("+00:00", "Z"),
        "bid": bid,
        "ask": ask,
        "bid_size": round(max(1, random.gauss(500, 150)), 2),
        "ask_size": round(max(1, random.gauss(500, 150)), 2),
        "exchange": "XNAS",
    }
