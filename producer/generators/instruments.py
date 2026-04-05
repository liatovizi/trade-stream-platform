"""Occasional reference updates."""

from __future__ import annotations

import random
import uuid
from datetime import UTC, datetime
from typing import Any


def make_instrument(
    symbol: str,
    *,
    updated_ts: datetime | None = None,
) -> dict[str, Any]:
    now = datetime.now(tz=UTC)
    sectors = ["TECH", "FIN", "HC", "IND", "CD"]
    return {
        "event_id": str(uuid.uuid4()),
        "symbol": symbol,
        "updated_ts": (updated_ts or now).isoformat().replace("+00:00", "Z"),
        "currency": "USD",
        "lot_size": random.choice([1, 10, 100]),
        "sector": random.choice(sectors),
        "mic": "XNAS",
    }
