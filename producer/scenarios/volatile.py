from __future__ import annotations

from .base import ScenarioParams, default_symbols


def params() -> ScenarioParams:
    return ScenarioParams(
        mode="volatile_market",
        symbols=default_symbols(40),
        duration_sec=600.0,
        trade_interval_ms=(40, 200),
        quote_interval_ms=(8, 60),
        instrument_every_sec=60.0,
        duplicate_rate=0.01,
        invalid_rate=0.003,
        late_skew_sec=(0, 4),
        price_jump_prob=0.12,
        volume_burst_prob=0.15,
    )
