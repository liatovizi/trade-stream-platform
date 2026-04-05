from __future__ import annotations

from .base import ScenarioParams, default_symbols


def params() -> ScenarioParams:
    return ScenarioParams(
        mode="normal_market",
        symbols=default_symbols(30),
        duration_sec=600.0,
        trade_interval_ms=(50, 300),
        quote_interval_ms=(10, 100),
        instrument_every_sec=45.0,
        duplicate_rate=0.01,
        invalid_rate=0.005,
        late_skew_sec=(0, 2),
        price_jump_prob=0.02,
        volume_burst_prob=0.02,
    )
