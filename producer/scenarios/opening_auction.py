from __future__ import annotations

from .base import ScenarioParams, default_symbols


def params() -> ScenarioParams:
    return ScenarioParams(
        mode="opening_auction",
        symbols=default_symbols(35),
        duration_sec=600.0,
        trade_interval_ms=(200, 800),
        quote_interval_ms=(20, 150),
        instrument_every_sec=50.0,
        duplicate_rate=0.005,
        invalid_rate=0.002,
        late_skew_sec=(0, 8),
        price_jump_prob=0.08,
        volume_burst_prob=0.03,
    )
