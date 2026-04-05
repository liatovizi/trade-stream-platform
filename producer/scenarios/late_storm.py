from __future__ import annotations

from .base import ScenarioParams, default_symbols


def params() -> ScenarioParams:
    return ScenarioParams(
        mode="late_event_storm",
        symbols=default_symbols(25),
        duration_sec=600.0,
        trade_interval_ms=(60, 280),
        quote_interval_ms=(15, 120),
        instrument_every_sec=90.0,
        duplicate_rate=0.02,
        invalid_rate=0.004,
        late_skew_sec=(30, 400),
        price_jump_prob=0.05,
        volume_burst_prob=0.06,
    )
