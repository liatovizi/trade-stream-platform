from __future__ import annotations

from .base import ScenarioParams, default_symbols


def params() -> ScenarioParams:
    return ScenarioParams(
        mode="schema_v2_rollout",
        symbols=default_symbols(28),
        duration_sec=600.0,
        trade_interval_ms=(55, 260),
        quote_interval_ms=(12, 90),
        instrument_every_sec=40.0,
        duplicate_rate=0.01,
        invalid_rate=0.004,
        late_skew_sec=(0, 3),
        price_jump_prob=0.04,
        volume_burst_prob=0.04,
    )
