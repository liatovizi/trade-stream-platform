"""Shared scenario context."""

from __future__ import annotations

from dataclasses import dataclass

from ..generators.trades import TradeGenConfig


@dataclass
class ScenarioParams:
    mode: str
    symbols: list[str]
    duration_sec: float
    trade_interval_ms: tuple[int, int]
    quote_interval_ms: tuple[int, int]
    instrument_every_sec: float
    duplicate_rate: float
    invalid_rate: float
    late_skew_sec: tuple[int, int]
    price_jump_prob: float
    volume_burst_prob: float


def default_symbols(n: int = 30) -> list[str]:
    tickers = [
        "AAPL",
        "MSFT",
        "GOOG",
        "AMZN",
        "META",
        "NVDA",
        "TSLA",
        "JPM",
        "V",
        "JNJ",
        "WMT",
        "PG",
        "MA",
        "UNH",
        "HD",
        "DIS",
        "BAC",
        "ADBE",
        "NFLX",
        "CRM",
        "XOM",
        "CSCO",
        "PFE",
        "KO",
        "PEP",
        "INTC",
        "COST",
        "TMO",
        "AVGO",
        "ABBV",
    ]
    return tickers[:n]


def trade_gen_config_for_mode(mode: str, symbols: list[str]) -> TradeGenConfig:
    if mode == "volatile_market":
        return TradeGenConfig(symbols=symbols, volatility=0.012, drift=0.0001)
    if mode == "opening_auction":
        return TradeGenConfig(symbols=symbols, volatility=0.006, drift=0.0)
    if mode == "late_event_storm":
        return TradeGenConfig(symbols=symbols, volatility=0.004, drift=0.0)
    if mode == "schema_v2_rollout":
        return TradeGenConfig(symbols=symbols, volatility=0.003, drift=0.0)
    return TradeGenConfig(symbols=symbols, volatility=0.002, drift=0.0)
