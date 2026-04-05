"""
Table-level validations against Iceberg (via Trino), aligned with GX-style layers.

Run after data exists:
  python -m gx.run_validations --trino-host localhost --trino-port 8080

Outputs:
  gx/out/latest_validation.json — pass/fail + row counts
  gx/out/gx_style_report.html — simple HTML summary (pair with full GX Data Docs in CI)
"""
from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import trino.dbapi


@dataclass
class CheckResult:
    name: str
    layer: str
    passed: bool
    detail: str


def run_silver_checks(df: pd.DataFrame) -> list[CheckResult]:
    results: list[CheckResult] = []
    if df.empty:
        results.append(CheckResult("silver.non_empty", "silver", False, "no rows"))
        return results
    results.append(CheckResult("silver.non_empty", "silver", True, f"rows={len(df)}"))
    bad_price = (df["price"] <= 0).sum()
    results.append(
        CheckResult(
            "silver.price_positive",
            "silver",
            bad_price == 0,
            f"non_positive_price_rows={int(bad_price)}",
        )
    )
    bad_qty = (df["quantity"] <= 0).sum()
    results.append(
        CheckResult(
            "silver.quantity_positive",
            "silver",
            bad_qty == 0,
            f"non_positive_qty_rows={int(bad_qty)}",
        )
    )
    if {"notional", "price", "quantity"}.issubset(df.columns):
        exp = df["notional"] - df["price"] * df["quantity"]
        tol = 1e-2
        bad_notional = (exp.abs() > tol).sum()
        results.append(
            CheckResult(
                "silver.notional_matches",
                "silver",
                bad_notional == 0,
                f"mismatch_rows={int(bad_notional)}",
            )
        )
    dup = df["event_id"].duplicated().sum()
    results.append(
        CheckResult(
            "silver.event_id_unique_batch",
            "silver",
            dup == 0,
            f"duplicate_event_id_rows={int(dup)}",
        )
    )
    if "event_lag_ms" in df.columns:
        bad_lag = (df["event_lag_ms"] < 0).sum()
        results.append(
            CheckResult(
                "silver.event_lag_non_negative",
                "silver",
                bad_lag == 0,
                f"negative_lag_rows={int(bad_lag)}",
            )
        )
    return results


def run_gold_ohlcv_checks(df: pd.DataFrame) -> list[CheckResult]:
    results: list[CheckResult] = []
    if df.empty:
        results.append(CheckResult("gold.ohlcv.non_empty", "gold", False, "no rows"))
        return results
    o = df["open_price"]
    h = df["high_price"]
    l = df["low_price"]
    c = df["close_price"]
    v = df["volume"]
    ok_bounds = ((l <= o) & (o <= h) & (l <= c) & (c <= h)).all()
    results.append(
        CheckResult("gold.ohlcv.bounds", "gold", bool(ok_bounds), "OHLC ordering"),
    )
    results.append(
        CheckResult(
            "gold.ohlcv.volume_non_negative",
            "gold",
            bool((v >= 0).all()),
            f"negative_volume={(v < 0).sum()}",
        )
    )
    dup = df.duplicated(subset=["symbol", "window_start", "window_end"]).sum()
    results.append(
        CheckResult(
            "gold.ohlcv.window_unique",
            "gold",
            dup == 0,
            f"dup_windows={int(dup)}",
        )
    )
    return results


def run_bronze_checks(df: pd.DataFrame) -> list[CheckResult]:
    results: list[CheckResult] = []
    if df.empty:
        results.append(CheckResult("bronze.non_empty", "bronze", False, "no rows"))
        return results
    parse_ok_rate = float(df["parse_ok"].mean()) if "parse_ok" in df.columns else 1.0
    results.append(
        CheckResult(
            "bronze.parse_ok_rate",
            "bronze",
            parse_ok_rate >= 0.85,
            f"parse_ok_rate={parse_ok_rate:.4f}",
        )
    )
    sym_null = df["symbol"].isna().sum() if "symbol" in df.columns else 0
    ts_null = df["trade_ts"].isna().sum() if "trade_ts" in df.columns else 0
    results.append(
        CheckResult(
            "bronze.required_fields",
            "bronze",
            sym_null == 0 and ts_null == 0,
            f"null_symbol={int(sym_null)} null_trade_ts={int(ts_null)}",
        )
    )
    return results


def _html_report(all_results: list[CheckResult]) -> str:
    rows = "".join(
        f"<tr><td>{r.layer}</td><td>{r.name}</td><td>{'PASS' if r.passed else 'FAIL'}</td><td>{r.detail}</td></tr>"
        for r in all_results
    )
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Validation report</title></head>
<body><h1>Data quality report</h1><p>Generated {datetime.now(tz=UTC).isoformat()}</p>
<table border="1" cellpadding="4"><tr><th>Layer</th><th>Check</th><th>Status</th><th>Detail</th></tr>{rows}</table>
</body></html>"""


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--trino-host", default="localhost")
    p.add_argument("--trino-port", type=int, default=8080)
    p.add_argument("--user", default="gx")
    args = p.parse_args()

    out_dir = Path(__file__).resolve().parent / "out"
    out_dir.mkdir(parents=True, exist_ok=True)

    conn = trino.dbapi.connect(
        host=args.trino_host,
        port=args.trino_port,
        user=args.user,
        catalog="iceberg",
    )
    cur = conn.cursor()
    cur.execute("SELECT * FROM iceberg.silver.trades_clean LIMIT 200000")
    silver_cols = [d[0] for d in cur.description]
    silver = pd.DataFrame(cur.fetchall(), columns=silver_cols)

    cur.execute("SELECT * FROM iceberg.gold.ohlcv_1m LIMIT 200000")
    gold_cols = [d[0] for d in cur.description]
    gold = pd.DataFrame(cur.fetchall(), columns=gold_cols)

    cur.execute("SELECT * FROM iceberg.bronze.trades_raw LIMIT 200000")
    br_cols = [d[0] for d in cur.description]
    bronze = pd.DataFrame(cur.fetchall(), columns=br_cols)

    all_results: list[CheckResult] = []
    all_results.extend(run_bronze_checks(bronze))
    all_results.extend(run_silver_checks(silver))
    all_results.extend(run_gold_ohlcv_checks(gold))

    payload = {
        "generated_at": datetime.now(tz=UTC).isoformat(),
        "results": [asdict(r) for r in all_results],
        "overall_pass": all(r.passed for r in all_results),
    }
    (out_dir / "latest_validation.json").write_text(json.dumps(payload, indent=2))
    (out_dir / "gx_style_report.html").write_text(_html_report(all_results))
    print(json.dumps(payload, indent=2))


if __name__ == "__main__":
    main()
