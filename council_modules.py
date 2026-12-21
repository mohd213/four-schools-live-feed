import numpy as np
import pandas as pd
import yfinance as yf
from datetime import datetime, timezone

EXTRA_MACRO_TICKERS = {
    "US100": "NQ=F",
    "BTC": "BTC-USD",
    "OIL": "CL=F",
    "COPPER": "HG=F",
}


def fetch_extra_macro() -> dict:
    out = {}
    for name, ticker in EXTRA_MACRO_TICKERS.items():
        try:
            hist = yf.Ticker(ticker).history(period="5d", interval="1d", timeout=10)
            if hist is not None and len(hist) >= 2:
                c1 = float(hist["Close"].iloc[-1])
                c0 = float(hist["Close"].iloc[-2])
                pct = ((c1 - c0) / c0) * 100.0 if c0 else 0.0
                out[name] = f"{c1:.2f} ({pct:+.2f}%)"
            else:
                out[name] = "N/A"
        except Exception:
            out[name] = "N/A"
    return out


def calc_cpr_vwap(d1: pd.DataFrame, h1: pd.DataFrame, dec: int) -> tuple[str, str]:
    cpr_str, vwap_str = "N/A", "N/A"
    if d1 is not None and len(d1) >= 2:
        prev = d1.iloc[-2]
        h, l, c = float(prev["high"]), float(prev["low"]), float(prev["close"])
        p = (h + l + c) / 3.0
        bc = (h + l) / 2.0
        tc = (p - bc) + p
        lo, hi = min(bc, tc), max(bc, tc)
        price = float(d1["close"].iloc[-1])
        pos = "Above" if price > hi else ("Below" if price < lo else "Inside")
        cpr_str = f"{pos} [{lo:.{dec}f}–{hi:.{dec}f}]"

    if h1 is not None and len(h1) >= 2:
        sub = h1.tail(48).copy()
        dt = pd.to_datetime(sub["time"])
        today_df = sub[dt.dt.date == dt.dt.date.iloc[-1]]
        if today_df.empty:
            today_df = sub.tail(24)
        tp = (today_df["high"] + today_df["low"] + today_df["close"]) / 3.0
        vol = today_df["tick_volume"] if "tick_volume" in today_df.columns else pd.Series(0, index=today_df.index)
        price = float(today_df["close"].iloc[-1])
        if float(vol.sum()) > 0:
            val = float((tp * vol).sum() / vol.sum())
            lbl = "VWAP"
        else:
            val = float(tp.mean())
            lbl = "TWAP"
        pos = "Above" if price >= val else "Below"
        vwap_str = f"{pos} {lbl} ({val:.{dec}f})"
    return cpr_str, vwap_str


def calc_quarters(asset: str, price: float) -> str:
    if asset == "GOLD" or price > 1000:
        step, hes, d = 25.0, 5.0, 2
    elif "JPY" in asset or asset == "SILVER" or price > 10:
        step, hes, d = 0.25, 0.05, 3 if "JPY" in asset else 2
    else:
        step, hes, d = 0.0025, 0.0005, 4
    q = round(price / step) * step
    diff = price - q
    zone = "Hesitation" if abs(diff) <= hes else ("Overshoot" if diff > 0 else "Undershoot")
    return f"Q={q:.{d}f} ({zone} {diff:+.{d}f})"


def detect_pa(df: pd.DataFrame) -> str:
    if df is None or len(df) < 3:
        return "Normal"
    c2, c1 = df.iloc[-3], df.iloc[-2]  # آخر شمعتين مغلقتين
    o1, h1, l1, cl1 = float(c1["open"]), float(c1["high"]), float(c1["low"]), float(c1["close"])
    o2, h2, l2, cl2 = float(c2["open"]), float(c2["high"]), float(c2["low"]), float(c2["close"])
    rng = max(h1 - l1, 1e-9)
    body = abs(cl1 - o1)
    up_w, dn_w = h1 - max(o1, cl1), min(o1, cl1) - l1

    tags = []
    if h1 <= h2 and l1 >= l2:
        tags.append("InsideBar")
    if body / rng <= 0.15:
        tags.append("Doji")
    if dn_w >= 2 * body and (dn_w / rng) >= 0.55:
        tags.append("BullPin")
    elif up_w >= 2 * body and (up_w / rng) >= 0.55:
        tags.append("BearPin")
    if cl1 > o1 and cl2 < o2 and cl1 >= o2 and o1 <= cl2:
        tags.append("BullEngulf")
    elif cl1 < o1 and cl2 > o2 and cl1 <= o2 and o1 >= cl2:
        tags.append("BearEngulf")
    return "+".join(tags) if tags else "Normal"


def detect_stage(d1: pd.DataFrame) -> str:
    if d1 is None or len(d1) < 40:
        return "N/A"
    sma30 = d1["close"].astype(float).rolling(30).mean()
    price = float(d1["close"].iloc[-1])
    ma_now, ma_prev = float(sma30.iloc[-1]), float(sma30.iloc[-6])
    slope = ((ma_now - ma_prev) / ma_prev * 100.0) if ma_prev else 0.0
    if price > ma_now and slope > 0.15:
        return "Stage 2 (Up)"
    if price < ma_now and slope < -0.15:
        return "Stage 4 (Down)"
    return "Stage 1 (Base)" if slope >= 0 else "Stage 3 (Top)"


def calc_seasonality(mn1: pd.DataFrame, now_utc: datetime) -> str:
    if mn1 is None or len(mn1) < 12:
        return "N/A"
    dt = pd.to_datetime(mn1["time"])
    mdf = mn1[dt.dt.month == now_utc.month]
    if len(mdf) > 1:
        mdf = mdf.iloc[:-1].tail(10)  # آخر 10 سنوات مكتملة لنفس الشهر
    if mdf.empty:
        return "N/A"
    bull_pct = (mdf["close"] > mdf["open"]).mean() * 100.0
    bias = "Bullish" if bull_pct >= 60 else ("Bearish" if bull_pct <= 40 else "Neutral")
    return f"{bias} ({bull_pct:.1f}%)"


def build_council_section(collected: dict, assets: tuple, decimals_map: dict, now_utc: datetime) -> list[str]:
    macro = fetch_extra_macro()
    lines = [
        "",
        "## 12. Council Extended Metrics (Extra Macro, CPR/VWAP, Quarters, PA, Stage, Seasonality & ATRx Risk)",
        "- **Extra Macro:** " + " | ".join(f"{k}: `{v}`" for k, v in macro.items()),
        "| Asset | Seasonality | ATRx (Risk Cap) | Daily CPR | VWAP/TWAP | Quarters Theory | PA (D1 / H4) | Weinstein Stage |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for a in assets:
        tfs = collected.get(a, {})
        d1, h4, h1, mn1 = tfs.get("D1"), tfs.get("H4"), tfs.get("H1"), tfs.get("MN1")
        if d1 is None or d1.empty:
            continue
        dec = decimals_map.get(a, 4)
        price = float(d1["close"].iloc[-1])

        cpr_s, vwap_s = calc_cpr_vwap(d1, h1, dec)
        q_s = calc_quarters(a, price)
        pa_s = f"{detect_pa(d1)} / {detect_pa(h4)}"
        stg_s = detect_stage(d1)
        seas_s = calc_seasonality(mn1, now_utc)

        tr = pd.concat([
            d1["high"] - d1["low"],
            (d1["high"] - d1["close"].shift(1)).abs(),
            (d1["low"] - d1["close"].shift(1)).abs(),
        ], axis=1).max(axis=1)
        atr14 = tr.rolling(14).mean()
        atrx = float(tr.iloc[-1] / atr14.iloc[-1]) if (len(atr14) >= 15 and float(atr14.iloc[-1]) > 0) else 1.0
        cap = "⚠️50%" if atrx >= 1.25 else "🟢100%"

        lines.append(
            f"| **{a}** | {seas_s} | {atrx:.2f} ({cap}) | {cpr_s} | {vwap_s} | {q_s} | {pa_s} | {stg_s} |"
        )
    return lines
