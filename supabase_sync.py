"""
supabase_sync.py — Zero-dependency incremental Supabase client & failover fetcher
Plugs directly into fetch_data.py for 24/5 delta updates without Gmail.
"""
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import pandas as pd

# Twelve Data symbol mapping (optional free failover if Yahoo Finance drops)
TWELVEDATA_MAP = {
    "EURUSD": "EUR/USD", "GBPUSD": "GBP/USD", "USDJPY": "USD/JPY",
    "AUDUSD": "AUD/USD", "USDCAD": "USD/CAD", "USDCHF": "USD/CHF",
    "GOLD": "XAU/USD", "SILVER": "XAG/USD",
    "EURGBP": "EUR/GBP", "EURJPY": "EUR/JPY", "GBPJPY": "GBP/JPY",
    "EURAUD": "EUR/AUD", "AUDJPY": "AUD/JPY", "EURCAD": "EUR/CAD",
    "EURCHF": "EUR/CHF", "GBPAUD": "GBP/AUD", "GBPCAD": "GBP/CAD",
    "GBPCHF": "GBP/CHF", "AUDCAD": "AUD/CAD", "AUDCHF": "AUD/CHF",
    "CADJPY": "CAD/JPY", "CHFJPY": "CHF/JPY", "CADCHF": "CAD/CHF",
    "USDX": "DXY",
}

TWELVEDATA_TF = {
    "M5": "5min", "M15": "15min", "H1": "1h", "H4": "4h",
    "D1": "1day", "W1": "1week", "MN1": "1month",
}

# Delta lookback periods when candles_cache already exists (tiny fast fetches!)
DELTA_YF_PERIOD = {
    "M5": "5d",
    "M15": "5d",
    "H1": "14d",
    "D1": "2mo",
    "W1": "6mo",
    "MN1": "2y",
}


class SupabaseClient:
    def __init__(self, url: str | None = None, service_key: str | None = None):
        self.url = (url or os.environ.get("SUPABASE_URL", "")).rstrip("/")
        self.key = (service_key or os.environ.get("SUPABASE_SERVICE_KEY", "")).strip()
        self.enabled = bool(self.url and self.key)

    def _request(self, method: str, path: str, payload=None, extra_headers: dict | None = None, timeout: int = 20):
        if not self.enabled:
            return None
        full_url = f"{self.url}/rest/v1/{path.lstrip('/')}"
        headers = {
            "apikey": self.key,
            "Content-Type": "application/json",
            "User-Agent": "FourSchools-Feed/2.0",
        }
        # New Supabase sb_secret_/sb_publishable_ keys are opaque (non-JWT) and must use apikey only
        if not self.key.startswith("sb_"):
            headers["Authorization"] = f"Bearer {self.key}"
        if extra_headers:
            headers.update(extra_headers)
        data = json.dumps(payload, default=str).encode("utf-8") if payload is not None else None
        req = urllib.request.Request(full_url, data=data, headers=headers, method=method)
        for attempt in range(3):
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    raw = resp.read().decode("utf-8", errors="ignore")
                    return json.loads(raw) if raw.strip() else []
            except urllib.error.HTTPError as e:
                body = e.read().decode("utf-8", errors="ignore")[:300]
                if e.code >= 500 and attempt < 2:
                    time.sleep(0.8 * (attempt + 1))
                    continue
                raise RuntimeError(f"Supabase HTTP {e.code} on {path}: {body}") from e
            except Exception:
                if attempt < 2:
                    time.sleep(0.8 * (attempt + 1))
                    continue
                raise
        return None

    def select(self, table: str, params: dict) -> list[dict]:
        if not self.enabled:
            return []
        qs = urllib.parse.urlencode(params, safe=",().:*")
        return self._request("GET", f"{table}?{qs}") or []

    def upsert(self, table: str, rows: list[dict], on_conflict: str, batch_size: int = 500) -> int:
        if not self.enabled or not rows:
            return 0
        total = 0
        qs = urllib.parse.urlencode({"on_conflict": on_conflict})
        headers = {"Prefer": "resolution=merge-duplicates,return=minimal"}
        for i in range(0, len(rows), batch_size):
            chunk = rows[i:i + batch_size]
            self._request("POST", f"{table}?{qs}", payload=chunk, extra_headers=headers)
            total += len(chunk)
        return total

    def get_macro_state(self, key: str, max_age_minutes: int) -> dict | None:
        """Returns cached macro/COT payload if fresher than max_age_minutes, else None."""
        if not self.enabled:
            return None
        try:
            rows = self.select("macro_and_cot_state", {"key": f"eq.{key}", "select": "payload,updated_at", "limit": 1})
            if not rows:
                return None
            updated_at = datetime.fromisoformat(rows[0]["updated_at"].replace("Z", "+00:00"))
            age_min = (datetime.now(timezone.utc) - updated_at).total_seconds() / 60.0
            if age_min <= max_age_minutes:
                return rows[0].get("payload")
        except Exception:
            pass
        return None

    def save_macro_state(self, key: str, payload: dict) -> None:
        if not self.enabled:
            return
        self.upsert(
            "macro_and_cot_state",
            [{"key": key, "payload": payload, "updated_at": datetime.now(timezone.utc).isoformat()}],
            on_conflict="key",
        )

    def load_cached_candles(self, symbol: str, tf: str, limit: int = 400) -> pd.DataFrame | None:
        if not self.enabled:
            return None
        try:
            rows = self.select(
                "candles_cache",
                {
                    "symbol": f"eq.{symbol}",
                    "tf": f"eq.{tf}",
                    "select": "bar_time,open,high,low,close,tick_volume",
                    "order": "bar_time.desc",
                    "limit": limit,
                },
            )
            if not rows:
                return None
            df = pd.DataFrame(rows)
            df = df.rename(columns={"bar_time": "time"})
            df["time"] = pd.to_datetime(df["time"], utc=True).dt.tz_localize(None)
            df = df.sort_values("time").reset_index(drop=True)
            return df[["time", "open", "high", "low", "close", "tick_volume"]]
        except Exception:
            return None

    def upsert_candles_delta(self, symbol: str, tf: str, df: pd.DataFrame, max_rows: int = 120) -> int:
        """Upserts only the most recent delta rows to candles_cache."""
        if not self.enabled or df is None or df.empty:
            return 0
        tail_df = df.tail(max_rows).copy()
        now_iso = datetime.now(timezone.utc).isoformat()
        rows = []
        for _, r in tail_df.iterrows():
            ts = pd.to_datetime(r["time"])
            if ts.tzinfo is None:
                ts_iso = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
            else:
                ts_iso = ts.tz_convert("UTC").strftime("%Y-%m-%dT%H:%M:%SZ")
            rows.append({
                "symbol": symbol,
                "tf": tf,
                "bar_time": ts_iso,
                "open": float(r["open"]),
                "high": float(r["high"]),
                "low": float(r["low"]),
                "close": float(r["close"]),
                "tick_volume": int(r.get("tick_volume", 0) or 0),
                "updated_at": now_iso,
            })
        return self.upsert("candles_cache", rows, on_conflict="symbol,tf,bar_time")

    def is_mt5_online(self, max_age_sec: int = 75) -> dict | None:
        """Checks whether MT5 Bridge on user's PC sent a fresh heartbeat."""
        if not self.enabled:
            return None
        try:
            rows = self.select("mt5_live_state", {"select": "*", "order": "updated_at.desc", "limit": 1})
            if not rows:
                return None
            updated_at = datetime.fromisoformat(rows[0]["updated_at"].replace("Z", "+00:00"))
            if (datetime.now(timezone.utc) - updated_at).total_seconds() <= max_age_sec:
                return rows[0]
        except Exception:
            pass
        return None

    def log_watchdog(self, source_name: str, status: str, bars_upserted: int = 0, active_vendor: str = "yfinance", last_error: str | None = None) -> None:
        if not self.enabled:
            return
        now_iso = datetime.now(timezone.utc).isoformat()
        row = {
            "source_name": source_name,
            "status": status,
            "bars_upserted": int(bars_upserted),
            "active_vendor": active_vendor,
            "last_error": last_error,
            "updated_at": now_iso,
        }
        if status == "OK":
            row["last_ok_at"] = now_iso
        try:
            self.upsert("feed_watchdog", [row], on_conflict="source_name")
        except Exception:
            pass


def fetch_twelvedata_failover(asset: str, tf: str, outputsize: int = 80) -> pd.DataFrame | None:
    """Automatic failover fetcher using Twelve Data free API if Yahoo Finance fails."""
    api_key = os.environ.get("TWELVEDATA_API_KEY", "").strip()
    td_sym = TWELVEDATA_MAP.get(asset)
    td_iv = TWELVEDATA_TF.get(tf)
    if not api_key or not td_sym or not td_iv:
        return None
    params = urllib.parse.urlencode({
        "symbol": td_sym,
        "interval": td_iv,
        "outputsize": outputsize,
        "timezone": "UTC",
        "apikey": api_key,
    })
    url = f"https://api.twelvedata.com/time_series?{params}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "FourSchools-Feed/2.0"})
        with urllib.request.urlopen(req, timeout=12) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
        values = data.get("values")
        if not values:
            return None
        df = pd.DataFrame(values)
        df = df.rename(columns={"datetime": "time"})
        df["time"] = pd.to_datetime(df["time"], utc=True).dt.tz_localize(None)
        for col in ("open", "high", "low", "close"):
            df[col] = df[col].astype(float)
        df["tick_volume"] = pd.to_numeric(df.get("volume", 0), errors="coerce").fillna(0).astype("int64")
        df = df.sort_values("time").reset_index(drop=True)
        return df[["time", "open", "high", "low", "close", "tick_volume"]]
    except Exception:
        return None


def merge_candles(cached_df: pd.DataFrame | None, delta_df: pd.DataFrame | None, max_bars: int) -> pd.DataFrame | None:
    """Merges cached history with fresh delta bars without duplicates."""
    if cached_df is None or cached_df.empty:
        return delta_df.tail(max_bars).reset_index(drop=True) if delta_df is not None else None
    if delta_df is None or delta_df.empty:
        return cached_df.tail(max_bars).reset_index(drop=True)
    merged = pd.concat([cached_df, delta_df], ignore_index=True)
    merged["time"] = pd.to_datetime(merged["time"])
    merged = merged.drop_duplicates(subset=["time"], keep="last").sort_values("time")
    return merged.tail(max_bars).reset_index(drop=True)
