#!/usr/bin/env python3
"""Download and audit 36 months of Deriv candles for Range Break 100/200.

This stage deliberately stops before strategy performance claims. It first proves
which Deriv symbols exist and what historical candle coverage the API returns.
"""
from __future__ import annotations
import json, os, re, sys, time
from datetime import datetime, timezone
from pathlib import Path
import websocket
import pandas as pd

APP_ID = os.getenv("DERIV_APP_ID", "1089")
WS_URL = f"wss://ws.derivws.com/websockets/v3?app_id={APP_ID}"
OUT = Path("data")
MONTHS = 36
GRANULARITIES = {"M5": 300, "M15": 900}
TARGETS = ("Range Break 100", "Range Break 200")

class Deriv:
    def __init__(self):
        self.ws = websocket.create_connection(WS_URL, timeout=30)
        self.req_id = 0

    def request(self, payload):
        self.req_id += 1
        payload["req_id"] = self.req_id
        self.ws.send(json.dumps(payload))
        deadline = time.time() + 45
        while time.time() < deadline:
            msg = json.loads(self.ws.recv())
            if msg.get("req_id") == self.req_id:
                if "error" in msg:
                    raise RuntimeError(msg["error"].get("message", str(msg["error"])))
                return msg
        raise TimeoutError(f"Deriv request timed out: {payload.get('active_symbols') or payload.get('ticks_history')}")

    def close(self):
        self.ws.close()

def norm(s):
    return re.sub(r"[^a-z0-9]+", "", s.lower())

def resolve_symbols(api):
    rows = api.request({"active_symbols": "brief", "product_type": "basic"})["active_symbols"]
    resolved = {}
    print("Active-symbol lookup:")
    for target in TARGETS:
        key = norm(target)
        matches = [r for r in rows if key in norm(r.get("display_name", "")) or key in norm(r.get("symbol", ""))]
        print(f"  {target}: " + (", ".join(f"{m.get('display_name')} [{m.get('symbol')}]" for m in matches) if matches else "NOT FOUND"))
        if len(matches) == 1:
            resolved[target] = matches[0]["symbol"]
        elif len(matches) > 1:
            exact = [m for m in matches if norm(m.get("display_name", "")) == key]
            if len(exact) == 1:
                resolved[target] = exact[0]["symbol"]
            else:
                raise RuntimeError(f"Ambiguous Deriv symbol for {target}; refusing to guess.")
        else:
            raise RuntimeError(f"Deriv does not currently advertise {target}; no substitute symbol will be used.")
    return resolved

def download_candles(api, symbol, granularity, start_epoch, end_epoch):
    # Deriv's candle history is paged backwards; retain every returned candle.
    chunks, cursor, seen = [], end_epoch, set()
    while cursor > start_epoch:
        msg = api.request({
            "ticks_history": symbol, "end": cursor, "count": 5000,
            "style": "candles", "granularity": granularity
        })
        candles = msg.get("candles", [])
        if not candles:
            break
        fresh = []
        for c in candles:
            epoch = int(c["epoch"])
            if start_epoch <= epoch <= end_epoch and epoch not in seen:
                seen.add(epoch); fresh.append(c)
        if fresh:
            chunks.extend(fresh)
        oldest = min(int(c["epoch"]) for c in candles)
        print(f"    fetched {len(seen):,} unique candles; oldest={datetime.fromtimestamp(oldest, timezone.utc).isoformat()}")
        if oldest <= start_epoch or oldest >= cursor:
            break
        cursor = oldest - 1
        time.sleep(0.15)
    df = pd.DataFrame(chunks)
    if df.empty:
        return df
    df = df.drop_duplicates("epoch").sort_values("epoch")
    for col in ("open", "high", "low", "close"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df["epoch"] = pd.to_numeric(df["epoch"], errors="coerce").astype("int64")
    df["utc_time"] = pd.to_datetime(df["epoch"], unit="s", utc=True)
    return df[["epoch", "utc_time", "open", "high", "low", "close"]]

def main():
    now = int(datetime.now(timezone.utc).timestamp())
    start = int((pd.Timestamp.now(tz="UTC") - pd.DateOffset(months=MONTHS)).timestamp())
    OUT.mkdir(exist_ok=True)
    manifest = {"provider": "Deriv public market-data WebSocket", "retrieved_utc": datetime.now(timezone.utc).isoformat(),
                "requested_months": MONTHS, "requested_start_epoch": start, "requested_end_epoch": now,
                "symbols": {}, "files": [], "status": "incomplete"}
    api = Deriv()
    try:
        symbols = resolve_symbols(api)
        for label, symbol in symbols.items():
            manifest["symbols"][label] = symbol
            for tf, seconds in GRANULARITIES.items():
                print(f"Downloading {label} ({symbol}) {tf}...")
                df = download_candles(api, symbol, seconds, start, now)
                safe = norm(label)
                path = OUT / f"{safe}_{tf.lower()}.csv"
                df.to_csv(path, index=False)
                coverage = {
                    "label": label, "symbol": symbol, "timeframe": tf,
                    "rows": int(len(df)), "file": str(path),
                    "first_utc": df.iloc[0]["utc_time"].isoformat() if len(df) else None,
                    "last_utc": df.iloc[-1]["utc_time"].isoformat() if len(df) else None,
                    "expected_start_utc": datetime.fromtimestamp(start, timezone.utc).isoformat(),
                    "coverage_complete": bool(len(df) and int(df.iloc[0]["epoch"]) <= start + seconds * 2),
                    "duplicate_epochs": int(df["epoch"].duplicated().sum()) if len(df) else 0,
                    "invalid_ohlc_rows": int((df[["open","high","low","close"]].isna().any(axis=1) |
                        (df["high"] < df[["open","close","low"]].max(axis=1)) |
                        (df["low"] > df[["open","close","high"]].min(axis=1))).sum()) if len(df) else 0
                }
                manifest["files"].append(coverage)
                print("    " + json.dumps(coverage))
    finally:
        api.close()
    manifest["status"] = "data_downloaded_needs_audit" if len(manifest["files"]) == 4 else "incomplete"
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(json.dumps(manifest, indent=2))
    if len(manifest["files"]) != 4 or any(not x["rows"] for x in manifest["files"]):
        sys.exit("One or more datasets are missing; no backtest permitted.")
    print("DATA DOWNLOAD COMPLETE. Review manifest coverage and quality before backtesting.")

if __name__ == "__main__":
    main()
