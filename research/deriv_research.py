#!/usr/bin/env python3
"""Download and audit 36 months of Deriv candles for Range Break 100/200."""
from __future__ import annotations
import json, re, sys, time
from datetime import datetime, timezone
from pathlib import Path
import websocket
import pandas as pd

WS_ENDPOINTS = (
    "wss://api.derivws.com/trading/v1/options/ws/public",
    "wss://ws.derivws.com/websockets/v3?app_id=1089",
    "wss://ws.binaryws.com/websockets/v3?app_id=1089",
)
OUT = Path("data")
MONTHS = 36
GRANULARITIES = {"M5": 300, "M15": 900}
TARGETS = ("Range Break 100", "Range Break 200")

class Deriv:
    def __init__(self):
        self.ws = None
        self.req_id = 0
        self.endpoint = None
        self.connect()

    def connect(self):
        errors = []
        for url in WS_ENDPOINTS:
            try:
                print(f"Connecting to {url.split('/')[2]}...", flush=True)
                self.ws = websocket.create_connection(url, timeout=60)
                self.endpoint = url
                print(f"Connected to {url.split('/')[2]}", flush=True)
                return
            except Exception as exc:
                errors.append(f"{url}: {type(exc).__name__}: {exc}")
                print(f"Connection failed: {errors[-1]}", flush=True)
        raise RuntimeError("All documented Deriv endpoints failed: " + " | ".join(errors))

    def reconnect(self):
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass
        self.ws = None
        self.connect()

    def request(self, payload):
        last_error = None
        for attempt in range(8):
            self.req_id += 1
            request = dict(payload, req_id=self.req_id)
            try:
                self.ws.send(json.dumps(request))
                deadline = time.time() + 90
                while time.time() < deadline:
                    msg = json.loads(self.ws.recv())
                    if msg.get("req_id") == self.req_id:
                        if "error" in msg:
                            message = msg["error"].get("message", str(msg["error"]))
                            if "rate limit" in message.lower():
                                wait = min(600, 180 * (attempt + 1))
                                print(f"Deriv rate limit: waiting {wait}s, then reconnecting...", flush=True)
                                time.sleep(wait)
                                self.reconnect()
                                last_error = RuntimeError(message)
                                break
                            raise RuntimeError(message)
                        return msg
                else:
                    last_error = TimeoutError("Deriv request timed out")
                    self.reconnect()
            except websocket.WebSocketConnectionClosedException as exc:
                last_error = exc
                wait = min(120, 15 * (attempt + 1))
                print(f"WebSocket closed; reconnecting in {wait}s...", flush=True)
                time.sleep(wait)
                self.reconnect()
            if last_error and attempt < 7:
                continue
        raise RuntimeError(f"Deriv request failed after reconnect attempts: {last_error}")

    def close(self):
        if self.ws:
            self.ws.close()

def norm(s):
    return re.sub(r"[^a-z0-9]+", "", s.lower())

def resolve_symbols(api):
    response = api.request({"active_symbols": "brief"})
    rows = response.get("active_symbols", [])
    if not rows:
        raise RuntimeError("Deriv returned no active_symbols; response=" + json.dumps(response)[:1500])
    resolved = {}
    print("Active-symbol lookup:")
    for target in TARGETS:
        key = norm(target)
        def label(row):
            return row.get("underlying_symbol_name") or row.get("display_name") or ""
        def symbol(row):
            return row.get("underlying_symbol") or row.get("symbol") or ""
        matches = [r for r in rows if key in norm(label(r)) or key in norm(symbol(r))]
        print(f"  {target}: " + (", ".join(f"{label(m)} [{symbol(m)}]" for m in matches) if matches else "NOT FOUND"))
        if len(matches) == 1:
            resolved[target] = symbol(matches[0])
        elif len(matches) > 1:
            exact = [m for m in matches if norm(label(m)) in (key, key + "index")]
            if len(exact) == 1:
                resolved[target] = symbol(exact[0])
            else:
                raise RuntimeError(f"Ambiguous Deriv symbol for {target}; refusing to guess.")
        else:
            candidates = [r for r in rows if "range" in norm(label(r))]
            print("  Range-related symbols advertised: " + json.dumps(candidates[:30]))
            raise RuntimeError(f"Deriv does not currently advertise exact target {target}; no substitute will be used.")
    return resolved

def download_candles(api, symbol, granularity, start_epoch, end_epoch, checkpoint_path):
    checkpoint_path = Path(checkpoint_path)
    chunks, cursor, seen = [], end_epoch, set()
    if checkpoint_path.exists():
        prior = pd.read_csv(checkpoint_path)
        if not prior.empty:
            chunks = prior.to_dict("records")
            seen = set(int(x) for x in prior["epoch"])
            print(f"    Resuming from {len(seen):,} saved candles", flush=True)
    while cursor > start_epoch:
        try:
            msg = api.request({"ticks_history": symbol, "end": str(cursor), "count": 5000,
                               "style": "candles", "granularity": granularity})
        except RuntimeError:
            raise
        candles = msg.get("candles", [])
        if not candles:
            break
        for c in candles:
            epoch = int(c["epoch"])
            if start_epoch <= epoch <= end_epoch and epoch not in seen:
                seen.add(epoch); chunks.append(c)
        oldest = min(int(c["epoch"]) for c in candles)
        print(f"    fetched {len(seen):,} unique candles; oldest={datetime.fromtimestamp(oldest, timezone.utc).isoformat()}", flush=True)
        if oldest <= start_epoch or oldest >= cursor:
            break
        cursor = oldest - 1
        checkpoint = pd.DataFrame(chunks).drop_duplicates("epoch").sort_values("epoch")
        checkpoint.to_csv(checkpoint_path, index=False)
        time.sleep(2.2)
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
                "symbols": {}, "endpoint": None, "files": [], "status": "incomplete"}
    api = Deriv()
    manifest["endpoint"] = api.endpoint
    try:
        symbols = resolve_symbols(api)
        for label, symbol in symbols.items():
            manifest["symbols"][label] = symbol
            for tf, seconds in GRANULARITIES.items():
                print(f"Downloading {label} ({symbol}) {tf}...", flush=True)
                path = OUT / f"{norm(label)}_{tf.lower()}.csv"
                df = download_candles(api, symbol, seconds, start, now, path)
                df.to_csv(path, index=False)
                coverage = {
                    "label": label, "symbol": symbol, "timeframe": tf, "rows": int(len(df)),
                    "file": str(path),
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
                print("    " + json.dumps(coverage), flush=True)
    finally:
        api.close()
    manifest["status"] = "data_downloaded_needs_audit" if len(manifest["files"]) == 4 else "incomplete"
    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=2))
    print(json.dumps(manifest, indent=2), flush=True)
    if len(manifest["files"]) != 4 or any(not x["rows"] for x in manifest["files"]):
        sys.exit("One or more datasets are missing; no backtest permitted.")
    print("DATA DOWNLOAD COMPLETE. Review manifest coverage and quality before backtesting.")

if __name__ == "__main__":
    main()
