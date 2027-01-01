# Deriv Range Break research

Research targets: **Range Break 100** and **Range Break 200**, 36 months of historical data, M5 and M15.

## Current stage

The downloader uses Deriv's current documented public WebSocket endpoint first, then legacy public endpoints. It resolves exact instrument names and downloads candle history into CSVs with a coverage and OHLC quality manifest. It fails closed if a requested instrument is missing or ambiguous; it never silently substitutes another market.

## Fixed research protocol

- Chronological split: 60% training / 20% validation / 20% untouched test.
- Risk scenarios: 1%, 2%, and 10% (10% is stress-only, not a recommendation).
- Reward targets: 2R, 3R and 5R.
- Separate reports for each market and timeframe; include spread/slippage, drawdown, expectancy, profit factor and trade count.
- No tuning on the final 20% test segment.

The data download is not a backtest and is not evidence of profitability. Review `data/manifest.json` before strategy evaluation. No missing/ambiguous market will be substituted.

<!-- Run trigger: verify current public endpoint schema -->
