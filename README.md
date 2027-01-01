# Deriv Range Break research

Research targets: **Range Break 100** and **Range Break 200**, 36 months of historical data, M5 and M15.

## Current stage

The downloader connects to Deriv's current documented public WebSocket endpoint first, then legacy public endpoints. The current API's active-symbol request uses the documented schema (without the legacy `product_type` parameter). It resolves exact instrument names and downloads candle history into CSVs with a coverage and OHLC quality manifest. It fails closed if a requested instrument is missing or ambiguous; it never silently substitutes another market.

## Fixed research protocol

- Chronological split: 60% training / 20% validation / 20% untouched test.
- Risk scenarios: 1%, 2%, and 10% (10% is stress-only, not a recommendation).
- Reward targets: 2R, 3R and 5R.
- Separate reports for each market and timeframe; include spread/slippage, drawdown, expectancy, profit factor and trade count.
- No tuning on the final 20% test segment.

No strategy profitability claim will be made without verified historical data and untouched out-of-sample results.

<!-- Run trigger: current API symbol discovery schema corrected -->
