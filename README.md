# Deriv Range Break research

Research targets: **Range Break 100** and **Range Break 200**, 36 months of historical data, M5 and M15.

## Current stage

The downloader now tries Deriv's current documented public WebSocket endpoint first, then legacy public endpoints. It resolves exact instrument names and downloads candle history into CSVs with a coverage and OHLC quality manifest. It fails closed if a requested instrument is missing or ambiguous; it never silently substitutes another market.

The download is not a backtest and is not evidence of profitability. Review `data/manifest.json` for actual date coverage, row counts, gaps and OHLC validity before strategy evaluation.

## Fixed research protocol

- Chronological split: 60% training / 20% validation / 20% untouched test.
- Risk scenarios: 1%, 2%, and 10% (10% is stress-only, not a recommendation).
- Reward targets to compare: 2R, 3R and 5R.
- Report each market and timeframe separately.
- Include realistic spread/slippage assumptions, drawdown, trade count, expectancy, profit factor, and uncertainty/stability checks.
- No parameter tuning on the final 20% test segment.

## Run

GitHub Actions runs the data stage on pushes to `main` that change research files. The workflow uploads the datasets and manifest as a run artifact. The GitHub Actions runner is the execution environment; no local computer is required.

## Important

Deriv may limit historical availability or rename/discontinue symbols. The pipeline records what the API actually returns and stops on missing/ambiguous instruments. A successful download does not establish that the strategy is profitable.

<!-- Research pipeline trigger: 2027-01-01 current-api-endpoint -->
