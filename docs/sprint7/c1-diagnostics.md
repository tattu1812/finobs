# Sprint 7: C1 diagnostics

Sprint 7 completes the diagnostic layer around the existing cross-source C1
detector. It can be developed and tested without real Gold data or Docker.
Real Gold/Trino integration is a later hand-off step.

## Local pipeline

```text
synthetic observations or metric-store rows
        -> CrossSourceDetector
        -> residual + robust z-score
        -> BOCPD per (asset, source)
        -> classification + Source Trust Score
        -> diagnostics returned by run_suite/run_once
        -> Prometheus gauges and Grafana C1 dashboard
```

The production path replaces the first input with:

```text
gold.ohlcv_1m -> metrics-collector -> metric_observations.close_price_1m
```

## Diagnostic contract

Each C1 diagnostic contains `asset_std`, `ts`, `classification`,
`attribution`, `confidence`, `market_return_bps`, `dispersion_bps`, and a
`sources` object. Each source entry contains `residual_bps`, `robust_z`,
`change_probability`, `changed`, and `trust_score`.

Classification rules:

- `data_incident`: one or more sources disagree with the cross-source market
  reference; with three sources the strongest source is attributed.
- `market_event`: all available sources move together and dispersion stays
  below the configured threshold.
- `ambiguous`: a two-source comparison cannot identify the bad source safely.
- `normal`: no incident signal.
- `insufficient_data`: fewer than two comparable returns.

Market events are diagnostics by default. `emit_market_events: false` keeps
them out of the `alerts` table so a real market move is not treated as a data
failure. Set it to `true` only for an integration/demo run.

## Local verification

From `C:\finobs`:

```powershell
python -X utf8 -m unittest -q `
  tests.test_bocpd `
  tests.test_detectors_s6 `
  tests.test_detectors_s7 `
  tests.test_detector_runner
```

The tests use deterministic synthetic multi-source prices and cover stable
data, a common market shock, a single-source drift, BOCPD change points,
runner diagnostics, and alert idempotency.

## Later integration checklist

When Gold data is available on another machine:

1. Confirm `gold.ohlcv_1m` contains at least two sources per minute.
2. Confirm `metric_observations` contains `close_price_1m` rows with
   `status = 'ok'`.
3. Start `detector-runner` with `--metrics-port 8002`.
4. Query `finobs_c1_source_trust_score`,
   `finobs_c1_residual_robust_z`, and `finobs_c1_change_probability` in
   Prometheus.
5. Import `dashboards/finobs-c1.json` in Grafana and replay a known market
   move and a single-source drift.
