# Changelog

## 2.1.1
- Validate direct store submissions, idempotency keys, worker leases and API cursors.
- Handle malformed scheduler verification inputs.
- Add seven regression cases; preserve historical benchmark results.


## 2.1

- Added experimental multi-worker scenario forecasts and replay-verifiable rescue certificates.
- Added paired three-worker benchmark and two tests, for 21 total local tests.
- Published queue implementation, dashboard, Docker setup and reproducible benchmark scripts.

## 2.0

- Added robust counterfactual deadline scheduling, scenario comparison and replayable decision records.
- Added comparative synthetic benchmarks and deterministic rescue demo.
- Expanded scheduler and reliability tests.

## 1.0

- Added durable SQLite job queue, FastAPI endpoints, concurrent workers and operational dashboard.
- Added retries, lease recovery, idempotency, cancellation and dead-letter replay.
