# QueueForge 2.1 | RCDR

**Robust counterfactual task scheduling engine with uncertainty-aware deadline optimization and replay-verifiable decisions.**

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![SQLite](https://img.shields.io/badge/Database-SQLite-003B57?logo=sqlite&logoColor=white)
![Docker](https://img.shields.io/badge/Container-Docker-2496ED?logo=docker&logoColor=white)
![Status](https://img.shields.io/badge/Status-Research%20Prototype-orange)

[Overview](#overview) · [Architecture](#architecture) · [RCDR](#rcdr-scheduling) · [Benchmarks](#benchmark-results) · [Roadmap](#roadmap)

> **Repository status:** Source, dashboard, automated tests and benchmark summaries published. 21 automated tests passed in the local package. [GitHub Actions Tests](https://github.com/punith2625158-afk/queueforge-rcdr/actions/runs/47493884245) passed on `b1095bc`.

## Overview

QueueForge is a local-first asynchronous task orchestration platform designed to demonstrate backend engineering, concurrent processing, fault tolerance and algorithm design. It explores how scheduling decisions can improve deadline completion when task runtimes are uncertain.

### Key capabilities

- Durable job queue with priority scheduling and concurrent workers.
- Transaction-safe job claims and lease-based worker crash recovery.
- Idempotent submissions, exponential retry backoff and dead-letter replay.
- Counterfactual scheduling and replay-verifiable decision records.
- REST API, operational dashboard, Docker Compose and automated tests.

## Architecture

```mermaid
flowchart TD
    A[Client / Dashboard] --> B[FastAPI REST API]
    B --> C[(Durable SQLite Queue)]
    C --> D[RCDR Scheduling Engine]
    D --> W1[Worker 1]
    D --> W2[Worker 2]
    D --> W3[Worker N]
    W1 --> C
    W2 --> C
    W3 --> C
    C --> E[Audit Records and Metrics]
```

## RCDR scheduling

**Robust Counterfactual Deadline Rescue (RCDR)** evaluates alternative dispatch decisions under multiple estimated runtime scenarios. It uses a conservative acceptance rule to avoid predicted deterioration relative to a baseline scheduling decision. Recorded inputs and outcomes support deterministic replay of individual scheduling decisions.

For example, consider an already infeasible long-running task followed by two shorter jobs with achievable deadlines. A conventional earliest-deadline-first policy may miss all three deadlines, while a suitable alternative dispatch order may rescue two.

RCDR is an experimental, project-specific scheduling heuristic. Related techniques exist in scheduling research; novelty and patentability have not been established.

## Benchmark results

The local prototype was evaluated using 150 synthetic workload runs (50 seeds per profile, 80 jobs per run), representing 12,000 synthetic job instances evaluated by each policy.

| Scheduling policy | Overloaded | Loose | Noisy estimates |
|---|---:|---:|---:|
| Priority | 13.88% | 88.08% | 77.75% |
| Earliest deadline first | 5.92% | 92.00% | 77.67% |
| Shortest processing time | **24.18%** | 92.42% | 84.83% |
| Nominal counterfactual | 18.40% | 95.33% | 85.95% |
| RCDR | 18.95% | **95.62%** | **86.58%** |

The metric is the proportion of tasks completed by their soft deadline. RCDR improves on EDF by **8.91 percentage points** under noisy runtime estimates, but shortest-processing-time scheduling outperforms RCDR in the overloaded profile.

These are synthetic single-slot simulation results, not production throughput measurements. The v2.0 local prototype passed 19 automated tests; v2.1 passed 21. Repository CI status is not yet confirmed.

## Repository structure

```text
queueforge-rcdr/
├── queueforge/          # API, scheduler, workers, storage, dashboard
├── scripts/             # Reproducible simulations and benchmarks
├── tests/               # Concurrency and reliability tests
├── .github/workflows/   # Continuous integration
├── Dockerfile
├── compose.yaml
├── requirements.txt
├── requirements-dev.txt
├── rcdr-benchmark.json
├── CHANGELOG.md
└── README.md
```

## Quick start

With Docker Desktop running:

```bash
docker compose up --build --scale worker=3
```

- Dashboard: http://localhost:8000
- API documentation: http://localhost:8000/docs

Install dependencies with `python -m pip install -r requirements-dev.txt`. To reproduce the algorithm demonstration and benchmarks:

```bash
python -m scripts.demo_rcdr
python -m scripts.benchmark_rcdr
python -m pytest -q
```

## Roadmap

- [x] Local durable queue and worker engine
- [x] Counterfactual scheduler and replayable audit records
- [x] Local reliability tests and synthetic benchmark
- [x] Publish complete source and CI configuration
- [ ] Calibrate uncertainty models from historical runtimes
- [ ] Evaluate real workload traces and multi-worker forecasts
- [ ] Add PostgreSQL, authentication and production observability

## Limitations

The prototype uses SQLite for single-host execution. Runtime estimates are client-provided, scheduling forecasts model one execution slot, and shared operator authentication is optional. The decision guard applies only to tested scenarios, not all possible outcomes. Docker execution and browser interaction remain unverified. Do not deploy this prototype as a public production service without appropriate security and reliability improvements.

## Experimental v2.1: multi-worker rescue certificates

`queueforge.multiworker.choose_multi` forecasts a ready-job window using multiple estimated worker availability times. An alternative must preserve or increase the weighted on-time score of EDF in every enumerated runtime scenario and preserve every priority-3-or-higher job that EDF would finish on time in each scenario. `verify_certificate` deterministically recomputes the certificate, including per-scenario job sets. This verifies consistency and the finite-scenario inequalities, not authenticity, cryptographic integrity, or real-world deadlines. Running workers' estimated completion times and the ready window are fixed in each forecast. Future arrivals and real runtime deviations may invalidate predictions. The live queue continues using the original single-slot policy; this extension is an independent research simulator, not deployed dispatch logic.

Run `python -m scripts.benchmark_multi` to generate detailed `multiworker-benchmark.json` records. Aggregate measured results are included in `multiworker-benchmark-summary.json`. In 90 synthetic workloads with 100 jobs each and three workers, the multi-worker policy produced 8,074 replay-verified dispatch certificates.

| Workload | EDF | Single-slot RCDR | Multi-slot RCDR | SPT |
|---|---:|---:|---:|---:|
| Tight | 11.77% | 22.30% | 21.50% | 51.60% |
| Loose | 93.50% | 95.83% | 96.57% | 92.10% |
| Noisy | 82.37% | 88.07% | 88.67% | 85.97% |

Weighted realized completion declined relative to single-slot RCDR in all three profiles. The protected-priority guarantee applies to modeled forecasts only. 21 automated tests passed locally.

Related research includes [robust parallel-machine scheduling with dominance rules](https://www.sciencedirect.com/science/article/abs/pii/S0305054811002802) and [distributionally robust parallel-machine scheduling](https://www.sciencedirect.com/science/article/pii/S030505482400248X). No novelty or patentability is claimed.

### Run without Docker

```bash
python -m pip install -r requirements-dev.txt
python -m uvicorn queueforge.api:create_app --factory --host 127.0.0.1 --port 8000
```

In a second terminal, run `python -m queueforge.worker`. Open http://127.0.0.1:8000/ and http://127.0.0.1:8000/docs. The default database is `data/queueforge.db`; all processes must share the same path. The system uses at-least-once execution, not exactly-once side effects. Keep the unauthenticated console local.

## v2.1.1 reliability patch

Store submissions now validate task payloads, priority, retry limits, finite timestamps and nonblank idempotency keys even when called directly. Worker claims and heartbeats reject nonpositive or nonfinite leases; pagination rejects nonfinite cursor timestamps; malformed decision records no longer crash the single-slot verifier. Seven new regression cases bring the local test count to 28. Earlier benchmark records are historical and have not been rerun for this patch. The local-only deployment and at-least-once side-effect limitations remain.

## Operator authentication

Set the process environment variable `QUEUEFORGE_API_TOKEN` to a random token before starting the API (or Docker Compose). Generate one locally with `python -c "import secrets; print(secrets.token_urlsafe(32))"`. Do not commit or share it. The token must contain at least 32 non-whitespace ASCII characters; an explicitly empty or invalid token prevents startup. Use the dashboard's operator token field or the HTTP Authorization: Bearer header for every /api/ operation. The dashboard keeps the token only in page memory. Health and static documentation remain public; API calls without the configured token receive 401. Leaving the environment variable unset retains unauthenticated local development mode. This is a shared operator credential, not user-specific identity, authorization, rate limiting or a production security boundary. Keep the listener on loopback; remote deployment would additionally require HTTPS and a reviewed access-control design.

Run `python -m pytest -q` and check the latest CI run for regression results.
