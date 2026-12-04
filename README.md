# QueueForge 2.0 — RCDR

**Robust counterfactual task scheduling engine with uncertainty-aware deadline optimization and replay-verifiable decisions.**

![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![SQLite](https://img.shields.io/badge/Database-SQLite-003B57?logo=sqlite&logoColor=white)
![Docker](https://img.shields.io/badge/Container-Docker-2496ED?logo=docker&logoColor=white)
![Status](https://img.shields.io/badge/Status-Research%20Prototype-orange)

[Overview](#overview) · [Architecture](#architecture) · [RCDR](#rcdr-scheduling) · [Benchmarks](#benchmark-results) · [Roadmap](#roadmap)

> **Repository status:** Documentation published; source code, tests and benchmark artifacts are pending upload. The results below describe the locally developed prototype, not a GitHub Actions run.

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

These are synthetic single-slot simulation results, not production throughput measurements. The local prototype passed 19 automated tests; repository CI verification is pending source upload.

## Planned repository structure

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

## Quick start (after source upload)

With Docker Desktop running:

```bash
docker compose up --build --scale worker=3
```

- Dashboard: http://localhost:8000
- API documentation: http://localhost:8000/docs

To reproduce the algorithm demonstration and benchmark after installing the Python development dependencies:

```bash
python -m scripts.demo_rcdr
python -m scripts.benchmark_rcdr
python -m pytest -q
```

## Roadmap

- [x] Local durable queue and worker engine
- [x] Counterfactual scheduler and replayable audit records
- [x] Local reliability tests and synthetic benchmark
- [ ] Publish complete source and enable repository CI
- [ ] Calibrate uncertainty models from historical runtimes
- [ ] Evaluate real workload traces and multi-worker forecasts
- [ ] Add PostgreSQL, authentication and production observability

## Limitations

The prototype uses SQLite for single-host execution. Runtime estimates are client-provided, scheduling forecasts model one execution slot, and authentication is not enabled. The decision guard applies only to tested scenarios, not all possible outcomes. Docker execution and browser interaction remain unverified. Do not deploy this prototype as a public production service without appropriate security and reliability improvements.
