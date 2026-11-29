# BD-06: Sketch-Based Heavy-Key Prediction Before the Shuffle

## Overview

A Big Data research capstone project that designs a **lightweight streaming sketch**
(Count-Min Sketch + HyperLogLog + Reservoir Sampling) collected during Spark's scan
stage to **predict heavy join and group-by keys** before the shuffle.

The predictor provides a per-key **confidence score** and aims to add **< 5% scan
overhead**. Predicted heavy keys are then **salted** to redistribute skew across
partitions, reducing shuffle imbalance and stage time.

## Scope

| In Scope | Out of Scope |
|----------|--------------|
| CMS + HLL + Reservoir sketch prototype (Python) | Production Spark plugin deployment |
| Zipf-skewed TPC-DS key generation | Full TPC-DS benchmark (99 queries) |
| Precision / recall / top-k overlap metrics | GPU-accelerated sketches |
| Scan-overhead measurement (< 5% target) | Distributed sketch merging (future) |
| Salting-based skew mitigation | Alternative skew-handling (broadcast join) |
| Comparison: Default Spark, AQE, BPAG-style, Ours | Real production workloads |

## Architecture

```
┌───────────────────────────────────────────────────────────────┐
│                     Scan Stage                                │
│  ┌─────────────┐  ┌─────────────┐  ┌──────────────────────┐  │
│  │ Count-Min   │  │ HyperLogLog │  │ Reservoir Sampling   │  │
│  │ Sketch      │  │ (cardinality│  │ (representative keys)│  │
│  │ (frequency) │  │  estimate)  │  │                      │  │
│  └──────┬──────┘  └──────┬──────┘  └──────────┬───────────┘  │
│         └────────────────┼─────────────────────┘              │
│                          ▼                                    │
│              ┌───────────────────────┐                        │
│              │  Heavy-Key Predictor  │                        │
│              │  (threshold + score)  │                        │
│              └───────────┬───────────┘                        │
└──────────────────────────┼────────────────────────────────────┘
                           ▼
              ┌───────────────────────┐
              │  Salting Strategy     │
              │  (redistribute keys) │
              └───────────┬───────────┘
                           ▼
              ┌───────────────────────┐
              │  Shuffle / Join /     │
              │  Group-By Stage       │
              └───────────────────────┘
```

## Project Status

> **Phase 0 — Project Foundation** ✅  
> Directory structure, documentation, and Python prototype skeleton created.  
> No experimental results yet. No Spark integration yet.

## Setup (Python Prototype)

### Prerequisites

- Python 3.10+
- pip

### Install

```powershell
cd D:\BD06_HeavyKey_Prediction
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Run Tests

```powershell
pytest tests/ -v
```

### Project Structure

```
BD06_HeavyKey_Prediction/
├── README.md
├── requirements.txt
├── .gitignore
├── docs/
│   ├── project_plan.md          # Milestones and timeline
│   ├── methodology.md           # Technical methodology
│   ├── experiment_plan.md       # Controlled experiment design
│   └── base_paper_notes.md      # Template for literature notes
├── src/
│   └── python/
│       ├── __init__.py
│       ├── sketches/
│       │   ├── __init__.py
│       │   ├── count_min_sketch.py
│       │   ├── hyperloglog.py
│       │   └── reservoir_sampler.py
│       ├── predictor/
│       │   ├── __init__.py
│       │   └── heavy_key_predictor.py
│       ├── salting/
│       │   ├── __init__.py
│       │   └── salting_strategy.py
│       ├── data_gen/
│       │   ├── __init__.py
│       │   └── zipf_generator.py
│       └── evaluation/
│           ├── __init__.py
│           └── metrics.py
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   ├── test_count_min_sketch.py
│   ├── test_hyperloglog.py
│   ├── test_reservoir_sampler.py
│   ├── test_heavy_key_predictor.py
│   └── test_zipf_generator.py
├── experiments/
│   ├── configs/
│   │   └── default_config.yaml
│   ├── results/
│   └── scripts/
├── data/
│   ├── raw/
│   ├── generated/
│   └── processed/
└── outputs/
    ├── graphs/
    ├── reports/
    └── tables/
```

## Roadmap

See [docs/project_plan.md](docs/project_plan.md) for detailed milestones.

1. **Phase 0** — Project foundation (documentation, skeleton) ← _current_
2. **Phase 1** — Pure-Python sketch implementations + unit tests
3. **Phase 2** — Zipf data generator + heavy-key predictor + evaluation metrics
4. **Phase 3** — Salting strategy + end-to-end Python pipeline
5. **Phase 4** — Spark integration (scan-stage sketch, shuffle measurement)
6. **Phase 5** — Full experiment runs + analysis + report

## Baselines

| # | Method | Description |
|---|--------|-------------|
| B1 | Default Spark | No skew handling |
| B2 | Spark AQE Skew Join | Adaptive Query Execution built-in skew detection |
| B3 | BPAG-style | Pre-aggregation / partitioning heuristic baseline |
| B4 | **Ours** | Sketch-based heavy-key predictor + salting |

## License

Academic capstone project — not for redistribution.

