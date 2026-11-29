# Project Plan — BD-06 Heavy-Key Prediction

## Milestones

### Phase 0: Foundation (Current)
- [x] Create directory structure
- [x] Write README, project plan, methodology, experiment plan
- [x] Create Python module skeleton with `__init__.py` files
- [x] Create pytest structure with `conftest.py`
- [x] Create experiment config (YAML)
- [x] Create `.gitignore` and `requirements.txt`
- [ ] Initial git commit

### Phase 1: Core Sketch Implementations
- [ ] Implement Count-Min Sketch with configurable width/depth
- [ ] Implement HyperLogLog with configurable precision
- [ ] Implement Reservoir Sampling with configurable reservoir size
- [ ] Unit tests achieving ≥ 90% branch coverage for all three sketches
- [ ] Verify error bounds match theoretical guarantees

### Phase 2: Data Generation & Prediction
- [ ] Implement Zipf-distributed key generator (s = 0.5, 1.0, 1.5, 2.0)
- [ ] Implement heavy-key predictor combining CMS + HLL + Reservoir
- [ ] Define confidence-score formula (documented in methodology)
- [ ] Implement evaluation metrics: precision, recall, F1, top-k overlap
- [ ] Integration test: generator → sketches → predictor → metrics

### Phase 3: Salting & End-to-End Python Pipeline
- [ ] Implement salting strategy for predicted heavy keys
- [ ] Build end-to-end pipeline: generate → sketch → predict → salt → evaluate
- [ ] Measure Python-level scan overhead (time per record with/without sketches)
- [ ] Parameter sweep over sketch sizes and thresholds
- [ ] Document results (precision/recall vs. sketch memory)

### Phase 4: Spark Integration
- [ ] Set up Spark 3.5 standalone cluster (WSL or local)
- [ ] Generate TPC-DS tables with Zipf-skewed keys (using dsdgen or custom)
- [ ] Implement scan-stage sketch collection (Spark UDF or accumulator)
- [ ] Implement shuffle-stage salting for predicted heavy keys
- [ ] Implement baselines: Default Spark, AQE skew join, BPAG-style
- [ ] Measure scan overhead (< 5% target), stage time, shuffle bytes

### Phase 5: Experiments & Report
- [ ] Run controlled experiments per `experiment_plan.md`
- [ ] Collect metrics across all Zipf skew levels and baselines
- [ ] Generate comparison tables and graphs
- [ ] Statistical significance tests (if applicable)
- [ ] Write final capstone report

## Dependencies Between Phases

```
Phase 0 ──► Phase 1 ──► Phase 2 ──► Phase 3 ──► Phase 4 ──► Phase 5
                                        │                       ▲
                                        └───────────────────────┘
                                        (Python metrics reused in Spark evaluation)
```

## Risk Register

| Risk | Impact | Mitigation |
|------|--------|------------|
| Sketch memory too large for < 5% overhead | High | Tune CMS width/depth; reduce HLL precision |
| TPC-DS data generation tooling issues | Medium | Fall back to custom Zipf table generator |
| Spark version incompatibility on Windows | Medium | Use WSL Ubuntu for Spark cluster |
| Precision/recall too low for practical use | High | Adjust threshold; try weighted scoring |
| AQE baseline hard to disable cleanly | Low | Use `spark.sql.adaptive.enabled=false` config |

