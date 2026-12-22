# NYC Yellow Taxi (October 2026) — Dataset Documentation

## 1. Source & Provenance
- **Publisher:** New York City Taxi and Limousine Commission (TLC)
- **Official Page:** https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Dataset Month:** October 2026 (`yellow_tripdata_2026-10.parquet`)
- **Role in BD-06:** Additional **real-world validation** dataset complementing (not replacing) the existing synthetic Zipf and DuckDB TPC-DS (`SF=0.01`, `SF=0.1`) experiments.

## 2. File Information
| File | Path | Size (Bytes) | Records |
|---|---|---:|---:|
| Yellow Taxi Trip Data (Oct 2026) | `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` | `75,037,842` | `4,366,094` |
| Taxi Zone Lookup | `data/real_world/nyc_taxi/taxi_zone_lookup.csv` | `12,331` | `265` |

## 3. Primary Heavy-Key Columns
- **`PULocationID` (`int32`):** TLC Taxi Zone where the taximeter was engaged. Natural `GROUP BY` / join key (e.g., trip counts or revenue by pickup zone, joined with `taxi_zone_lookup.csv`).
- **`DOLocationID` (`int32`):** TLC Taxi Zone where the taximeter was disengaged. Complementary spatial key capturing destination concentration.

Both keys are ideal for real-world heavy-key evaluation because Manhattan cores and airports (JFK, LaGuardia) generate disproportionately high trip volumes compared to outer-borough zones, producing realistic skew without synthetic injection.

## 4. Schema
See `results/real_world/nyc_taxi/dataset_validation.json` and [reports/NYC_TAXI_DATASET_VALIDATION.md](../reports/NYC_TAXI_DATASET_VALIDATION.md) for all 21 columns and Arrow types.

## 5. Known Limitations
1. **Low cardinality (`260` distinct valid zones):** Compared to synthetic `C = 5,000–10,000`, `260` zones easily fit inside a `k=1024` reservoir. This tests precision/recall and adaptive salting under **low-cardinality, high-volume, real-world skew** rather than high-cardinality tail stress.
2. **Moderate concentration vs. extreme Zipf:** Top-1 key holds `4.65%` (`PU`) / `4.18%` (`DO`) of trips, unlike synthetic Zipf `s=2.0` where a single key can dominate `>50%`.
3. **Timestamp outliers:** `tpep_pickup_datetime` spans `2009-01-01` to `2026-11-06` due to TLC clock/logging outliers.
4. **No `mmh3` in Windows Python `3.12`:** The experiment gracefully uses Python's fallback hash inside `CountMinSketch` and `HyperLogLog` (documented in `sketch_prediction_results.json` with `"mmh3_available": false`).
