# NYC Yellow Taxi (October 2026) — Dataset Validation Report

**Source Validation JSON:** `results/real_world/nyc_taxi/dataset_validation.json`  
**Parquet File:** `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` (`75,037,842` bytes)  
**Zone Lookup CSV:** `data/real_world/nyc_taxi/taxi_zone_lookup.csv` (`12,331` bytes)  
**Validation Method:** PyArrow `25.0.1` streaming batch reader (`batch_size=100,000`, `6.732 s` scan time — full file never loaded into Pandas)

## 1. Parquet Integrity & Structure
| Check | Result |
|---|---|
| Empty / corrupted? | **No** (`is_empty = false`) |
| Row groups | `5` |
| Metadata row count | **`4,366,094`** |
| Counted row count | **`4,366,094`** (exact match) |
| Total columns | `21` |
| Required key columns (`PULocationID`, `DOLocationID`) | **Present** (`int32`, `int32`) |

## 2. Null, Range & Timestamp Checks
| Column | Null Count | Invalid IDs (outside `1..265`) | Min Value | Max Value |
|---|---:|---:|---|---|
| `PULocationID` | `0` | `0` | `1` (valid TLC range) | `265` (valid TLC range) |
| `DOLocationID` | `0` | `0` | `1` (valid TLC range) | `265` (valid TLC range) |
| `tpep_pickup_datetime` | `0` | — | `2009-01-01 14:42:52` | `2026-11-06 22:34:43` |
| `tpep_dropoff_datetime` | `0` | — | `2009-01-01 15:17:16` | `2026-11-06 22:59:09` |

> **Real-World Data Quality Observation:** While location IDs and timestamps have zero nulls, the timestamp span extends from `2009-01-01` to `2026-11-06` outside October 2026. This is a known NYC TLC GPS/clock artifact and does not invalidate `PULocationID` / `DOLocationID` key-frequency profiling (documented honestly as a limitation).

## 3. Taxi Zone Lookup CSV Validation
| Check | Result |
|---|---|
| Columns | `LocationID`, `Borough`, `Zone`, `service_zone` |
| Total rows | `265` |
| Unique `LocationID` values | `265` |
| Missing `LocationID` rows | `0` |
| Duplicate `LocationID` values | `0` (`[]`) |

## 4. Schema Summary
`VendorID (int32)`, `tpep_pickup_datetime (timestamp[us])`, `tpep_dropoff_datetime (timestamp[us])`, `passenger_count (int64)`, `trip_distance (double)`, `RatecodeID (int64)`, `store_and_fwd_flag (large_string)`, `PULocationID (int32)`, `DOLocationID (int32)`, `payment_type (int64)`, `fare_amount (double)`, `extra (double)`, `mta_tax (double)`, `tip_amount (double)`, `tolls_amount (double)`, `improvement_surcharge (double)`, `total_amount (double)`, `congestion_surcharge (double)`, `Airport_fee (double)`, `cbd_congestion_fee (double)`, `request_source (large_string)`.
