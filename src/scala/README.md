# BD-06 Scala Spark 3.5 SQL Extension

## Environment
- **Spark Version:** 3.5.4 (`spark-core_2.12`, `spark-sql_2.12`)
- **Scala Version:** 2.12.18
- **JDK Version:** OpenJDK 17
- **Build Tool:** Apache Maven 3.9.9

## Components
- `com.bd06.sketches.CountMinSketch` — MurmurHash3 CMS with `mergeInPlace`
- `com.bd06.sketches.HyperLogLog` — HLL cardinality estimator with `mergeInPlace`
- `com.bd06.sketches.ReservoirSampler` — Vitter's Algorithm R with weighted merge
- `com.bd06.sketches.HeavyKeyPredictor` — Threshold + confidence scoring
- `com.bd06.spark.HeavyKeySketchExtension` — `SparkSessionExtensions` entrypoint registering `HeavyKeyOptimizerRule` in Catalyst
- `com.bd06.spark.HeavyKeySketchProfiler` — Partition-level (`mapPartitionsWithIndex`) sketch scan + driver merge

## Build & Run Tests (in WSL Ubuntu)
```bash
cd /mnt/d/BD06_HeavyKey_Prediction/src/scala
~/tools/apache-maven-3.9.9/bin/mvn test
~/tools/apache-maven-3.9.9/bin/mvn package
```

## Extension Configuration
```scala
spark.conf.set("spark.sql.extensions", "com.bd06.spark.HeavyKeySketchExtension")
spark.conf.set("spark.bd06.sketch.enabled", "true")
spark.conf.set("spark.bd06.cms.width", "4096")
spark.conf.set("spark.bd06.cms.depth", "5")
spark.conf.set("spark.bd06.hll.precision", "12")
spark.conf.set("spark.bd06.reservoir.size", "1024")
spark.conf.set("spark.bd06.threshold.alpha", "5.0")
```

## Known Limitations
- The Catalyst rule `HeavyKeyOptimizerRule` observes `Aggregate` and `Join` operators and validates extension wiring, while actual sketch collection runs via `HeavyKeySketchProfiler.profileColumn` (`mapPartitionsWithIndex` + `reduce`) rather than automatic physical-plan rewrite of arbitrary Spark SQL operators.
- `bd06_salt_key` in `injectFunction` is a placeholder expression; production salting is applied explicitly via DataFrame transformations after `profileColumn`.

