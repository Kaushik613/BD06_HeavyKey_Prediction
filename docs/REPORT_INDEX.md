# BD-06 Documentation & Report Index

This repository preserves all historical project reports alongside the final performance optimization deliverables. Use this index to locate the authoritative report for each phase.

| Document | Branch / Phase | Role | Status |
|---|---|---|---|
| **[Heavy_Key_Prediction_Final_Optimization_Report.md](../Heavy_Key_Prediction_Final_Optimization_Report.md)** (`.docx`) | `final-performance-optimization` (Final Phase) | **Authoritative final report** for optimized Python & pure-JVM scan overhead, `<5%` target evaluation, AQE skew-join verification, scaled TPC-DS (`SF=0.1`), and Pareto trade-offs. | **Authoritative (Final)** |
| [Heavy_Key_Prediction_Rubric_Remediation_Report.md](../Heavy_Key_Prediction_Rubric_Remediation_Report.md) (`.docx`) | `rubric-gap-remediation` (Phase 2) | Documents BPAG approximation, Scala Spark 3.5.4 SQL extension, tuning study (`validation`/`test` split), TPC-DS `SF=0.01`, and join salting correctness. | Historical (Phase 2) |
| [Heavy_Key_Prediction_Final_Report.md](../Heavy_Key_Prediction_Final_Report.md) (`.docx`) | `master` (Phase 1) | Original capstone project submission report (64 tests, initial Python prototype and Spark local benchmarks). | Historical (Phase 1) |
| [docs/FINAL_RUBRIC_VERIFICATION.md](FINAL_RUBRIC_VERIFICATION.md) | `rubric-gap-remediation` | Independent evidence checklist auditing Phase 2 deliverables and identifying the 5 gaps addressed in the final optimization phase. | Audit Record |
| [docs/BPAG_REPRODUCTION_NOTES.md](BPAG_REPRODUCTION_NOTES.md) | `rubric-gap-remediation` | Documents the scope and limitations of our BPAG approximation relative to Yang et al. (2023). | Reference |
| [experiments/final_optimization/ROOT_CAUSE_ANALYSIS.md](../experiments/final_optimization/ROOT_CAUSE_ANALYSIS.md) | `final-performance-optimization` | `cProfile` diagnosis of the original Python sketch bottlenecks (`2,638,569` function calls / `0.9525 s` on 100k keys). | Diagnostic Record |

## Submission Archives

| Archive | Phase | Contents |
|---|---|---|
| **[Heavy_Key_Prediction_Final_Optimized_Submission.zip](../Heavy_Key_Prediction_Final_Optimized_Submission.zip)** | Final (`final-performance-optimization`) | Complete clean submission package including final optimization code, Scala JAR, all reports, raw CSVs, and graphs. |
| `Heavy_Key_Prediction_Rubric_Complete_Submission.zip` | Phase 2 (`rubric-gap-remediation`) | Historical Phase 2 submission archive (preserved). |
| `Heavy_Key_Prediction_Submission.zip` | Phase 1 (`master`) | Historical Phase 1 submission archive (preserved). |
