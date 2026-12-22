# BD-06 Documentation & Report Index

This repository preserves all historical project reports alongside the final submission deliverables. Use this index to locate the authoritative file for each phase.

## Final Submission Deliverables (`reports/final_submission/`)

| Deliverable | Path | Status |
|---|---|---|
| **Final Academic Report (PDF)** | [BD06_Heavy_Key_Prediction_Final_Report_FINAL.pdf](../reports/final_submission/01_Report/BD06_Heavy_Key_Prediction_Final_Report_FINAL.pdf) | **Authoritative (Final)** |
| **Final Academic Report (DOCX)** | [BD06_Heavy_Key_Prediction_Final_Report_FINAL.docx](../reports/final_submission/01_Report/BD06_Heavy_Key_Prediction_Final_Report_FINAL.docx) | **Authoritative (Final)** |
| **Final Presentation (PPTX / PDF)** | [Amrita_Heavy_Key_Prediction_Project_Presentation_FINAL.pptx](../reports/final_submission/02_Presentation/Amrita_Heavy_Key_Prediction_Project_Presentation_FINAL.pptx) / [PDF](../reports/final_submission/02_Presentation/Amrita_Heavy_Key_Prediction_Project_Presentation_FINAL.pdf) | **Authoritative (Final)** |
| **Cross-Document Consistency Audit** | [BD06_Final_Cross_Document_Consistency_Audit.md](../reports/final_submission/03_Audit/BD06_Final_Cross_Document_Consistency_Audit.md) | Audit Record |
| **Complete Technical Audit** | [BD06_COMPLETE_PROJECT_AUDIT.md](../reports/complete_project_audit/BD06_COMPLETE_PROJECT_AUDIT.md) | Audit Record |
| **100-Question Viva Guide** | [BD06_VIVA_PREPARATION.md](../BD06_VIVA_PREPARATION.md) | Viva Prep |

## Phase Reports & Supporting Docs

| Document | Branch / Phase | Role | Status |
|---|---|---|---|
| [Heavy_Key_Prediction_Final_Optimization_Report.md](../reports/Optimization_Reports/Heavy_Key_Prediction_Final_Optimization_Report.md) (`.docx`) | `final-performance-optimization` | Technical optimization report covering Python & pure-JVM scan overhead, AQE skew-join, TPC-DS `SF=0.1`, Standalone cluster, and adaptive per-key salting. | Technical Reference |
| [Heavy_Key_Prediction_Rubric_Remediation_Report.md](../reports/Rubric_Reports/Heavy_Key_Prediction_Rubric_Remediation_Report.md) (`.docx`) | `rubric-gap-remediation` (Phase 2) | Documents BPAG approximation, Scala Spark 3.5.4 SQL extension, tuning study (`validation`/`test` split), TPC-DS `SF=0.01`, and join salting correctness. | Historical (Phase 2) |
| [Heavy_Key_Prediction_Final_Report.md](../reports/Final_Report/Heavy_Key_Prediction_Final_Report.md) (`.docx`) | `master` (Phase 1) | Original capstone project submission report (initial Python prototype and Spark local benchmarks). | Historical (Phase 1) |
| [docs/DATASET_AND_CONFIG_INVENTORY.md](DATASET_AND_CONFIG_INVENTORY.md) | `final-performance-optimization` | Exact inventory of synthetic Zipf streams, DuckDB TPC-DS tables, D1 vs D2 ground truth, and experiment configs. | Reference |
| [docs/REPRODUCIBILITY_GUIDE.md](REPRODUCIBILITY_GUIDE.md) | `final-performance-optimization` | Clean setup, environment separation, test, and benchmark reproduction guide for Windows and WSL2. | Reference |
| [docs/BPAG_FIDELITY_AUDIT.md](BPAG_FIDELITY_AUDIT.md) | `final-performance-optimization` | Component-by-component BPAG fidelity audit vs. Yang et al. (2023). | Reference |
| [docs/SYLLABUS_MAPPING.md](SYLLABUS_MAPPING.md) | `final-performance-optimization` | Curriculum mapping across Units 1, 2, and 3. | Reference |
| [docs/RUBRIC_COMPLIANCE_MATRIX.md](RUBRIC_COMPLIANCE_MATRIX.md) | `final-performance-optimization` | A/B/C/D categorized compliance matrix. | Reference |
| [docs/FINAL_RUBRIC_VERIFICATION.md](FINAL_RUBRIC_VERIFICATION.md) | `rubric-gap-remediation` | Phase 2 independent evidence checklist. | Audit Record |
| [docs/BPAG_REPRODUCTION_NOTES.md](BPAG_REPRODUCTION_NOTES.md) | `rubric-gap-remediation` | Scope and limitations of the BPAG approximation. | Reference |
| [experiments/final_optimization/ROOT_CAUSE_ANALYSIS.md](../experiments/final_optimization/ROOT_CAUSE_ANALYSIS.md) | `final-performance-optimization` | `cProfile` diagnosis of original Python sketch bottlenecks. | Diagnostic Record |

## Submission Archives (`submission/ZIP_Archives/`)

| Archive | Phase | Status |
|---|---|---|
| `BD06_Heavy_Key_Prediction_Complete_Final_Submission.zip` | Final Complete Package | **New Clean Release** |
| `Heavy_Key_Prediction_Final_Optimized_Submission.zip` | Optimization Release (`6734be3`) | Frozen / Preserved |
| `Heavy_Key_Prediction_Rubric_Complete_Submission.zip` | Phase 2 (`rubric-gap-remediation`) | Historical / Preserved |
| `Heavy_Key_Prediction_Submission.zip` | Phase 1 (`master`) | Historical / Preserved |
