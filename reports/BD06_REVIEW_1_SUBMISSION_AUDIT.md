# BD-06 Review 1 Submission Validation Audit

**Course:** `22AIE312` Big Data Analytics — Amrita Vishwa Vidyapeetham, Chennai  
**Team:** Sumanth Mannam (`CH.SC.U4AIE24044`), Sirasala Kaushik (`CH.SC.U4AIE24070`)  
**Audit Date:** 2026-12-22  
**Deliverables Audited:**
- [`submission/BD06_Review_1_Final_Report.docx`](file:///D:/BD06_HeavyKey_Prediction/submission/BD06_Review_1_Final_Report.docx) (`2,114,017` bytes · SHA-256: `1ce1dbc3cfaf12781ce4d574bce5a2b7c44073dd817587cdaba0165cac6d1e48`)
- [`submission/BD06_Review_1_Final_Report.pdf`](file:///D:/BD06_HeavyKey_Prediction/submission/BD06_Review_1_Final_Report.pdf) (`1,604,435` bytes · SHA-256: `b2ae8ed6533d4b290907a11c8efd4eb963259622e721bca78c325e1d24a30153`)

---

## 1. Master Validation Checklist

| # | Validation Check | Result | Verified Evidence |
|---|---|---|---|
| 1 | Exact 8 faculty sections present | **PASS** | `1. Problem ID`, `2. Methodology`, `3. Dataset Link, Dataset Description, and Preprocessing`, `4. Experimental Setup`, `5. Results and Discussion`, `6. Limitations`, `7. Conclusion`, `8. GitHub Repository Link and Committed Version` + `References` — each verified **2×** in DOCX XML (live TOC + section heading). |
| 2 | Title page & academic metadata | **PASS** | `22AIE312`, `Amrita Vishwa Vidyapeetham, Chennai`, `BD-06`, official & expanded titles, `Sumanth Mannam (CH.SC.U4AIE24044)`, `Sirasala Kaushik (CH.SC.U4AIE24070)`, date, Git snapshot, Executive Summary. Header/footer suppressed on cover page. |
| 3 | Table of Contents, List of Figures & List of Tables | **PASS** | Live Word `TOC \o "1-2" \h \z \u` populated via Microsoft Word COM (`TOC_COUNT=1`), `7` figures, `18` tables. |
| 4 | Target length & readability | **PASS** | **`17` pages** (`8,759` words), inside the requested `15–25` page range; zero blank pages; zero orphaned 2-line spills; borderless 2-column footer aligned (`Page X of 17`). |
| 5 | DOCX structural integrity | **PASS** | `zipfile.testzip() == None` (`30` archive entries). Opens, repaginates, updates fields, and exports cleanly in Microsoft Word (`Office16/WINWORD.EXE`). |
| 6 | PDF structural integrity & visual check | **PASS** | Header `b'%PDF-1.7'`, trailing `%%EOF` present, `PDF_PAGE_COUNT=17`. Rendered PNG snapshots visually inspected across cover, TOC, List of Figures/Tables, Section 1, Figure 1–7, Table 13–18, Limitations, Conclusion, Section 8, and References. |
| 7 | Embedded technical diagram & charts | **PASS** | `7` embedded 300-DPI PNG images (`word/media/image1.png`–`image7.png`): architecture block diagram (clearly separating Implemented / Partial / Future), NYC Taxi distribution, Pareto sweep, scan overhead (JVM vs Python), Spark wall-clock + all 7 raw Join trials, per-stage vs legacy pooled skew, and exact Join shuffle attribution + partition loads. |
| 8 | Zero unintended placeholders | **PASS** | XML text scan found `0` hits for `TODO`, `TBD`, `FIXME`, `LOREM`, `INSERT_HERE`, or `XXX`. (Note: `<your-username>/<your-repo>` appears intentionally in Section 8.2's manual Git push template, and the word `Placeholder` accurately describes the `bd06_salt_key` Murmur3Hash UDF.) |
| 9 | Numerical accuracy vs. raw CSV/JSON | **PASS** | DOCX builder (`build_review1_docx.py`) reads **directly** from repository CSV/JSON artifacts (no manual retyping). Spot-verified `26/26` key tokens including `4,366,094`, `75,037,842`, `227,328`, `0.8221`, `0.7760`, `0.9268`, `0.9730`, `1.098`, `99.98%`, `16.2571`, `14,918.7`, `139,525,934.07`, `288,464`, `28,810`, `109 passed`, `8 succeeded`. |
| 10 | Retained `16.2571 s` outlier & honest runtime | **PASS** | `PU Join Fixed_Salting` rep 3 (`16.2571 s`, `14,918.7 ms` shuffle-write I/O stall, `gcMs=35 ms`) is retained in Table 13, Figure 5, and primary statistics, with `n=6` sensitivity check noted clearly. Explicitly states **no universal speedup** and explains where Default Spark was faster. |
| 11 | Dataset & DOI hyperlinks | **PASS** | `4` clickable OOXML external hyperlinks embedded in `word/_rels/document.xml.rels`: `nyc.gov`, `tpc.org/tpcds/`, `duckdb.org/docs/extensions/tpcds`, and `doi.org/10.1007/s10723-023-09700-y`. Canonical landing pages verified via web search & project docs (direct HTTP HEAD check was not run inside the offline sandbox). |
| 12 | GitHub link & commit honesty | **PASS** | Verified directly via `git remote -v` (**empty — not configured**), `git branch -v` (`final-performance-optimization @ 6734be3`, `master @ f9e08a1`, `rubric-gap-remediation @ d01b99b`), and `git status --short` (uncommitted changes explicitly disclosed). **No URL fabricated; no unauthorized commit or push performed.** |
| 13 | Existing experiments & ZIPs untouched | **PASS** | All `4` archives in `submission/ZIP_Archives/` retain original byte sizes & timestamps; prior synthetic, TPC-DS, `nyc_taxi/`, `nyc_taxi_stride_det/`, `nyc_taxi_hash_det/`, and `nyc_taxi_spark/` outputs remain unaltered. |

---

## 2. Verified Hyperlinks Included in Report
1. NYC TLC Trip Record Data: `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`
2. TPC-DS Benchmark Specification: `https://www.tpc.org/tpcds/`
3. DuckDB TPC-DS Extension: `https://duckdb.org/docs/extensions/tpcds`
4. Yang et al. (2023) Base Paper (BPAG DOI): `https://doi.org/10.1007/s10723-023-09700-y`

*(All four are embedded as live clickable hyperlinks inside Table 4 and References in both `.docx` and `.pdf`.)*

---

## 3. Manual Actions Required Before Faculty Submission

1. **Create / attach GitHub repository (if required by faculty):** Currently `git remote -v` is empty. Create a repo, run `git remote add origin <URL>`, selectively commit intended source/docs/reports (**avoid** committing the `75 MB` Parquet file or `27.27 MB` event log unless using Git LFS), and push `final-performance-optimization`.
2. **Update Section 8 after pushing:** Replace the "NOT CONFIGURED" note and uncommitted status in `BD06_Review_1_Final_Report.docx` with the real GitHub URL and final commit SHA, update the TOC, and re-export the PDF.
3. **Final quick link/print check:** Click each of the 4 external links in your PDF viewer and skim Page 1–17 before uploading to the Amrita portal.
4. **Confirm submission format:** Upload `.pdf` (and/or `.docx` as requested by the course faculty). Do **not** overwrite the 4 preserved archives under `submission/ZIP_Archives/`.
