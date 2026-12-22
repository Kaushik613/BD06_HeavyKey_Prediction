# BD-06 — GitHub Release and Final Submission Audit

**Audit Date:** 2026-12-22  
**Project:** BD-06 — Sketch-Based Heavy-Key Prediction Before the Shuffle  
**Course / Institution:** 22AIE312 Big Data Analytics — Amrita Vishwa Vidyapeetham, Chennai  
**Team:** Sumanth Mannam (`CH.SC.U4AIE24044`), Sirasala Kaushik (`CH.SC.U4AIE24070`)

---

## 1. Initial Code Release Commit (`fe40a83`) — Unchanged

| Field | Verified Value |
|---|---|
| **Public Repository URL** | https://github.com/Kaushik613/BD06_HeavyKey_Prediction |
| **Clone URL (`origin`)** | `https://github.com/Kaushik613/BD06_HeavyKey_Prediction.git` (HTTPS) |
| **GitHub Owner / Account** | `Kaushik613` (authenticated via GitHub CLI v2.108.0, keyring) |
| **Visibility & Accessibility** | `PUBLIC` — unauthenticated `curl.exe -sI` returned `HTTP=200` |
| **GitHub Description** | `Sketch-based pre-shuffle heavy-key prediction and adaptive salting for Apache Spark, evaluated on synthetic, TPC-DS and NYC Taxi workloads.` |
| **GitHub Topics (`9`)** | `apache-spark`, `big-data-analytics`, `count-min-sketch`, `data-skew`, `distributed-computing`, `heavy-hitters`, `python`, `scala`, `adaptive-salting` |
| **Default & Pushed Branch** | `final-performance-optimization` (tracks `origin/final-performance-optimization`) |
| **Initial Code Release Commit** | `fe40a831084bf5b30b4a849589c5086e7d939f13` (`fe40a83`) |
| **Commit Message** | `chore: prepare BD-06 real-world experiments and Review 1 submission` |
| **Commit Author / Timestamp** | `Kaushik613 <kaushikbunny549@gmail.com>`, `2026-12-22 21:32:40 +0530` |
| **Release Commit Scope (`-M`)** | `79` entries: `63 A`, `7 M`, `9 R100`, `0 D` (`286` tracked files at `fe40a83`) |
| **Remote Parity** | **MATCH** — `git ls-remote origin` confirms `HEAD` and `refs/heads/final-performance-optimization` both equal `fe40a831084bf5b30b4a849589c5086e7d939f13` |
| **Protected Local Branches** | `master` @ `f9e08a1`; `rubric-gap-remediation` @ `d01b99b` — **untouched locally and NOT pushed** |

> **History integrity:** Commits `6734be3` and `fe40a83` were never amended, rebased, or force-pushed. No self-referential SHA is recorded for subsequent documentation edits.

---

## 2. Subsequent Documentation & Repository-Cleanup Changes

After `fe40a83` was pushed and verified, the following documentation refresh and repository-organization changes were prepared locally on top of `fe40a83` (without altering core Python/Scala algorithms or historical experimental results). GitHub repository description and topics metadata were updated live via `gh repo edit`.

| Category | Path(s) | Change |
|---|---|---|
| **Root cleanup (`R100` renames)** | `BD06_VIVA_PREPARATION.md` → `docs/BD06_VIVA_PREPARATION.md` | Moved 100-question viva guide into `docs/` (history-preserving rename) |
| **Root cleanup (`R100` renames)** | `diagnostics/pytest_latest_report.txt` → `reports/audits/pytest_latest_report.txt` | Consolidated pytest audit evidence into `reports/audits/` |
| **Root cleanup (`R100` renames)** | `outputs/*.png` (`6` files) → `results/pilot_figures/*.png` | Consolidated Phase 1 pilot plots into `results/pilot_figures/` |
| **Empty placeholder removals** | `outputs/graphs/.gitkeep`, `outputs/reports/.gitkeep`, `outputs/tables/.gitkeep` | Removed `3` empty 1-byte placeholder files with zero script/report references |
| **Path & index updates** | `docs/REPORT_INDEX.md`, `experiments/run_experiments.py` | Updated viva-guide link and `OUTPUTS = ROOT / "results" / "pilot_figures"` |
| **Project landing page** | `README.md` | Rewritten with Mermaid architecture diagram, verified NYC Taxi / Spark / JVM / TPC-DS results, honest limitations, reproduction steps, and cleaned 11-entry root tree |
| **Review 1 report refresh** | `submission/BD06_Review_1_Final_Report.docx`, `submission/BD06_Review_1_Final_Report.pdf` | Refreshed Cover Page, Table 17 timing, Section 6 item `8(g)`, Section 8 (verified public URL, `fe40a83`, historically accurate post-release status), and Reference `[10]`; re-exported via Microsoft Word COM |
| **Consolidated audit** | `reports/BD06_GITHUB_AND_FINAL_SUBMISSION_AUDIT.md` | This audit document |

*Resulting tracked root layout (`11` entries):* `.gitignore`, `README.md`, `requirements.txt`, `data/`, `docs/`, `experiments/`, `reports/`, `results/`, `src/`, `submission/`, `tests/`.

---

## 3. Working-Tree Snapshot at Audit Time

| Path | Git State at Audit Time | Intended Follow-Up Action |
|---|---|---|
| `docs/BD06_VIVA_PREPARATION.md` | Staged rename (`R100` from root) | Include in follow-up commit |
| `reports/audits/pytest_latest_report.txt` | Staged rename (`R100` from `diagnostics/`) | Include in follow-up commit |
| `results/pilot_figures/*.png` (`6` files) | Staged renames (`R100` from `outputs/`) | Include in follow-up commit |
| `outputs/{graphs,reports,tables}/.gitkeep` | Staged deletions (`3` × 1-byte empty files) | Include in follow-up commit |
| `README.md` | Modified (unstaged) | Include in follow-up commit |
| `docs/REPORT_INDEX.md` | Modified (unstaged) | Include in follow-up commit |
| `experiments/run_experiments.py` | Modified (unstaged) | Include in follow-up commit |
| `submission/BD06_Review_1_Final_Report.docx` | Modified (unstaged) | Include in follow-up commit |
| `submission/BD06_Review_1_Final_Report.pdf` | Modified (unstaged) | Include in follow-up commit |
| `reports/BD06_GITHUB_AND_FINAL_SUBMISSION_AUDIT.md` | Untracked (new) | Include in follow-up commit |
| `.gitignore` | Stat-cache/EOL flag only (`M`) | **Do NOT stage** — `git diff -- .gitignore` and `--numstat` are empty (`i/lf`, `w/lf`) |
| `submission/ZIP_Archives/BD06_Heavy_Key_Prediction_Complete_Final_Submission.zip` | Untracked (intentional) | **Keep untracked & uncommitted** (`6.86 MiB` local archive) |

---

## 4. Verification & Test Suite Results

| Check | Environment | Command | Exact Verified Result |
|---|---|---|---|
| **Python Regression** | Windows Python `3.12.10` | `pytest tests/ -q --tb=short` | **`109 passed, 3 skipped, 0 failed` (`2.52s`)** (3 Spark IPC tests skipped on Windows) |
| **Scala Maven / ScalaTest** | WSL2 Ubuntu, OpenJDK `17`, Spark `3.5.4` | `mvn -f src/scala/pom.xml test -B` | **`8 run, 8 succeeded, 0 failed, 0 ignored, 0 pending`** (`4` suites, `BUILD SUCCESS`, `33.614 s`) |
| **Local Markdown Links** | Windows Python `3.12.10` | Link scan (`README.md`, `docs/REPORT_INDEX.md`, this audit) | **`31` valid, `0` broken** |
| **Whitespace / Conflict Check** | Git | `git diff --check` & `git diff --cached --check` | Both exited **`0`** |
| **Index Refresh Check** | Git | `git update-index --refresh` | Returned exit code `1` because intended working-tree modifications remain; `.gitignore` has zero content differences (`git diff --numstat -- .gitignore` empty; `i/lf`, `w/lf`) and must not be staged |

---

## 5. Large-File Exclusions & Secret Audit

### Excluded Large Files / Directories (Preserved on Disk, Absent from GitHub)

| Path | Type | Size (Bytes) | Size (MiB) | Exclusion Rule / Reason |
|---|---|---:|---:|---|
| `data/real_world/nyc_taxi/yellow_tripdata_2026-10.parquet` | File | 75,037,842 | 71.56 | `.gitignore:80` (`data/real_world/nyc_taxi/*.parquet`) — downloadable from NYC TLC |
| `results/real_world/nyc_taxi_spark_final/event_logs/app-20261222103028-0000` | File | 27,273,898 | 26.01 | `.gitignore:81` (`results/**/event_logs/`) — raw Spark event log |
| `data/raw/duckdb_ext/v2.0.1/windows_amd64/tpcds.duckdb_extension` | File | 48,164,886 | 45.93 | Pre-existing `.gitignore` rule (binary DuckDB extension) |
| `research/Source_Packs/` | Dir | 93,227,204 | 88.91 | `.gitignore:82` (`research/Source_Packs/`) — bundled duplicate packs |
| `submission/final_release_package/` | Dir | 9,294,879 | 8.86 | `.gitignore:84` (`submission/final_release_package/`) — staged duplicate bundle |
| `diagnostics/coverage_html/` | Dir | 411,565 | 0.39 | `.gitignore:83` (`diagnostics/coverage_html/`) — generated HTML coverage |
| `.venv-wsl/` | Dir | 78,110,815 | 74.49 | `.gitignore:75` (`.venv-wsl/`) — local WSL2 Python venv |
| `submission/ZIP_Archives/BD06_Heavy_Key_Prediction_Complete_Final_Submission.zip` | File | 7,195,972 | 6.86 | Intentionally untracked per approved release decision |

### Secret & Privacy Scan (Pre-Release `fe40a83`)

- Scanned `218` text files and `17` historical Git commits (`--no-textconv --no-ext-diff`): **`0` secret hits**, **`0` sensitive filenames**.
- Local username paths were sanitized across `7` docs/scripts prior to `fe40a83` (`0/7` remaining).
- **Explicitly accepted public disclosures:** host identifier `KAUSHIK` / loopback `127.0.0.1` / PIDs in `spark_cluster_evidence.txt`, and historical Git author email `kaushikbunny549@gmail.com`.

---

## 6. ZIP Archive Preservation Verification

| Archive Filename | Size (Bytes) | SHA-256 | Git / GitHub Status |
|---|---:|---|---|
| `BD06_Heavy_Key_Prediction_Complete_Final_Submission.zip` | 7,195,972 | `ebe81bb0890bf05a53e511faac12b754d611b4a60333e2ff47dfb710d2ba6d7b` | Preserved locally; **untracked & NOT on GitHub** |
| `Heavy_Key_Prediction_Final_Optimized_Submission.zip` | 4,978,923 | `8ae7294d55c4e3110a226d874d925a77eeade0372c7fc31da66b07e90c167a46` | Tracked (`R100` rename) in `fe40a83` & on GitHub |
| `Heavy_Key_Prediction_Rubric_Complete_Submission.zip` | 2,739,533 | `cb3bf7412f533bf42f3176125dae7d833246ac17a413e858ff15ea9ed4807d64` | Tracked (`R100` rename) in `fe40a83` & on GitHub |
| `Heavy_Key_Prediction_Submission.zip` | 1,237,770 | `9f5e446e1ec654e1d03c4978a37f4a80717d573e2ae6e0ea0cd8def31c1de562` | Tracked (`R100` rename) in `fe40a83` & on GitHub |

---

## 7. Updated Review 1 DOCX & PDF Integrity

Verified immediately after Microsoft Word COM export (`audit_review1_docx.py` and WinRT PDF rendering):

| Deliverable | Size (Bytes) | SHA-256 | Integrity & Structural Checks |
|---|---:|---|---|
| `submission/BD06_Review_1_Final_Report.docx` | 2,115,068 | `91c496c70f09b463a3d90c4085a9ec4cfbacd15f57684ab0980463b28cde24fb` | `testzip() = None`; `30` zip entries; `7` embedded PNGs; `5` external hyperlinks (incl. GitHub URL); `17` pages; `8,851` words; `TOC_COUNT=1` |
| `submission/BD06_Review_1_Final_Report.pdf` | 1,606,921 | `fbc49870e97e2e4982accd7b29c163f33fcefc5142dd8c8590088d70daf7c608` | Header `%PDF-1.7`; trailing `%%EOF` present; `17` pages (`PDF_PAGE_COUNT=17`) |

**Content & Visual Audit:**
- All 8 required faculty sections + `References` present (`occurrences incl. TOC = 2` each).
- All key facts verified `[OK]`, including the exact historically accurate Section 8 callout wording and Table 18 `Post-Push Documentation Status` row (no self-referential doc commit SHA).
- `0` alerts for `TODO`, `TBD`, `FIXME`, `LOREM`, `INSERT_HERE`, `XXX`, `<your-`, `NOT CONFIGURED`, `DIRTY (uncommitted`, `uncommitted pending`, `optional follow-up`, or `Post-Push Local Status`.
- Page `17` visually inspected after regeneration: green callout, clickable Table 18, `8.1`, `8.2`, all `10` References, and `Page 17 of 17` footer render cleanly with no spill or overlap.

---

## 8. Remaining Faculty Submission Items & Reproduction Commands

1. **Follow-up documentation/cleanup commit:** Awaiting explicit approval to commit the files listed in Section 3 (excluding `.gitignore` and the `6.86 MiB` final ZIP) without amending `fe40a83`.
2. **Microsoft Forms faculty submission:** The faculty requires the **Word DOCX** report (`submission/BD06_Review_1_Final_Report.docx`) for the Microsoft Forms submission; the exported PDF (`submission/BD06_Review_1_Final_Report.pdf`) is supplementary, not a replacement for the requested Word file. Include the public repository URL `https://github.com/Kaushik613/BD06_HeavyKey_Prediction` (initial code release commit `fe40a831084bf5b30b4a849589c5086e7d939f13`), and attach `submission/ZIP_Archives/BD06_Heavy_Key_Prediction_Complete_Final_Submission.zip` only if an offline ZIP is requested.
3. **Disclosed limitations:** BPAG remains a partial approximation (paywalled paper); `HeavyKeyOptimizerRule` is observer-only and `bd06_salt_key` is a placeholder UDF; single-host WSL2 Standalone topology; `n = 7` timed trials; no universal runtime speedup; `<5%` scan overhead met only in `3/8` pure-JVM `2M` Parquet cells; NYC Taxi Parquet must be downloaded separately from NYC TLC to re-run the Spark benchmark.

```powershell
# Clone the verified initial code release commit
git clone -b final-performance-optimization https://github.com/Kaushik613/BD06_HeavyKey_Prediction.git
cd BD06_HeavyKey_Prediction
git checkout fe40a831084bf5b30b4a849589c5086e7d939f13

# Run Python regression suite (Windows Python 3.12)
pytest tests/ -q --tb=short

# Run Scala Maven tests & build extension JAR (WSL2 Ubuntu, OpenJDK 17)
mvn -f src/scala/pom.xml test package -B

# Optional: download yellow_tripdata_2026-10.parquet from NYC TLC into data/real_world/nyc_taxi/
# (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), then run inside WSL2:
bash experiments/real_world/run_nyc_taxi_spark_final.sh
```
