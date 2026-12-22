# BD-06 Final Cross-Document Consistency Audit

Scope: report `BD06_Heavy_Key_Prediction_Final_Report_REVISED.docx` and deck `Amrita_Heavy_Key_Prediction_Project_Presentation_FINAL.pptx` (the uploaded filenames; they differ slightly from the names in the brief). Originals untouched; corrected copies delivered.

## 0. What was and was not verified
- **Verified by arithmetic/parsing:** all 76 chart values on slides 13 and 17 (backup) match report Table B.1 exactly; Table B.1 has 44 rows (4 skews × 6 GroupBy strategies + 4 × 5 Join strategies), all `Correct = True`; the 12/12 and 6/6 counts and +14%–+82% range reproduce from Table 6.8; 18-of-24 reproduces.
- **Not verified (files not supplied):** raw CSVs, source code, `pareto_results.csv`, original Amrita template. No experiments rerun. Scala 5/5 and Python 100/3 are the report's recorded figures, not re-run here.
- **Rendering:** LibreOffice only. Not verified in Microsoft Word or PowerPoint. The deck uses the existing Amrita master/layouts and branding; it cannot be claimed to be the official template.
- **Online reference checks (2 searches):** Yang et al. (BPAG): volume 21 and DOI confirmed via Crossref; issue/article number not confirmed. HyperLogLog (DOI 10.46298/dmtcs.3545): the DOI/DMTCS/DOAJ/mathdoc records list **no page range**, so neither the report's 137–156 nor the deck's old 127–146 could be confirmed.

## 1. Corrections made

### Report
| # | Location | Change |
|---|---|---|
| R1 | Table 6.14, RQ1 | D2 F1 at s = 0.5: 0.66 → **0.65** (now matches Table 6.1, Abstract, §8.2) |
| R2 | §6.13 first sentence; Table 6.13 caption (and List of Tables) | "Four experimental results … invalid artefacts"; notes Appendix E has a fifth entry that is a reporting issue |
| R3 | Appendix E caption (and List of Tables); row 5 | Entries 1–4 = invalid experimental results; entry 5 (mixing D1/D2) labelled a reporting issue, not an experimental artefact |
| R4 | §7.1, Table 6.14 RQ7, §8.2 item 7 | Count summaries now say "four experimental results" and mention the one reporting issue |
| R5 | Appendix H | Added: HLL page range unverified; Yang et al. volume 21/DOI confirmed via Crossref, issue/article no. not confirmed |

Reference list, numbering, and front-matter placeholders were **not** changed. Page count stays 61 and all edited headings are on the same pages (LibreOffice render), so the static TOC remains valid.

### Deck
| # | Slide (final numbering) | Change |
|---|---|---|
| D1 | 12 | Replaced unsupported Series A (0.79/0.90/0.75/0.45; Phase-1, N = 150k) with report values. Now three separate panels: **D2** (Table 6.1: 0.65/0.78/0.55/0.34; N = 100,000, C_cfg = 10,000, 3 held-out seeds), **D1 standalone** (Table 6.2: 0.88/0.93/1.00/1.00; N = 200,000, C_cfg = 5,000, 1 seed), and the **Pareto sweep** as a third setting (balanced pick P 0.92 / R 0.85 / F1 0.88 / ≈107 KiB kept). Banner states they are not comparable. KB → KiB. Notes rewritten. Charts are native and editable |
| D2 | 13 | 12/12 statement reworded to the required scope wording; Join-only 6/6 stated; s = 2.0 Join numbers kept (shuffle now 0.335 / 1.387 / 1.283 MB); three-repeat, no-significance and sketch-pass-excluded caveats shown. Notes rewritten |
| D3 | 15 | "All 44 rows in the reported standalone remediation benchmark table…; broader audit 88/88" wording. "Demonstrated" no longer says "truth B"; D1 single-seed and aligned-threshold caveat added; "cheap in memory" conclusion replaced (Python overhead is large, JVM inconclusive). Notes rewritten |
| D4 | metadata | Title "BD-06 Heavy Key Prediction and Adaptive Salting"; author/last-modified-by "BD-06 Project Team"; subject and comments blank; stale Preeclampsia title, RMX5116, Tanvi Doli, comments removed; `app.xml` stale counts (23 slides/14 notes/old titles) regenerated. Package grep finds no Preeclampsia/RMX5116/Tanvi strings. `custom.xml` holds only an Office "ICV" GUID, left as is |
| D5 | order | Backup GroupBy is now slide 17 and Thank You is slide 18 (final); slide references updated (4, 11, 16, notes) |
| D6 | 14 | "+290%" (that was the *balanced* config) → 541–671% at stride 1, 10.5–12.4% at stride 64; JVM "1.84–15.95%" → 1.8–15.9% median, ≤5% in 3 of 8 cells; removed untraceable "+41% / 18% faster" and replaced with Table 6.9 noise figures; "All AQE runtimes excluded" narrowed (the report does use the standalone AQE rows, flagged as confounded); added the other two invalid results |
| D7 | 8 | Test line split by suite: Python 100 passed / 3 skipped; Scala 5/5 recorded, not re-run. Removed "3 Spark tests skipped" and the "99 + 1" note (the report does not say why they were skipped) |
| D8 | 11 | Phase-1 N = 150k row replaced with the report's D2 family; Python versions removed (report: not recorded); "5 trials" removed; hardware-not-recorded and single-host wording kept/extended |
| D9 | 5, 16, 2, 9 | Citation numbers aligned to the report's list ([9] CMS, [17] HLL, [20] Vitter, [21] Li, [2] RDD, [4] Spark SQL, [12] AQE docs, [25] BPAG). HLL page range and Armbrust pages dropped (unverified); "checked online 2026-12-01" replaced by partial-verification wording; BPAG limited-access caveat and "salting uncited" kept |
| D10 | 9, 10, 15, 17 | D2/single-seed labels on the Pareto statement; slide 10 "Measured example" relabelled as not tabulated in the report; two future-work boxes aligned to the report; backup bullet scoped to Fixed/Adaptive/Oracle (BPAG was 0.83× at s = 2.0) |

## 2. Cross-document consistency table
Status: **OK** = consistent in value, experiment family, N, truth definition, seeds and caveats; **Fixed** = corrected in this pass; **Open** = needs team action.

| # | Topic | Final report | Final presentation | Report loc. | Slide | Status | Notes |
|---|---|---|---|---|---|---|---|
| 1 | Title / team | Same title; Kaushik CH.SC.U4AIE24070, Sumanth CH.SC.U4AIE24044; AY 2026–27 | Same | Cover, certificate | 1 | OK | Guide, HOD, course, dates, signatures remain placeholders in both |
| 2 | D1 / D2 definitions | D1 = α·N/C_obs; D2 = α·N/C_cfg; never combined | Same, labelled per panel | §3.4 | 12 | Fixed | Deck used "truth A/B" with different N; replaced |
| 3a | D2 F1 by skew | 0.65 / 0.78 / 0.55 / 0.34 (3 seeds, N = 100k, C_cfg = 10k) | Same | Table 6.1; §8.2 | 12, 15 | Fixed | Table 6.14 0.66 → 0.65 |
| 3b | D1 standalone F1 | 0.88 / 0.93 / 1.00 / 1.00 (1 seed, N = 200k, C_cfg = 5k) | Same | Table 6.2 | 12, 15 | OK | Aligned-threshold caveat on both |
| 4 | Pareto balanced pick | Not tabulated. Report gives best F1 0.916 (219–394 KiB, k = 1024), recall 0.836–0.846 for k = 1024 | P 0.92, R 0.85, F1 0.88, ≈107 KiB | §6.2 | 12 | **Open** | Kept as instructed. 107 KiB follows from the nominal formula (3·2048·8 + 1024 + 58·1024 B); P/R/F1 are **deck-only, unverified**. Add the row from `pareto_results.csv`. Slide says "row not tabulated in the report" |
| 5 | Python overhead | 540.8–671.2% at stride 1; 10.5–12.4% at stride 64 | 541–671%; 10.5–12.4% | Table 6.3 | 14 | Fixed | Deck's "+290%" was the balanced config |
| 6 | JVM overhead | Noisy, inconclusive; median 1.8–15.9%; 3 of 8 cells ≤ 5% | Same | Table 6.4, §6.5 | 14 | Fixed | |
| 7 | Join task-skew reduction | Fixed 28–72%, directional, not significant | Chart 7.19 → 2.05 / 2.70 at s = 2.0, "observed, directional" | Table 6.7, §6.7 | 13, 15 | OK | Slide shows ratios, not a % |
| 8 | GroupBy task skew | Weak/inconsistent (0.90–1.12× Fixed; 1.54–1.68× at s = 1.0) | Same (Fixed +12%, Adaptive +54%, Oracle +68% at s = 1.0) | Table 6.6 | 17 | OK | |
| 9 | Shuffle increase | Join 1.07–4.14×; GroupBy 1.88–2.47× Fixed | 0.335 → 1.387 / 1.283 MB; GroupBy 1.8–2.5× | Tables 6.6, 6.7 | 13, 14 | OK | |
| 10 | Wall-time regression | 18 of 24 slower; sketch pass excluded | Join s = 2.0: 0.197 / 0.287 / 0.311 s; exclusion stated | Table 6.8 | 13 | OK | |
| 11 | 12/12 scope | Derived: 2 workloads × 2 policies × 3 skews | "All 12 across Join and GroupBy…; Join alone 6" | Table 6.8 | 13, 14 | Fixed | Previously read as Join-only |
| 12 | Correctness counts | 16/16 cases; 88/88 rows with flag; 44-row Table B.1 | 44 (standalone table), 88/88 (audit), 16/16 (notes) | §6.6, App. B.1 | 15 | Fixed | Not summed |
| 13 | Tests | Python 100 passed + 3 skipped; Scala 5/5 (`BD06-ScalaTest.txt`, not re-run) | Same, separated | §4.8, App. C | 8, 15 | Fixed | Brief says "Maven report"; report cites the ScalaTest log, so the deck follows the report |
| 14 | AQE invalid comparison | "11×" excluded: stage reuse (inferred), 518/645 B shuffle | Same, narrowed to the AQE experiment | §6.13, Table 6.13 | 14 | Fixed | |
| 15 | Adaptive bypass | "2×" excluded; same plan, 837,646 B | Same (GroupBy, 0.173 vs 0.366 s) | §6.8 box | 14, 17 | OK | |
| 16 | BPAG | Partial approximation, full text not accessed | Same caveat | §2.8, §4.5 | 5, 16, 17 | OK | |
| 17 | Scala extension | Observer plus placeholder; no automatic salting | Same | §4.3 | 8, 15 | OK | |
| 18 | Environment | Single host, WSL2, loopback; no multi-host | Same | §5.3, Table 4.2 | 11 | OK | |
| 19 | Hardware | Not recorded | Not recorded | §5.3, App. H | 11 | OK | Python/PySpark versions also not recorded (deck had invented 3.12/3.13) |
| 20 | Conclusion / future work | §8.2, §8.5, §8.6 | Slide 15 | Ch. 8 | 15 | OK | Deck's 8 boxes cover most report items; BPAG reproduction, plan-rewriting extension, process memory, per-stage metrics are in notes only |
| 21 | Invalid-result count | 4 experimental + 1 reporting issue | Same | §6.13, App. E | 14 notes | Fixed | |
| 22 | Citation numbering | 26 refs | 8 shown, same numbers | References | 5, 16 | Fixed | |

## 3. Remaining placeholders and unverified items
**Placeholders still visible (team must supply):** course code/name, guide name and designation, HOD name, signatures, dates, evaluation date, examiners, Appendix G contributions, hardware (CPU, cores, RAM, Windows/WSL build), Python/Java/package versions, deck guide and review date (slide 1).

**Unverified or deck-only claims left in place (flagged in notes or on slide):**
1. Pareto balanced-pick P/R/F1 and the `k = 256` best F1 ≈ 0.62 (derivable only as an upper bound from the report's precision/recall ranges).
2. Slide 10: s = 2.0 salt factors (8, 4, 3, 2…).
3. Slide 5: "paper-notes file never completed"; slide 11 notes: `default_config.yaml` mismatch.
4. The report itself says TPC-DS has "2 repeats" (Table 5.1) but "1 run per cell" (Table 6.11); the deck says "1–2 runs per cell". Not resolvable without the CSV.
5. TPC-DS "2.2–2.6×": the s = 2.0 cell computes to 2.15× from the rounded Table 6.11 values; likely rounding, unverifiable.
6. Report abstract says wall time rose "in most cells with s ≥ 1.0"; Table 6.8 shows all 18 Fixed/Adaptive/Oracle cells at s ≥ 1.0 slower. Left unchanged (conservative).
7. HLL pages and Armbrust pages (report: partially verified, left as is); Yang et al. issue/article number.
8. Thank You slide keeps the Amrita Closing layout's maroon banner (a layout feature, not a leftover); not redesigned.
