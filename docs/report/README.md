# Compact report: assembly

Video submission: [Google Drive folder](https://drive.google.com/drive/folders/1buHUrSMW4eWH5j_QJnGvC2sAEtSYYO8C?usp=sharing)

The final PDF must cover architecture, parsing, ETL workflow, query implementation,
batching, result schema, design decisions, and a comparison of the four pipelines
(correctness, runtime, difficulty, suitability). Each owner writes their section here
as Markdown; Yashaswini assembles them in this order. Aim for ~10-12 pages in total.

| # | Section | Owner | File | Status |
|---|---|---|---|---|
| 1 | Architecture, controller, adapter interface | Shrey | `01_architecture.md` | drafted |
| 2 | Parsing contract and batching | Shrey | `02_parsing_batching.md` | drafted |
| 3 | Pig backend | Shrey | `03_pig.md` | drafted, full-input run recorded |
| 4 | MongoDB backend | Abhinav | `04_mongodb.md` | drafted |
| 5 | MapReduce and Hive backends | Vishal | `05_mapreduce_hive.md` | to write |
| 6 | PostgreSQL schema, loading and reporting | Yashaswini | `06_postgresql_reporting.md` | drafted |
| 7 | Correctness verification and experiments | Abhinav | `07_verification_experiments.md` | drafted, numbers after the run |
| 8 | Comparison and suitability | All (Abhinav drafts) | `08_comparison.md` | drafted, numbers after the run |

Rules for every section: describe what the code does now (not plans), use the same
terms as the code (`run_id`, `batch_id`, `etl_run_metadata`, Q1-Q3 column names),
and take every number from a stored run or `summary.md`, quoting its run ID.

Build the PDF (inside WSL, needs `pandoc` and a LaTeX engine):

```bash
cd docs/report
pandoc 0*.md -o ../../report.pdf --toc -V geometry:margin=2cm -V fontsize=10pt
```
