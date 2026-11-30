# 8. Comparison and suitability (all members; drafted by Abhinav)

Input for every cell: the official July+August files (3,461,613 lines; 35 batches at
B = 100,000, 7 batches at B = 500,000), one laptop, one WSL2 Ubuntu instance, the same
PostgreSQL sink. Runtimes are medians of three successful runs
(`docs/report/results/summary.md`).

| | MongoDB 8.0.17 | MapReduce (Hadoop 3.3.6 Streaming) | Pig 0.18.0 | Hive 4.0.1 (Tez local) |
|---|---|---|---|---|
| **Correct?** (section 7) | identical Q1-Q3 | identical | identical | identical |
| **Median runtime, B = 100,000** | **118.8 s** | 624.6 s | 263.3 s | 361.1 s |
| **Median runtime, B = 500,000** | **129.5 s** | 590.1 s | 153.7 s | 254.2 s |
| **Change with larger batches** | +9% | -6% | -42% | -30% |
| **Where parsing runs** | aggregation expressions (`$regexFind`) | Python mapper using `parser.py` | Java EvalFunc UDF, LF-only LoadFunc | Java GenericUDF, LF-only input format |
| **Distinct hosts (exact)** | two-level `$group` | (resource, host) job, then resource job | two-level `GROUP` | two-level `GROUP BY` |
| **Per-batch work** | insert, parse, `$merge` | one map-only Hadoop job | one Pig script: parse, store, count | `LOAD`, `INSERT ... SELECT` |
| **Work after the last batch** | 3 aggregations | 5 Hadoop jobs | 3 Pig scripts | 3 HiveQL statements |
| **Own code** (adapter and runtime, lines) | 250 (includes the parser) | 412 | 299 + 204 native | 355 + 161 native |
| **Installed on disk** | 374 MB | Hadoop 1.4 GB + Java 198 MB | Pig 621 MB + its own Hadoop 1.4 GB | Hive 684 MB + Tez 95 MB + Hadoop 1.4 GB |
| **Run-to-run spread** (max-min over median) | 10.3% / 7.4% | 1.7% / 2.0% | 5.8% / 8.2% | 2.7% / 15.4% |

Spread columns are given for B = 100,000 / 500,000. Lines of code are `wc -l` of the
files named in sections 4, 5 and the Pig section; the shared canonical `parser.py`
(110 lines) is used by MapReduce and, as a Java port (`NasaParser.java`), by Hive and Pig.

## What the measurements say

- **Speed:** MongoDB was fastest at both batch sizes. The three Hadoop-family engines
  start a native job or script for every batch and again for the final queries, and
  the larger batch size helped them most (Pig -42%, Hive -30%).
- **Equivalence was achievable but needed care:** all four agree because the same
  contract was fixed first (parser version, byte-order tie-break, unrounded error rate,
  local date and hour, exact distinct hosts by two-level grouping).
- **Footprint:** MongoDB needed one 374 MB tarball. The Hadoop-family engines each need
  Java 8 plus a 1.4 GB Hadoop; Hive adds HiveServer2 and Tez, so setup and start-up are
  heavier, and a failed run is harder to diagnose (several native logs per run).

## Suitability for semi-structured log analytics

<!-- Team discussion: the points below are drafted from the measurements; owners
should replace any statement they cannot defend with their own experience. -->

- **MongoDB** fits when the work is a pipeline of filters and groups over documents on
  one machine: no cluster, the quickest in our runs. Writing a parser as aggregation
  expressions is verbose, but it keeps parsing in the engine and keeps per-line
  malformed reasons.
- **MapReduce** is the most explicit and the slowest here: every step is code the
  authors wrote and can test in isolation, but it needs five jobs for three queries.
- **Pig** expresses each query as a short dataflow and was the second fastest at both
  sizes; its UDF and loader still had to be written in Java.
- **Hive** gives the most readable queries (SQL), with parsing in a Java UDF; it was
  slower than Pig at both sizes in this single-machine Tez local mode.

None of these timings predicts cluster behaviour: Hadoop-family engines are designed to
scale across machines, and we ran them in local mode.
