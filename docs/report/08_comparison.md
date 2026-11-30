# 8. Comparison and suitability (all members; drafted by Abhinav)

Input for every cell: the official July+August files (3,461,613 records; 35 batches
at B = 100,000, 7 batches at B = 500,000), same machine, same PostgreSQL sink.

| | MongoDB | MapReduce | Pig | Hive |
|---|---|---|---|---|
| **Correctness** (section 7) | <!-- equivalent? --> | | | |
| **Median runtime, B = 100,000** | | | | |
| **Median runtime, B = 500,000** | | | | |
| **Where parsing runs** | aggregation expressions (`$regexFind`) | Python mapper in Hadoop Streaming | Java EvalFunc UDF inside Pig, LF-only LoadFunc | Java UDF inside Hive |
| **Distinct hosts** | two-level `$group` | (resource, host) job then resource job | two-level `GROUP` (`COUNT_STAR` of pairs) | two-level `GROUP BY` |
| **Per-batch work** | insert + parse + `$merge` | one Hadoop parse job | one Pig script: parse, `STORE` BinStorage, count malformed | `LOAD` + `INSERT ... SELECT` |
| **Implementation difficulty** | <!-- owner --> | <!-- owner --> | <!-- owner --> | <!-- owner --> |
| **Suitability for semi-structured logs** | <!-- all --> | | | |

Guidance for filling this in: every runtime comes from `summary.md`; every
difficulty statement should point to something concrete (size of the native code,
setup steps, debugging effort, failure modes met during the experiment).
