# 4. MongoDB backend (Abhinav)

`pipelines/mongodb_pipeline.py`, `pipelines/mongodb_parser.py`

## Design

MongoDB does all parsing and analytics; Python only moves raw lines in and final
rows out, as the specification requires ("core data processing must genuinely happen
using the selected execution technology").

Each run gets two collections named after its `run_id`, so runs never share or
delete each other's data:

| Collection | Contents | Lifetime |
|---|---|---|
| `nasa_staging_<run_id>` | `{run_id, batch_id, line_no, raw}`: the untouched raw lines of the current batch | dropped after each batch |
| `nasa_parsed_<run_id>` | one document per input line: the nine fields and `valid: true`, or `valid: false, reason, raw` | dropped by `teardown()` after the timer |

## Per batch (timed)

1. **Extract:** `insert_many` of the batch's raw lines into staging.
2. **Transform:** one aggregation pipeline (`build_parse_stages`) implements the
   `nasa-log-v2` contract: `$regexFind` on the whole line (host, timestamp, request,
   status, optional bytes), a second `$regexFind` on the timestamp, a calendar check
   (the date is rebuilt with `$dateFromString` and must print back identically, which
   rejects 31 June or 29 February 1995), offset validation, and a request regex for
   method, path and optional protocol. `-` or missing bytes become 0; a missing
   protocol stays null; local date and hour are kept (the `-0400` offset is never
   applied). `$switch` assigns the first failing reason: `invalid_envelope`,
   `invalid_timestamp`, `invalid_request`, `invalid_bytes`.
3. **Load:** `$merge` into the parsed collection with `whenMatched: "fail"`; staging
   `_id`s are fresh, so this skips the replace path (about 2x faster than `replace`).
4. **Account:** `$group` by `reason` on the batch gives valid and malformed counts by
   reason; their sum must equal the number of raw lines or the run fails.

The staging collection is dropped, not emptied: dropping is constant time, while
`delete_many` on 100,000 documents took about 9 s in our profiling.

## Queries (after the last batch, timed)

All three run over every batch, never per batch:

- **Q1** `$group {log_date, status_code}` with `$sum: 1` and `$sum: bytes`, then `$sort`.
- **Q2** `$group {resource_path, host}` then `$group {resource_path}`: the number of
  documents in the second group is the exact distinct host count. `$sort
  {request_count: -1, resource_path: 1}` (binary order) and `$limit: 20`.
- **Q3** `$group {log_date, log_hour, host}` counting requests and errors
  (400 <= status <= 599), then `$group {log_date, log_hour}` summing both and counting
  hosts with at least one error; `error_rate = errors / total` as an unrounded double.
  Hours with zero errors are kept.

The two-level `$group` is used instead of `$addToSet` + `$size` because a per-group
host array grows without bound (`/images/NASA-logosmall.gif` has tens of thousands of
distinct hosts) and can exceed the 100 MB `$group` memory limit; two groups are
exact, can spill to disk (`allowDiskUse`), and use the same keys as the MapReduce
jobs, which makes their equivalence easy to argue.

## Correctness

- `tests/test_mongodb_pipeline.py`: every malformed reason and boundary (bytes at
  2^63-1 and above, leading zeros, years 0000/9999, offsets, control and non-ASCII
  characters, CR/LF), hosts repeated across batches and files, a resource that would
  be lost by a per-batch top 20, status 399/400/599/600, zero-error hours, partial
  final batches, run isolation and cleanup.
- `tests/verify_mongodb_pipeline.py` checks every line of the official files field by
  field and reason by reason against `parser.py`, and Q1-Q3 against an independent
  Python computation. On the full July+August input (3,461,613 lines, 35 batches of
  100,000) all lines matched `parser.py` in every field and reason (26 malformed),
  and Q1 (288 rows), Q2 (20) and Q3 (1,369) were identical to the reference.

## Observations

Measured on the full input (section 7, median of three runs): **118.8 s at
B = 100,000 and 129.5 s at B = 500,000**, the fastest of the four engines at both
sizes (29,138 and 26,739 lines per second).

- MongoDB was the only engine that did not speed up with larger batches (+9%).
  Its per-batch work (insert, parse, `$merge`) grows with the batch and does not have
  a per-batch start-up cost to amortise. We did not profile the larger batch, so we
  cannot say whether memory pressure on the 1.5 GB WiredTiger cache we configured
  contributes.
- In an earlier profile of one 100,000-line batch the parse-and-`$merge` aggregation
  took about 16 s and the raw insert about 3 s, while deleting the batch's staging
  documents with `delete_many` took about 9 s. Dropping the staging collection
  instead costs almost nothing, which is why the pipeline drops it.
- Run-to-run spread was 10.3% (B = 100,000) and 7.4% (B = 500,000) of the median, larger
  than MapReduce's (under 2%); we did not investigate the cause.
- Setup is one 374 MB tarball and no sudo; every run cleans up its own collections
  after the timer, so repeated runs do not accumulate data.
- Writing the parser as aggregation expressions is the main cost of this backend: it
  is verbose, and an invalid date must be rejected by rebuilding it and comparing, but
  it keeps all parsing in the engine and gives a malformed reason for every line.
