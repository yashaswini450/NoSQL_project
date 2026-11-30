# 2. Parsing contract and batching (Shrey)

`parser.py` (version `nasa-log-v2`), `batcher.py`

## One parsing contract, implemented natively by every engine

`parser.py` is the specification and the test oracle. It is never called by the
controller; each engine implements the same rules inside itself:

| Engine | Where the rules run |
|---|---|
| Pig | Java UDF `nasa.pig.ParseLog` inside Pig, over a native LF-only loader |
| Hive | Java UDF `nasa.ParseLog` inside Hive, over a native LF-only input format |
| MapReduce | `parser.py` shipped to Hadoop Streaming parse tasks |
| MongoDB | `$regexFind`/`$dateFromString` aggregation expressions |

Pig and Hive share one JVM port of the rules (`pipelines/hive_native/NasaParser.java`),
so the two JVM engines execute identical parsing code. Every adapter refuses to start
if `PARSER_VERSION` is not the version it was verified against, so a rule change cannot
silently desynchronise the engines.

A line is parsed in four checks; the first failing check names the malformed reason:

| Check | Rule | Reason if it fails |
|---|---|---|
| Envelope | Strip one trailing LF, then one CR. Only ASCII and TAB allowed (no other control or non-ASCII bytes). `host ident user [timestamp] "request" status [bytes]`, fields separated by spaces/tabs, status exactly 3 digits, bytes optional. The request is everything between the first and the *last* quote before the status, so stray quotes inside a URL survive. | `invalid_envelope` |
| Timestamp | `dd/Mon/yyyy:HH:MM:SS ±hhmm`, a real calendar date and time (no 31 June, 29 Feb 1995, hour 24, second 60), month case-insensitive, offset hours <= 23 and minutes <= 59. | `invalid_timestamp` |
| Request | `METHOD resource [HTTP/x.y]`, method alphabetic (stored upper-case), protocol optional and case-insensitive; outer spaces/tabs trimmed, inner spacing of the resource preserved. | `invalid_request` |
| Bytes | missing or `-` means 0; otherwise digits only, leading zeros allowed, at most 2^63-1. | `invalid_bytes` |

Output: the nine required fields `host, timestamp, log_date, log_hour, http_method,
resource_path, protocol_version, status_code, bytes_transferred`.

Design decisions:

- **Server-local time.** `log_date`/`log_hour` are taken exactly as recorded; the
  offset is validated but never applied. Converting to UTC would move requests near
  midnight into another day, and engines convert time zones differently.
- **Missing protocol stays null** (HTTP/0.9-style requests are valid); it is not
  invented as `HTTP/1.0`.
- **Malformed lines are counted, never dropped.** They count towards the batch size
  and the run's record total, are stored per batch with their reason, and are
  excluded from Q1-Q3. The official July+August input has 3,461,613 records.

## Batching

`batcher.iter_batches(paths, B)` streams the input files as one continuous sequence of
raw lines and yields `Batch(batch_id, lines)`:

- A batch is **B raw input lines**, valid or malformed. IDs start at 1 and increase
  by 1 across file boundaries (July then August), so only the last batch can be
  short; it is still a valid batch.
- `average batch size = total records / number of nonempty batches`.
- Files are decoded as Latin-1, so every byte maps to exactly one character and no
  input byte can crash the reader; non-ASCII lines simply reach the engine and are
  rejected there as `invalid_envelope`.
- Only LF ends a record. A bare CR inside a line stays in that line (the line count
  equals `wc -l`, plus a final unterminated line if present); the Pig and Hive loaders
  and the MapReduce job configuration apply the same LF-only rule natively.
- At most B lines are in memory; July alone is about 200 MB uncompressed.
- While reading, the batcher computes each file's sha256 and record count; these go
  into the run metadata so equivalence checks can prove two runs read identical input.

For the official files (July 1,891,715 records, August 1,569,898; total 3,461,613):

| B | Batches K | Last batch | Average batch size |
|---:|---:|---:|---:|
| 100,000 | 35 | 61,613 | 98,903.23 |
| 500,000 | 7 | 461,613 | 494,516.14 |

At B = 100,000, batch 19 holds July's last 91,715 lines and August's first 8,285 lines:
batches span the file boundary instead of creating a second partial batch.

Final Q1-Q3 results always cover batches 1..K and are stored at `batch_id = K`.
