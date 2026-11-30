"""Measured backend comparison: every backend x batch size x repetition (Member 2).

python scripts/run_experiments.py --input ~/nasa-data/NASA_access_log_Jul95 ~/nasa-data/NASA_access_log_Aug95
python scripts/run_experiments.py --input ... --pipelines mongodb mapreduce --plan-only
python scripts/run_experiments.py --input ... --output-dir .etl-runs/experiments/final --resume

Fairness rules (plan.md, integration gate 4):
  * one machine, one run at a time; every run is a fresh `python main.py` process
  * the same raw files and the same batch size for every backend in a block
  * backend order rotates each repetition, so no backend is always first or last
  * before each batch-size block the input files are read once (untimed), so every
    run starts with the same warm OS file cache
  * each backend needs N successful runs per batch size (default 3); failed attempts
    are retried, kept in the log and never enter the medians
  * runtimes come from PostgreSQL (t_start -> final COMMIT), as in the reporter
  * afterwards every successful run is compared with the block's first successful
    run (sources, parser version, per-batch counts, every Q1-Q3 column)

Outputs in --output-dir: experiment.json (complete state, also used by --resume),
attempts.csv (one line per attempt), summary.md (tables for the report), logs/.
"""
import argparse
import csv
from contextlib import redirect_stdout
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from db.postgres_loader import DEFAULT_PG_DSN, RelationalResultLoader  # noqa: E402
from db.verify_runs import compare_runs, run_metadata  # noqa: E402

ALL_PIPELINES = ["mongodb", "mapreduce", "pig", "hive"]
SUCCESS_LINE = re.compile(r"^SUCCESS run_id=(?P<run_id>[0-9a-f]{32}) .*runtime=(?P<runtime>[0-9.]+)s$", re.M)
STATE_VERSION = 1


# --------------------------------------------------------------------------- planning
def build_schedule(pipelines, batch_sizes, repetitions):
    """Cells in execution order; the backend order rotates by one each repetition."""
    cells = []
    for batch_size in batch_sizes:
        for repetition in range(1, repetitions+1):
            shift = (repetition-1) % len(pipelines)
            for position, pipeline in enumerate(pipelines[shift:]+pipelines[:shift], 1):
                cells.append({"batch_size": batch_size, "repetition": repetition,
                              "position": position, "pipeline": pipeline})
    return cells


def cell_key(cell):
    return f"{cell['pipeline']}|{cell['batch_size']}|{cell['repetition']}"


# --------------------------------------------------------------------------- environment
def _read(path):
    try:
        return Path(path).read_text(errors="replace")
    except OSError:
        return ""


def machine_info():
    cpu = re.search(r"^model name\s*:\s*(.+)$", _read("/proc/cpuinfo"), re.M)
    memory = re.search(r"^MemTotal:\s*([0-9]+) kB", _read("/proc/meminfo"), re.M)
    info = {"platform": platform.platform(), "python": platform.python_version(),
            "cpu": cpu[1].strip() if cpu else platform.processor(), "logical_cpus": os.cpu_count(),
            "memory_gib": round(int(memory[1])/1024/1024, 1) if memory else None,
            "wsl": "microsoft" in platform.release().lower()}
    try:
        info["git_commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
        info["git_dirty"] = bool(subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"],
                                                         cwd=ROOT, text=True).strip())
    except (OSError, subprocess.CalledProcessError):
        info["git_commit"] = None
    return info


def warm_file_cache(paths):
    """Read the inputs once (untimed) so every run in a block starts with a warm cache."""
    total = 0
    for path in paths:
        with open(path, "rb") as source:
            while chunk := source.read(8 << 20):
                total += len(chunk)
    return total


def preflight(pipeline):
    """Can the controller import and construct this backend? (Native checks run in setup.)"""
    code = f"from main import load_pipeline; load_pipeline({pipeline!r})"
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True)
    lines = (done.stderr or done.stdout).strip().splitlines()
    return done.returncode == 0, (lines[-1] if lines else "")


# --------------------------------------------------------------------------- state
def save_state(state, directory):
    target = directory/"experiment.json"
    temporary = target.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(state, indent=2, default=str)+"\n", encoding="utf-8")
    os.replace(temporary, target)
    with (directory/"attempts.csv").open("w", newline="", encoding="utf-8") as output:
        fields = ["seq", "batch_size", "repetition", "position", "pipeline", "attempt", "status", "run_id",
                  "runtime_seconds", "wall_seconds", "returncode", "started_at", "log", "error"]
        writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(state["attempts"])


def load_state(directory, config):
    state = json.loads((directory/"experiment.json").read_text(encoding="utf-8"))
    if state.get("state_version") != STATE_VERSION or state["config"] != config:
        raise SystemExit("error: --resume needs the same --input, --pipelines, --batch-sizes, "
                         "--repetitions and --dsn as the saved experiment")
    return state


# --------------------------------------------------------------------------- one attempt
def run_attempt(cell, attempt, seq, args, directory):
    log = directory/"logs"/f"{seq:03d}-B{cell['batch_size']}-r{cell['repetition']}-{cell['pipeline']}-a{attempt}.log"
    command = [sys.executable, str(ROOT/"main.py"), "--pipeline", cell["pipeline"],
               "--batch-size", str(cell["batch_size"]), "--dsn", args.dsn, "--input", *args.input]
    record = {**cell, "seq": seq, "attempt": attempt, "log": str(log.relative_to(directory)),
              "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    print(f"[{seq:03d}] B={cell['batch_size']:,} rep {cell['repetition']} #{cell['position']} "
          f"{cell['pipeline']} (attempt {attempt}) ...", end=" ", flush=True)
    started = time.perf_counter()
    try:
        with log.open("w", encoding="utf-8") as output:
            done = subprocess.run(command, cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
                                  timeout=args.timeout_minutes*60 if args.timeout_minutes else None)
        record["returncode"] = done.returncode
    except subprocess.TimeoutExpired:
        record["returncode"] = None
        record["error"] = f"timed out after {args.timeout_minutes} minutes"
    record["wall_seconds"] = round(time.perf_counter()-started, 2)
    text = log.read_text(encoding="utf-8", errors="replace")
    match = SUCCESS_LINE.search(text)
    if record["returncode"] == 0 and match:
        record.update(status="SUCCESS", run_id=match["run_id"])
        print(f"OK {float(match['runtime']):.1f}s run_id={match['run_id']}", flush=True)
    else:
        tail = [line for line in text.strip().splitlines() if line.strip()][-3:]
        record.setdefault("error", " | ".join(tail)[-500:] or f"exit code {record['returncode']}")
        record["status"] = "FAILED"
        print(f"FAILED ({record['error'][:120]})", flush=True)
    return record


# --------------------------------------------------------------------------- analysis
def attach_sql_metadata(state, loader):
    """Authoritative runtime and accounting of each successful attempt, from PostgreSQL."""
    for attempt in state["attempts"]:
        if attempt["status"] != "SUCCESS" or "records" in attempt:
            continue
        try:
            meta = run_metadata(loader, attempt["run_id"])
        except ValueError as error:
            attempt.update(status="FAILED", error=f"not found in PostgreSQL: {error}")
            continue
        finally:
            loader.conn.rollback()
        if meta["status"] != "SUCCESS":
            attempt.update(status="FAILED", error=f"stored status is {meta['status']}")
            continue
        attempt.update(runtime_seconds=float(meta["runtime_seconds"]), batches=meta["total_batches"],
                       records=meta["total_records_processed"], malformed=meta["malformed_record_count"],
                       avg_batch_size=float(meta["avg_batch_size"]),
                       engine=meta["config"].get("engine"), parser_version=meta["config"].get("parser_version"),
                       sources=meta["config"].get("sources"))


def check_equivalence(state, loader):
    """Compare each successful run with the first successful run of its batch size."""
    checks = []
    for batch_size in state["config"]["batch_sizes"]:
        runs = [a for a in state["attempts"] if a["status"] == "SUCCESS" and a["batch_size"] == batch_size]
        for other in runs[1:]:
            entry = {"batch_size": batch_size, "baseline": runs[0]["run_id"], "baseline_pipeline": runs[0]["pipeline"],
                     "other": other["run_id"], "other_pipeline": other["pipeline"]}
            output = io.StringIO()
            try:
                with redirect_stdout(output):
                    entry["equivalent"] = compare_runs(loader, runs[0]["run_id"], other["run_id"])
            except ValueError as error:
                entry.update(equivalent=False, reason=str(error))
            finally:
                loader.conn.rollback()
            if not entry["equivalent"]:
                entry["detail"] = output.getvalue().strip().splitlines()
            checks.append(entry)
    return checks


def summarise(state):
    rows = []
    for batch_size in state["config"]["batch_sizes"]:
        for pipeline in state["config"]["pipelines"]:
            ok = [a for a in state["attempts"] if a["pipeline"] == pipeline and a["batch_size"] == batch_size
                  and a["status"] == "SUCCESS" and "runtime_seconds" in a]
            failed = [a for a in state["attempts"] if a["pipeline"] == pipeline and a["batch_size"] == batch_size
                      and a["status"] == "FAILED"]
            times = [a["runtime_seconds"] for a in ok]
            row = {"batch_size": batch_size, "pipeline": pipeline, "successful_runs": len(ok),
                   "failed_attempts": len(failed), "runtimes": times}
            if times:
                median = statistics.median(times)
                row.update(median_seconds=round(median, 2), min_seconds=round(min(times), 2),
                           max_seconds=round(max(times), 2), records=ok[0]["records"],
                           batches=ok[0]["batches"], malformed=ok[0]["malformed"],
                           avg_batch_size=ok[0]["avg_batch_size"],
                           records_per_second=round(ok[0]["records"]/median) if median else None,
                           engine=ok[0].get("engine"))
            rows.append(row)
    return rows


def write_markdown(state, directory):
    env, config = state["machine"], state["config"]
    lines = ["# Backend comparison", "",
             f"Generated {datetime.now(timezone.utc).isoformat(timespec='seconds')} by scripts/run_experiments.py.", "",
             "## Environment (all backends on this one machine)", "",
             "| Item | Value |", "|---|---|",
             f"| CPU | {env.get('cpu')} ({env.get('logical_cpus')} logical CPUs) |",
             f"| Memory visible to the run | {env.get('memory_gib')} GiB |",
             f"| OS | {env.get('platform')}{' (WSL2)' if env.get('wsl') else ''} |",
             f"| Python | {env.get('python')} |",
             f"| Code | {env.get('git_commit')}{' (uncommitted changes)' if env.get('git_dirty') else ''} |",
             f"| Input | {', '.join(Path(p).name for p in config['inputs'])} |", ""]
    sources = next((a["sources"] for a in state["attempts"] if a.get("sources")), None)
    if sources:
        lines += ["| File | Lines | sha256 |", "|---|---:|---|"]
        lines += [f"| {s['name']} | {int(s['records']):,} | `{s['sha256']}` |" for s in sources]
        lines.append("")
    if state.get("unavailable"):
        lines += ["Not measured (unavailable): " + ", ".join(f"{k} ({v})" for k, v in state["unavailable"].items()), ""]
    lines += ["## Runtime (t_start -> final PostgreSQL COMMIT)", "",
              f"Median of {config['repetitions']} successful runs per backend and batch size; "
              "backend order rotated each repetition; failed attempts excluded.", "",
              "| Batch size | Backend | Median s | Min s | Max s | Runs | Failed | Records/s | Batches | Avg batch | Malformed | Engine |",
              "|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"]
    for row in state["summary"]:
        if "median_seconds" not in row:
            lines.append(f"| {row['batch_size']:,} | {row['pipeline']} | - | - | - | 0 | {row['failed_attempts']} "
                         "| - | - | - | - | - |")
            continue
        engine = ", ".join(f"{k} {v}" for k, v in (row.get("engine") or {}).items())
        lines.append(f"| {row['batch_size']:,} | {row['pipeline']} | {row['median_seconds']:.2f} | "
                     f"{row['min_seconds']:.2f} | {row['max_seconds']:.2f} | {row['successful_runs']} | "
                     f"{row['failed_attempts']} | {row['records_per_second'] or 0:,} | {row['batches']} | "
                     f"{row['avg_batch_size']:,.2f} | {row['malformed']:,} | {engine} |")
    checks = state.get("equivalence", [])
    passed = sum(c["equivalent"] for c in checks)
    lines += ["", "## Result equivalence", "",
              f"{passed}/{len(checks)} successful runs matched the first successful run of their batch size "
              "(sources and sha256, parser version, per-batch counts, every Q1-Q3 column; error_rate within 1e-9).", ""]
    for check in checks:
        if not check["equivalent"]:
            lines.append(f"- DIFFERENT: {check['other_pipeline']} {check['other']} vs {check['baseline_pipeline']} "
                         f"{check['baseline']} (B={check['batch_size']:,}): {check.get('reason') or '; '.join(check.get('detail', []))}")
    failures = [a for a in state["attempts"] if a["status"] == "FAILED"]
    lines += ["", "## Failed attempts (kept separate, not in the medians)", ""]
    if failures:
        lines += ["| # | Batch size | Backend | Rep | Attempt | Error | Log |", "|---:|---:|---|---:|---:|---|---|"]
        lines += [f"| {a['seq']} | {a['batch_size']:,} | {a['pipeline']} | {a['repetition']} | {a['attempt']} | "
                  f"{str(a.get('error', '')).replace('|', '/')[:150]} | {a['log']} |" for a in failures]
    else:
        lines.append("None.")
    lines += ["", "## Execution order", "",
              "| # | Batch size | Rep | Order | Backend | Status | Runtime s | Run ID |",
              "|---:|---:|---:|---:|---|---|---:|---|"]
    for a in state["attempts"]:
        runtime = f"{a['runtime_seconds']:.2f}" if "runtime_seconds" in a else "-"
        lines.append(f"| {a['seq']} | {a['batch_size']:,} | {a['repetition']} | {a['position']} | {a['pipeline']} | "
                     f"{a['status']} | {runtime} | {a.get('run_id', '-')} |")
    (directory/"summary.md").write_text("\n".join(lines)+"\n", encoding="utf-8")


# --------------------------------------------------------------------------- main
def build_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", nargs="+", required=True, help="unchanged raw NASA files, in order (Jul95 Aug95)")
    parser.add_argument("--pipelines", nargs="+", choices=ALL_PIPELINES, default=ALL_PIPELINES)
    parser.add_argument("--batch-sizes", nargs="+", type=int, default=[100000, 500000])
    parser.add_argument("--repetitions", type=int, default=3, help="successful runs per backend and batch size")
    parser.add_argument("--max-attempts", type=int, default=3, help="attempts per repetition before giving up")
    parser.add_argument("--dsn", default=DEFAULT_PG_DSN, help="PostgreSQL DSN, or set POSTGRES_DSN")
    parser.add_argument("--output-dir", type=Path, help="default .etl-runs/experiments/<UTC timestamp>")
    parser.add_argument("--resume", action="store_true", help="continue the experiment saved in --output-dir")
    parser.add_argument("--skip-unavailable", action="store_true",
                        help="leave out backends whose adapter/dependency is missing instead of stopping")
    parser.add_argument("--pause-seconds", type=float, default=10, help="idle time between runs (default 10)")
    parser.add_argument("--timeout-minutes", type=float, help="kill a run that takes longer than this")
    parser.add_argument("--no-warmup", action="store_true", help="do not pre-read the input before each block")
    parser.add_argument("--plan-only", action="store_true", help="print the run order and exit")
    return parser


def main():
    parser = build_arg_parser()
    args = parser.parse_args()
    args.input = [str(Path(p).expanduser().resolve()) for p in args.input]
    if any(not Path(p).is_file() for p in args.input):
        parser.error("every --input must be an existing file")
    if args.repetitions < 1 or args.max_attempts < 1 or any(b <= 0 for b in args.batch_sizes):
        parser.error("--repetitions, --max-attempts and --batch-sizes must be positive")
    if len(set(args.pipelines)) != len(args.pipelines) or len(set(args.batch_sizes)) != len(args.batch_sizes):
        parser.error("--pipelines and --batch-sizes must not repeat")

    schedule = build_schedule(args.pipelines, args.batch_sizes, args.repetitions)
    if args.plan_only:
        for seq, cell in enumerate(schedule, 1):
            print(f"{seq:3d}. B={cell['batch_size']:>9,}  rep {cell['repetition']}  #{cell['position']}  {cell['pipeline']}")
        return 0

    config = {"inputs": args.input, "pipelines": args.pipelines, "batch_sizes": args.batch_sizes,
              "repetitions": args.repetitions, "dsn": args.dsn}
    directory = args.output_dir or ROOT/".etl-runs"/"experiments"/datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    directory = directory.expanduser().resolve()
    if args.resume:
        if not (directory/"experiment.json").is_file():
            parser.error(f"--resume: no experiment.json in {directory}")
        state = load_state(directory, config)
    else:
        if (directory/"experiment.json").exists():
            parser.error(f"{directory} already holds an experiment; use --resume or another --output-dir")
        state = {"state_version": STATE_VERSION, "config": config, "machine": machine_info(),
                 "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                 "attempts": [], "unavailable": {}}
    (directory/"logs").mkdir(parents=True, exist_ok=True)
    print(f"Experiment directory: {directory}")

    for pipeline in args.pipelines:
        if pipeline in state["unavailable"]:
            continue
        ok, reason = preflight(pipeline)
        if not ok:
            if not args.skip_unavailable:
                parser.exit(2, f"error: backend {pipeline} is unavailable: {reason}\n"
                               "Install it, or pass --skip-unavailable to measure the others.\n")
            state["unavailable"][pipeline] = reason
            print(f"[skip] {pipeline}: {reason}")
    save_state(state, directory)

    done = {cell_key(a) for a in state["attempts"] if a["status"] == "SUCCESS"}
    gave_up = {a["pipeline"] for a in state["attempts"] if a.get("gave_up")}
    warmed = set()
    for cell in schedule:
        pipeline = cell["pipeline"]
        if cell_key(cell) in done or pipeline in state["unavailable"] or pipeline in gave_up:
            continue
        if cell["batch_size"] not in warmed and not args.no_warmup:
            size = warm_file_cache(args.input)
            print(f"-- batch size {cell['batch_size']:,}: input pre-read ({size/2**20:,.0f} MiB, untimed)")
            warmed.add(cell["batch_size"])
        previous = [a for a in state["attempts"] if cell_key(a) == cell_key(cell)]
        succeeded = False
        for attempt in range(len(previous)+1, args.max_attempts+1):
            if state["attempts"]:
                time.sleep(args.pause_seconds)
            record = run_attempt(cell, attempt, len(state["attempts"])+1, args, directory)
            state["attempts"].append(record)
            save_state(state, directory)
            if record["status"] == "SUCCESS":
                succeeded = True
                break
        if not succeeded:
            # Never silently drop a backend: mark it and stop spending hours on it.
            mine = [a for a in state["attempts"] if cell_key(a) == cell_key(cell)]
            mine[-1]["gave_up"] = True
            gave_up.add(pipeline)
            save_state(state, directory)
            print(f"[gave up] {pipeline}: {len(mine)} failed attempts for B={cell['batch_size']:,} "
                  f"rep {cell['repetition']}; its remaining runs are skipped")

    loader = RelationalResultLoader(pg_dsn=args.dsn)
    try:
        attach_sql_metadata(state, loader)
        state["equivalence"] = check_equivalence(state, loader)
    finally:
        loader.close()
    state["summary"] = summarise(state)
    state["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    save_state(state, directory)
    write_markdown(state, directory)
    print((directory/"summary.md").read_text(encoding="utf-8"))
    complete = all(row["successful_runs"] >= args.repetitions for row in state["summary"]
                   if row["pipeline"] not in state["unavailable"])
    equivalent = all(check["equivalent"] for check in state["equivalence"])
    return 0 if complete and equivalent and not state["unavailable"] else 1


if __name__ == "__main__":
    sys.exit(main())
