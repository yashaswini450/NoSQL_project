"""Pig-native raw parsing and global Q1-Q3; Python only transports files and final rows.

Per batch, one Pig script loads the unchanged raw lines (LF-only loader), parses them
with the Java UDF inside Pig, stages every outcome and counts malformed lines.
finalize() runs three separate Pig scripts (q1.pig, q2.pig, q3.pig) over ALL staged
batches, so distinct hosts and the top-20 ranking are global, never per batch.
"""
import json
import os
from pathlib import Path
import shutil

from parser import PARSER_VERSION
from pipelines.base import BaseETLPipeline
from pipelines.contracts import RESULT_COLUMNS
from pipelines.hadoop_runner import runtime_root
from pipelines.pig_runtime import NATIVE, OUTCOME_SCHEMA, PigRuntime, pig_path, render


def json_rows(directory):
    """Rows a Pig JsonStorage STORE wrote; its _SUCCESS marker proves the store completed."""
    directory = Path(directory)
    if not (directory/"_SUCCESS").is_file():
        raise RuntimeError(f"Pig did not complete the output {directory}")
    rows = []
    for part in sorted(directory.glob("part-*")):
        with part.open(encoding="utf-8") as source:
            rows.extend(json.loads(line) for line in source if line.strip())
    return rows


class PigPipeline(BaseETLPipeline):
    name = "pig"

    def __init__(self, work_directory=None):
        """Accept a shared deployment's work location, independent of SQL and other engines."""
        configured = work_directory or os.environ.get("PIG_WORK_DIR")
        self.work_directory = Path(configured).expanduser().resolve() if configured else runtime_root()/"pig-runs"

    def setup(self, run_id):
        super().setup(run_id)
        if PARSER_VERSION != "nasa-log-v2":
            raise RuntimeError("Pig parser must be updated and reverified for the new canonical parser version")
        self.runtime = PigRuntime()
        self.directory = self.work_directory/run_id
        pig_path(self.directory)  # Fail before timing if Pig cannot address this location literally.
        self.directory.mkdir(parents=True, exist_ok=False)
        self.udf_jar = self.runtime.build_udf()
        self.engine_versions = {**self.runtime.versions(), "mode": "Pig local (MapReduce LocalJobRunner)",
                                "parser": PARSER_VERSION}
        self.stages = []
        self.batch_metadata = {}
        self.parsed_batches = []

    def _pig(self, stage, template, values):
        """Render one native script into the run directory and execute it."""
        number = len(self.stages)+1
        script = self.directory/f"{number:03d}-{stage}.pig"
        log = script.with_suffix(".log")
        text = (NATIVE/template).read_text(encoding="utf-8")
        script.write_text(render(text, {**values, "outcome_schema": OUTCOME_SCHEMA}), encoding="utf-8")
        print(f"Pig {number}: {stage}; log={log}", flush=True)
        self.runtime.run_script(script, log, self.directory)
        self.stages.append({"stage": stage, "script": str(script), "log": str(log)})

    def process_batch(self, batch_id, raw_lines):
        self.check_batch(batch_id, raw_lines)
        name = f"batch-{batch_id:06d}"
        raw_file = self.directory/"raw"/f"{name}.log"
        raw_file.parent.mkdir(exist_ok=True)
        with raw_file.open("wb") as output:
            for line in raw_lines:
                data = line.encode("latin-1")
                output.write(data if data.endswith(b"\n") else data+b"\n")  # Preserve a record boundary only.
        parsed = self.directory/"parsed"/name
        totals = self.directory/"counts"/f"{name}-totals"
        reasons = self.directory/"counts"/f"{name}-reasons"
        self._pig(f"parse-batch-{batch_id}", "parse_batch.pig", {
            "udf_jar": pig_path(self.udf_jar), "raw_batch": pig_path(raw_file), "parsed_output": pig_path(parsed),
            "totals_output": pig_path(totals), "reasons_output": pig_path(reasons)})
        counted = json_rows(totals)
        if len(counted) != 1:
            raise RuntimeError(f"Pig did not return one batch total for batch {batch_id}")
        input_records, malformed = counted[0]["input_records"], counted[0]["malformed_records"]
        if input_records != len(raw_lines) or type(malformed) is not int or not 0 <= malformed <= input_records:
            raise RuntimeError("Pig parsing output does not account for every input line")
        rejection_reasons = {row["reason"]: row["records"] for row in json_rows(reasons)}
        if sum(rejection_reasons.values()) != malformed:
            raise RuntimeError("Pig malformed reasons do not add up to the malformed count")
        self.batch_metadata[batch_id] = {"input": input_records, "valid": input_records-malformed,
                                         "malformed": malformed, "malformed_reasons": rejection_reasons}
        self.parsed_batches.append(parsed)
        self._next_batch_id += 1
        raw_file.unlink()
        return malformed

    def _staged_batches(self):
        # Pig reads a comma-separated location list; pig_path forbids commas inside a path.
        return ",".join(pig_path(path) for path in self.parsed_batches)

    def finalize(self):
        if self._finalized:
            raise ValueError("This run has already been finalized")
        if not self.parsed_batches:
            raise ValueError("No input records to process")
        results = {}
        for query in RESULT_COLUMNS:
            output = self.directory/"results"/query
            self._pig(query, f"{query}.pig", {"parsed_batches": self._staged_batches(), "output": pig_path(output)})
            results[query] = json_rows(output)
        results["q1"].sort(key=lambda row: (row["log_date"], row["status_code"]))
        results["q2"].sort(key=lambda row: (-row["request_count"], row["resource_path"]))
        results["q3"].sort(key=lambda row: (row["log_date"], row["log_hour"]))
        self._finalized = True
        return results

    def export_parsed(self):
        """Diagnostic native output for field-by-field parser tests, not ETL input."""
        output = self.directory/"diagnostic"
        self._pig("inspect-parsed", "inspect_parsed.pig",
                  {"parsed_batches": self._staged_batches(), "output": pig_path(output)})
        return json_rows(output)

    def teardown(self):
        """Keep scripts, logs, counts and results; drop this run's bulky staged data."""
        if not hasattr(self, "stages"):
            return
        (self.directory/"stages.json").write_text(json.dumps(self.stages, indent=2)+"\n")
        if os.environ.get("PIG_KEEP_RUN_DATA") != "1":
            for folder in ("raw", "parsed", "pig-tmp"):
                shutil.rmtree(self.directory/folder, ignore_errors=True)
