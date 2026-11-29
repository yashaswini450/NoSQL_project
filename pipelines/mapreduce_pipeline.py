"""Batch parsing inside Hadoop, followed by five global query jobs.

No production query is calculated in the Python driver. It transports raw
lines, reads native outcomes for metadata, and returns Hadoop's final rows.
"""
from collections import Counter
import json
import os
from pathlib import Path
from pipelines.base import BaseETLPipeline
from pipelines.hadoop_runner import HadoopRunner, runtime_root


class MapReducePipeline(BaseETLPipeline):
    name = "mapreduce"

    def __init__(self, work_directory=None):
        """Accept a shared deployment's work location, independent of SQL or MongoDB."""
        configured = work_directory or os.environ.get("MAPREDUCE_WORK_DIR")
        self.work_directory = Path(configured).expanduser().resolve() if configured else runtime_root()/"member3-runs"

    def setup(self, run_id):
        super().setup(run_id)
        self.directory = self.work_directory/run_id
        self.directory.mkdir(parents=True, exist_ok=False)
        self.runner = HadoopRunner(self.directory)
        self.engine_versions = self.runner.versions
        self.parsed_batches = []
        self.batch_metadata = {}

    @staticmethod
    def _outcomes(directory):
        for part in sorted(Path(directory).glob("part-*")):
            with part.open(encoding="utf-8") as source:
                for line in source:
                    yield json.loads(line)

    def process_batch(self, batch_id, raw_lines):
        self.check_batch(batch_id, raw_lines)
        raw_file = self.directory/f"batch-{batch_id:06d}.log"
        with raw_file.open("wb") as destination:
            for line in raw_lines:
                data = line.encode("latin-1")
                destination.write(data)
                if not data.endswith(b"\n"):
                    destination.write(b"\n")  # Preserve a record boundary, not alter its fields.
        parsed = self.runner.run(f"parse-batch-{batch_id}", [raw_file],
                                 self.runner.task("parse", batch_id))
        counts = Counter()
        reasons = Counter()
        for outcome in self._outcomes(parsed):
            if outcome["batch_id"] != batch_id:
                raise RuntimeError("Unexpected batch ID in native parsing output")
            counts["input"] += 1
            if outcome["valid"]:
                counts["valid"] += 1
            else:
                counts["malformed"] += 1
                reasons[outcome["reason"]] += 1
        if counts["input"] != len(raw_lines):
            raise RuntimeError("Hadoop parsing output does not account for every input line")
        self.batch_metadata[batch_id] = {**counts, "malformed_reasons": dict(reasons)}
        self.parsed_batches.append(parsed)
        self._next_batch_id += 1
        raw_file.unlink()
        return counts["malformed"]

    def _query_job(self, name, inputs, mapper, reducer):
        return self.runner.run(name, inputs, self.runner.task(mapper), self.runner.task(reducer))

    @staticmethod
    def _results(directory, query):
        rows = []
        for part in sorted(Path(directory).glob("part-*")):
            with part.open(encoding="utf-8") as source:
                for line in source:
                    key, value = line.rstrip("\n").split("\t", 1)
                    if json.loads(key) != query:
                        raise RuntimeError(f"Unexpected query output in {directory}")
                    rows.append(json.loads(value))
        return rows

    def finalize(self):
        if self._finalized:
            raise ValueError("This run has already been finalized")
        if not self.parsed_batches:
            raise ValueError("No input records to process")
        q1 = self._query_job("q1-daily", self.parsed_batches, "q1-map", "q1-reduce")
        hosts = self._query_job("q2-hosts", self.parsed_batches, "q2-host-map", "q2-host-reduce")
        q2 = self._query_job("q2-resources", [hosts], "q2-resource-map", "q2-resource-reduce")
        error_hosts = self._query_job("q3-hosts", self.parsed_batches, "q3-host-map", "q3-host-reduce")
        q3 = self._query_job("q3-hours", [error_hosts], "q3-hour-map", "q3-hour-reduce")
        results = {"q1": self._results(q1, "q1"), "q2": self._results(q2, "q2"),
                   "q3": self._results(q3, "q3")}
        results["q1"].sort(key=lambda row: (row["log_date"], row["status_code"]))
        results["q3"].sort(key=lambda row: (row["log_date"], row["log_hour"]))
        self._finalized = True
        return results

    def teardown(self):
        if hasattr(self, "runner"):
            (self.directory/"jobs.json").write_text(json.dumps(self.runner.jobs, indent=2)+"\n")
