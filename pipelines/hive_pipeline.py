"""Hive-native raw parsing and global analytics; Python transports final rows only."""
import hashlib
import json
import os
from pathlib import Path
import re

from pipelines.base import BaseETLPipeline
from pipelines.contracts import RESULT_COLUMNS
from pipelines.hadoop_runner import runtime_root
from pipelines.hive_runtime import HiveRuntime
from parser import PARSER_VERSION

PARSED_COLUMNS = ("valid boolean, reason string, host string, `timestamp` string, log_date string, "
                  "log_hour int, http_method string, resource_path string, protocol_version string, "
                  "status_code int, bytes_transferred bigint")
TYPES = {"q1": "log_date string, status_code int, request_count bigint, total_bytes bigint",
         "q2": "resource_path string, request_count bigint, total_bytes bigint, distinct_host_count bigint",
         "q3": "log_date string, log_hour int, error_request_count bigint, total_request_count bigint, "
               "error_rate double, distinct_error_hosts bigint"}


def sql_path(path):
    """Hive escapes a path itself; pre-encoded file URIs would double-escape spaces."""
    value = str(path)
    if any(ord(character) < 32 for character in value):
        raise ValueError("Hive paths cannot contain control characters")
    return "'"+value.replace("\\", "\\\\").replace("'", "\\'")+"'"


class HivePipeline(BaseETLPipeline):
    name = "hive"

    def setup(self, run_id):
        super().setup(run_id)
        if PARSER_VERSION != "nasa-log-v2":
            raise RuntimeError("Hive parser must be updated and reverified for the new canonical parser version")
        root = Path(os.environ.get("HIVE_WORK_DIR", runtime_root()/"hive-runs")).expanduser().resolve()
        self.directory = root/run_id
        self.directory.mkdir(parents=True, exist_ok=False)
        self.runtime = HiveRuntime()
        self.runtime.ensure_started()
        self.jar = self.runtime.build_udf()
        self.database = "nasa_"+hashlib.sha256(run_id.encode()).hexdigest()[:32]
        self.commands = []
        self.batch_metadata = {}
        mode = "HiveServer2 (configured service)" if self.runtime.external else "HiveServer2 / Tez local"
        self.engine_versions = {"hive": self.runtime.version, "mode": mode, "parser": "nasa-log-v2"}
        self._sql("setup", f"""
CREATE DATABASE {self.database} LOCATION {sql_path(self.directory/'warehouse')};
USE {self.database};
CREATE TABLE raw_logs (raw string) PARTITIONED BY (batch_id int)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES ('input.regex'='(?s)(.*)')
STORED AS INPUTFORMAT 'nasa.LfTextInputFormat'
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat';
CREATE TABLE parsed_logs ({PARSED_COLUMNS}) PARTITIONED BY (batch_id int) STORED AS ORC;
""", use_database=False)

    def _sql(self, stage, statement, use_database=True):
        number = len(self.commands)+1
        script = self.directory/f"{number:03d}-{stage}.sql"
        log = script.with_suffix(".log")
        prefix = f"SET hive.jar.directory={self.runtime.home/'lib'};\n"
        prefix += f"SET hive.user.install.directory={self.runtime.state/'installed-jars'};\n"
        prefix += f"ADD JAR {self.jar.as_uri()};\n"
        if use_database:
            prefix += f"USE {self.database};\n"
        prefix += "CREATE TEMPORARY FUNCTION nasa_parse AS 'nasa.ParseLog';\n"
        script.write_text(prefix+statement+"\n", encoding="utf-8")
        print(f"Hive {number}: {stage}; log={log}", flush=True)
        self.runtime.beeline(script, log)
        self.commands.append({"stage": stage, "script": str(script), "log": str(log)})
        return log

    def process_batch(self, batch_id, raw_lines):
        self.check_batch(batch_id, raw_lines)
        source = self.directory/f"batch-{batch_id:06d}.log"
        with source.open("wb") as output:
            for line in raw_lines:
                data = line.encode("latin-1")
                output.write(data if data.endswith(b"\n") else data+b"\n")
        fields = "valid,reason,host,`timestamp`,log_date,log_hour,http_method,resource_path,protocol_version,status_code,bytes_transferred"
        projected = ",".join("p."+field for field in fields.split(","))
        log = self._sql(f"parse-batch-{batch_id}", f"""
LOAD DATA LOCAL INPATH {sql_path(source)} INTO TABLE raw_logs PARTITION(batch_id={batch_id});
INSERT INTO TABLE parsed_logs PARTITION(batch_id={batch_id})
SELECT {projected} FROM (SELECT nasa_parse(raw) AS p FROM raw_logs WHERE batch_id={batch_id}) outcomes;
SELECT COUNT(*) FROM parsed_logs WHERE batch_id={batch_id} AND NOT valid;
""")
        counts = [int(line.strip()) for line in log.read_text().splitlines() if re.fullmatch(r"[0-9]+", line.strip())]
        if len(counts) != 1 or not 0 <= counts[0] <= len(raw_lines):
            raise RuntimeError(f"Hive did not return one valid malformed count; inspect {log}")
        bad = counts[0]
        self.batch_metadata[batch_id] = {"input": len(raw_lines), "valid": len(raw_lines)-bad, "malformed": bad}
        self._next_batch_id += 1
        source.unlink()
        return bad

    def _output_table(self, name, columns):
        return (f"CREATE EXTERNAL TABLE {name} ({columns}) "
                "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe' STORED AS TEXTFILE "
                f"LOCATION {sql_path(self.directory/name)};\n")

    def _rows(self, name):
        files = [path for path in (self.directory/name).iterdir()
                 if path.is_file() and not path.name.startswith((".", "_"))]
        rows = []
        for path in sorted(files):
            with path.open(encoding="utf-8") as source:
                rows.extend(json.loads(line) for line in source if line.strip())
        return rows

    def finalize(self):
        if self._finalized:
            raise ValueError("This run has already been finalized")
        if self._next_batch_id == 1:
            raise ValueError("No input records to process")
        native = Path(__file__).parent/"hive_native"
        for query in RESULT_COLUMNS:
            statement = self._output_table(query, TYPES[query])+(native/(query+".sql")).read_text()
            self._sql(query, statement)
        results = {query: self._rows(query) for query in RESULT_COLUMNS}
        results["q1"].sort(key=lambda row: (row["log_date"], row["status_code"]))
        results["q2"].sort(key=lambda row: (-row["request_count"], row["resource_path"]))
        results["q3"].sort(key=lambda row: (row["log_date"], row["log_hour"]))
        self._finalized = True
        return results

    def export_parsed(self):
        """Diagnostic native output for field-by-field parser tests, not ETL input."""
        self._sql("inspect-parsed", self._output_table("diagnostic", PARSED_COLUMNS)+
                  "INSERT OVERWRITE TABLE diagnostic SELECT valid,reason,host,`timestamp`,log_date,log_hour,"
                  "http_method,resource_path,protocol_version,status_code,bytes_transferred FROM parsed_logs;")
        return self._rows("diagnostic")

    def teardown(self):
        if hasattr(self, "commands"):
            (self.directory/"commands.json").write_text(json.dumps(self.commands, indent=2)+"\n")
