"""Isolated Apache Pig runtime (local mode). Run: python -m pipelines.pig_runtime check."""
import argparse
try:
    import fcntl
except ImportError:  # Script rendering stays importable (and unit-testable) on Windows.
    fcntl = None
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import uuid

from pipelines.hadoop_runner import runtime_root, shuffle_directory
from pipelines.timeouts import command_timeout

NATIVE = Path(__file__).resolve().parent/"pig_native"
# One JVM port of the canonical parser, shared with Hive, so both JVM engines parse identically.
PARSER_SOURCE = Path(__file__).resolve().parent/"hive_native"/"NasaParser.java"
OUTCOME_SCHEMA = ("valid:boolean, reason:chararray, host:chararray, request_time:chararray, "
                  "log_date:chararray, log_hour:int, http_method:chararray, resource_path:chararray, "
                  "protocol_version:chararray, status_code:int, bytes_transferred:long")
# Pig substitutes $parameters, splits LOAD locations on commas and Hadoop expands globs,
# so such characters would silently change which files a script reads or writes.
UNSAFE_PATH = re.compile(r"""[\x00-\x1f\x7f$'"\\,{}\[\]*?]""")
PLACEHOLDER = re.compile(r"\$([a-z_]+)")


def pig_path(path):
    """Return a path that Pig and Hadoop will read literally inside a quoted Pig string."""
    value = str(path)
    if not value or UNSAFE_PATH.search(value):
        raise ValueError("Pig paths cannot contain quotes, backslashes, commas, '$', glob or control "
                         f"characters: {value!r}; set PIG_WORK_DIR to a plain directory")
    return value


def render(template, values):
    """Fill a native script's $placeholders; every placeholder must be known and every value used."""
    names = set(PLACEHOLDER.findall(template))
    if names != set(values):
        raise ValueError(f"Pig script placeholders {sorted(names)} do not match the values {sorted(values)}")
    return PLACEHOLDER.sub(lambda match: values[match[1]], template)


class PigRuntime:
    def __init__(self):
        if not sys.platform.startswith("linux") or fcntl is None:
            raise RuntimeError("Native Pig runtime requires Linux/WSL; run this command inside WSL")
        root = runtime_root()
        self.home = Path(os.environ.get("PIG_HOME", root/"pig")).expanduser().resolve()
        self.java_home = Path(os.environ.get("PIG_JAVA_HOME", root/"java8")).expanduser().resolve()
        self.hadoop_home = Path(os.environ.get("PIG_HADOOP_HOME", root/"pig-hadoop")).expanduser().resolve()
        self.state = Path(os.environ.get("PIG_STATE_DIR", root/"pig-state")).expanduser().resolve()
        self.java = self.java_home/"bin/java"
        cores = sorted(self.home.glob("pig-*-core-h3.jar"))
        if (not self.java.is_file() or not (self.java_home/"bin/javac").is_file() or len(cores) != 1
                or not (self.hadoop_home/"share/hadoop/common").is_dir()):
            raise RuntimeError("Pig runtime is missing; run python scripts/setup_pig.py or configure "
                               "PIG_HOME/PIG_JAVA_HOME/PIG_HADOOP_HOME")
        # Pig 0.18.0's bundled hadoop3-runtime lacks commons-lang3, so Pig runs on a full Hadoop 3.3.6.
        # Order as in bin/pig with an external Hadoop: Hadoop's classpath, then Pig's entries.
        hadoop_folders = ["common/*", "common/lib/*", "hdfs/*", "hdfs/lib/*",
                          "mapreduce/*", "yarn/*", "yarn/lib/*"]
        entries = [self.hadoop_home/"etc/hadoop", *(self.hadoop_home/"share/hadoop"/f for f in hadoop_folders),
                   self.home/"conf", self.home/"lib/*", cores[0], self.home/"lib/h3/*"]
        self.classpath = os.pathsep.join(map(str, entries))
        self.heap_mb = int(os.environ.get("PIG_HEAPSIZE", "1024"))

    def _capture(self, *arguments):
        """Run a short JVM command in the runtime's own directory (Pig may write log files to its cwd)."""
        self.state.mkdir(parents=True, exist_ok=True)
        completed = subprocess.run([str(self.java), *arguments], capture_output=True, text=True, cwd=self.state,
                                   timeout=command_timeout("PIG_HEALTH_TIMEOUT_SECONDS", 120))
        if completed.returncode:
            raise RuntimeError(f"Pig dependency check failed: {' '.join(arguments)}\n{completed.stdout}{completed.stderr}")
        return completed.stdout+completed.stderr

    def versions(self):
        """Fast startup check before timing: the JVM, Pig and its Hadoop all load from this classpath."""
        pig = re.search(r"Apache Pig version \S+", self._capture("-cp", self.classpath, "org.apache.pig.Main", "-version"))
        hadoop = re.search(r"^Hadoop \S+", self._capture("-cp", self.classpath, "org.apache.hadoop.util.VersionInfo"),
                           re.MULTILINE)
        java = self._capture("-version").splitlines()
        if pig is None or hadoop is None or not java:
            raise RuntimeError("Pig, Hadoop or Java did not report a version; inspect the Pig installation")
        return {"pig": pig[0], "hadoop": hadoop[0], "java": java[0]}

    def build_udf(self):
        """Compile the parsing UDF and LF-only loader once per source version."""
        sources = [PARSER_SOURCE, *sorted(NATIVE.glob("*.java"))]
        digest = hashlib.sha256()
        for source in sources:
            digest.update(source.name.encode()+b"\0"+source.read_bytes())
        directory = self.state/"udf"/digest.hexdigest()
        jar = directory/"nasa-pig.jar"
        directory.mkdir(parents=True, exist_ok=True)
        with (directory/"build.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not jar.exists():
                classes = directory/"classes"
                shutil.rmtree(classes, ignore_errors=True)
                classes.mkdir()
                subprocess.run([str(self.java_home/"bin/javac"), "-encoding", "UTF-8", "-cp", self.classpath,
                                "-d", str(classes), *map(str, sources)], check=True)
                building = directory/"nasa-pig.building.jar"
                subprocess.run([str(self.java_home/"bin/jar"), "cf", str(building), "-C", str(classes), "."], check=True)
                building.replace(jar)
        return jar

    def run_script(self, script, log, work_directory):
        """Execute one Pig Latin script in local mode; native failures raise with the log tail."""
        temporary = Path(work_directory)/"pig-tmp"
        temporary.mkdir(exist_ok=True)
        with shuffle_directory(temporary) as local_tmp:
            command = [str(self.java), f"-Xmx{self.heap_mb}m",
                       f"-Dpig.home.dir={self.home}", f"-Dpig.log.dir={Path(log).parent}",
                       "-Dfile.encoding=UTF-8", f"-Djava.io.tmpdir={local_tmp}",
                       f"-Dhadoop.tmp.dir={local_tmp}", f"-Dmapreduce.cluster.local.dir={local_tmp/'local'}",
                       f"-Dpig.temp.dir={local_tmp/'pig'}",
                       "-cp", self.classpath, "org.apache.pig.Main",
                       "-x", "local", "-logfile", str(Path(log).with_suffix(".errors.log")), "-f", str(script)]
            Path(script).with_suffix(".command.json").write_text(json.dumps(command, indent=2)+"\n")
            limit = command_timeout("PIG_SCRIPT_TIMEOUT_SECONDS", 1800)
            with Path(log).open("w", encoding="utf-8") as output:
                try:
                    result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT,
                                            cwd=work_directory, timeout=limit)
                except subprocess.TimeoutExpired as error:
                    raise RuntimeError(f"Pig script timed out after {limit:g}s. See {log}") from error
        if result.returncode:
            lines = Path(log).read_text(errors="replace").splitlines()
            causes = [line for line in lines if "ERROR" in line or "Caused by:" in line or "Exception" in line]
            details = "\n".join(causes[-6:]+lines[-10:])
            raise RuntimeError(f"Pig script failed (exit {result.returncode}). See {log}\n{details}")

    def check(self):
        """Full native smoke test: LF-only loading and the parsing UDF on three raw lines."""
        versions = self.versions()
        jar = self.build_udf()
        health = self.state/"health"/uuid.uuid4().hex
        health.mkdir(parents=True)
        raw = health/"raw.log"
        raw.write_bytes(b'h - - [01/Jul/1995:00:00:01 -0400] "GET /a HTTP/1.0" 200 7\n'
                        b'h - - [01/Jul/1995:00:00:02 -0400] "GET /a\rb HTTP/1.0" 200 7\n'
                        b"not a log line\n")
        values = {"udf_jar": pig_path(jar), "raw_batch": pig_path(raw), "parsed_output": pig_path(health/"parsed"),
                  "totals_output": pig_path(health/"totals"), "reasons_output": pig_path(health/"reasons"),
                  "outcome_schema": OUTCOME_SCHEMA}
        script = health/"check.pig"
        script.write_text(render((NATIVE/"parse_batch.pig").read_text(encoding="utf-8"), values), encoding="utf-8")
        self.run_script(script, health/"check.log", health)
        totals = [json.loads(line) for part in sorted((health/"totals").glob("part-*"))
                  for line in part.read_text(encoding="utf-8").splitlines() if line.strip()]
        if totals != [{"input_records": 3, "malformed_records": 2}]:
            raise RuntimeError(f"Pig smoke test returned {totals}; inspect {health}")
        shutil.rmtree(health)
        return {**versions, "mode": "Pig local (MapReduce LocalJobRunner)", "udf_jar": str(jar)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check"])
    parser.parse_args()
    print(json.dumps(PigRuntime().check(), indent=2))
