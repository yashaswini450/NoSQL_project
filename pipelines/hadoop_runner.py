"""Launch actual Hadoop Streaming jobs and retain commands, logs and success markers."""
import json
from contextlib import contextmanager
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
import tempfile
from urllib.parse import quote
from pipelines.timeouts import command_timeout


def runtime_root():
    return Path(os.environ.get("NASA_STATE_DIR", Path.home()/".local/share/nasa-phase1")).expanduser().resolve()


@contextmanager
def shuffle_directory(directory):
    """Give Hadoop's local shuffle a URI-safe alias, keeping data on the chosen disk.

    LocalJobRunner 3.3.6 can interpret escaped path characters literally while
    fetching map outputs. The alias avoids that without changing input paths.
    """
    if quote(str(directory), safe="/") == str(directory):
        yield directory
        return
    with tempfile.TemporaryDirectory(prefix="nasa-shuffle-", dir="/tmp") as folder:
        alias = Path(folder)/"work"
        alias.symlink_to(directory, target_is_directory=True)
        yield alias


class HadoopRunner:
    def __init__(self, run_directory):
        self.directory = Path(run_directory).expanduser().resolve()
        self.jobs = []
        root = runtime_root()
        java_home = Path(os.environ.get("JAVA_HOME", root/"java")).expanduser().resolve()
        self.java = str(java_home/"bin/java")
        if not Path(self.java).is_file():
            self.java = shutil.which("java")
        if not self.java:
            raise RuntimeError("Java is missing; configure JAVA_HOME")
        hadoop_home = Path(os.environ.get("HADOOP_HOME", root/"hadoop")).expanduser().resolve()
        streaming = list(hadoop_home.glob("hadoop-streaming-*.jar"))
        streaming += list((hadoop_home/"share/hadoop/tools/lib").glob("hadoop-streaming-*.jar"))
        if not streaming:
            raise RuntimeError("Hadoop Streaming is missing; set HADOOP_HOME to an Apache Hadoop installation")
        if list(hadoop_home.glob("hadoop-streaming-*.jar")):
            self.classpath = str(hadoop_home/"*")
        else:
            folders = ["common/*", "common/lib/*", "mapreduce/*", "mapreduce/lib/*",
                       "hdfs/*", "hdfs/lib/*", "yarn/*", "yarn/lib/*", "tools/lib/*"]
            self.classpath = os.pathsep.join(str(hadoop_home/"share/hadoop"/p) for p in folders)
        try:
            version = subprocess.check_output(
                [self.java, "-cp", self.classpath, "org.apache.hadoop.util.VersionInfo"],
                text=True, stderr=subprocess.STDOUT)
            subprocess.check_output(
                [self.java, "-cp", self.classpath, "org.apache.hadoop.streaming.HadoopStreaming", "-help"],
                text=True, stderr=subprocess.STDOUT)
        except subprocess.CalledProcessError as error:
            raise RuntimeError(f"Java/Hadoop dependencies failed their setup check:\n{error.output}") from error
        self.versions = {"hadoop": version.splitlines()[0], "mode": "Streaming LocalJobRunner"}

    @staticmethod
    def task(name, batch_id=None):
        command = shlex.quote(sys.executable) + " task_entry.py " + name
        if batch_id is not None:
            command += " --batch-id " + str(batch_id)
        return command

    def run(self, name, inputs, mapper, reducer=None):
        number = len(self.jobs)+1
        stem = f"{number:03d}-{name}"
        output = self.directory/stem
        log = self.directory/(stem+".log")
        temporary = self.directory/"hadoop-tmp"
        temporary.mkdir(exist_ok=True)
        source = Path(__file__).resolve().parent
        task_files = sorted((source/"mapreduce_tasks").glob("*.py"))
        task_files = [p for p in task_files if p.name != "__init__.py"]
        task_files.append(source.parent/"parser.py")
        with shuffle_directory(temporary) as local_tmp:
            command = [self.java, "-Xmx1024m", "-cp", self.classpath,
                       "org.apache.hadoop.streaming.HadoopStreaming",
                       "-D", "mapreduce.framework.name=local", "-D", "fs.defaultFS=file:///",
                       "-D", "textinputformat.record.delimiter=\n",
                       "-D", f"hadoop.tmp.dir={local_tmp}",
                       "-D", f"mapreduce.cluster.local.dir={local_tmp/'local'}",
                       "-D", "mapreduce.local.map.tasks.maximum=1",
                       "-D", "mapreduce.task.io.sort.mb=128",
                       "-D", "mapreduce.input.fileinputformat.split.maxsize=536870912",
                       "-D", f"mapreduce.job.name=NASA-{self.directory.name}-{name}",
                       "-D", f"mapreduce.job.reduces={1 if reducer else 0}",
                       "-files", ",".join(p.as_uri() for p in task_files)]
            for path in inputs:
                command.extend(["-input", str(path)])
            command.extend(["-output", str(output), "-mapper", mapper,
                            "-reducer", reducer or "NONE", "-cmdenv", "PYTHONPATH=.",
                            "-cmdenv", "PYTHONIOENCODING=utf-8", "-cmdenv", "LC_ALL=C"])
            (self.directory/(stem+".command.json")).write_text(json.dumps(command, indent=2)+"\n")
            print(f"Hadoop {number}: {name}; log={log}", flush=True)
            with log.open("w") as stream:
                limit = command_timeout("MAPREDUCE_JOB_TIMEOUT_SECONDS", 1800)
                try:
                    result = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT,
                                            cwd=self.directory, timeout=limit)
                except subprocess.TimeoutExpired as error:
                    raise RuntimeError(f"Hadoop job timed out after {limit:g}s: {name}. See {log}") from error
        if result.returncode or not (output/"_SUCCESS").is_file() or not any(output.glob("part-*")):
            lines = log.read_text(errors="replace").splitlines()
            causes = [line for line in lines if "Caused by:" in line or "Error:" in line or "Exception:" in line]
            details = "\n".join(causes[-6:]+lines[-10:])
            raise RuntimeError(f"Hadoop job failed: {name}. See {log}\n{details}")
        self.jobs.append({"stage": name, "output": str(output), "log": str(log)})
        return output


if __name__ == "__main__":
    # Dependency-only check: python -m pipelines.hadoop_runner
    with tempfile.TemporaryDirectory() as directory:
        runner = HadoopRunner(directory)
        print(json.dumps({**runner.versions, "java": runner.java, "classpath": runner.classpath}, indent=2))
