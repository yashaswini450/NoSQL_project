"""Isolated HiveServer2/Beeline runtime. Run: python -m pipelines.hive_runtime check."""
import argparse
try:
    import fcntl
except ImportError:  # Transport helpers remain importable on Windows.
    fcntl = None
import hashlib
import json
import os
from pathlib import Path
import socket
import signal
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET

from pipelines.hadoop_runner import runtime_root
from pipelines.timeouts import command_timeout


class HiveRuntime:
    def __init__(self):
        if not sys.platform.startswith("linux") or fcntl is None:
            raise RuntimeError("Native Hive runtime requires Linux/WSL; run this command inside WSL")
        root = runtime_root()
        self.home = Path(os.environ.get("HIVE_HOME", root/"hive")).expanduser().resolve()
        self.java_home = Path(os.environ.get("HIVE_JAVA_HOME", root/"java8")).expanduser().resolve()
        self.hadoop_home = Path(os.environ.get("HIVE_HADOOP_HOME", root/"hive-hadoop")).expanduser().resolve()
        self.tez_home = Path(os.environ.get("TEZ_HOME", root/"tez-0.10.4")).expanduser().resolve()
        self.state = Path(os.environ.get("HIVE_STATE_DIR", root/"hive-service")).expanduser().resolve()
        self.url = os.environ.get("HIVE_JDBC_URL", "jdbc:hive2://127.0.0.1:10000/default")
        self.external = "HIVE_JDBC_URL" in os.environ
        self.java = str(self.java_home/"bin/java")
        if (not Path(self.java).is_file() or not (self.home/"lib").is_dir()
                or not self.tez_home.is_dir() or not (self.hadoop_home/"share/hadoop/common").is_dir()):
            raise RuntimeError("Hive runtime is missing; run python scripts/setup_hive.py or configure HIVE_HOME/HIVE_JAVA_HOME/TEZ_HOME")
        self.conf = self.state/"conf"
        self.conf.mkdir(parents=True, exist_ok=True)
        hadoop_folders = ["common/*", "common/lib/*", "hdfs/*", "hdfs/lib/*",
                          "mapreduce/*", "mapreduce/lib/*", "yarn/*", "yarn/lib/*"]
        hadoop_jars = [self.hadoop_home/"share/hadoop"/folder for folder in hadoop_folders]
        self.classpath = os.pathsep.join(map(str, [self.conf, self.home/"lib/*", *hadoop_jars,
                                                  self.tez_home/"*", self.tez_home/"lib/*"]))

    def configure(self):
        properties = {
            "javax.jdo.option.ConnectionURL": f"jdbc:derby:{self.state/'metastore'};create=true",
            "hive.metastore.warehouse.dir": (self.state/"warehouse").as_uri(),
            "hive.metastore.schema.verification": "false", "datanucleus.schema.autoCreateAll": "true",
            "hive.server2.thrift.bind.host": "127.0.0.1", "hive.server2.webui.host": "127.0.0.1",
            "hive.server2.enable.doAs": "false", "hive.security.authorization.enabled": "false",
            "hive.server2.authentication": "NONE", "fs.defaultFS": "file:///",
            "hive.execution.engine": "tez", "tez.local.mode": "true",
            "tez.runtime.optimize.local.fetch": "true", "tez.ignore.lib.uris": "true",
            "hive.tez.container.size": "512", "hive.tez.java.opts": "-Xmx512m",
            "hive.exec.scratchdir": str(self.state/"scratch"),
            "hive.exec.local.scratchdir": str(self.state/"local-scratch"),
            "hive.server2.logging.operation.log.location": str(self.state/"operations"),
            "hive.server2.tez.initialize.default.sessions": "false",
            "hive.jar.directory": str(self.home/"lib"),
            "hive.user.install.directory": str(self.state/"installed-jars"),
        }
        configuration = ET.Element("configuration")
        for key, value in properties.items():
            prop = ET.SubElement(configuration, "property")
            ET.SubElement(prop, "name").text = key
            ET.SubElement(prop, "value").text = value
        ET.ElementTree(configuration).write(self.conf/"hive-site.xml", encoding="utf-8", xml_declaration=True)

    def command(self, main_class, *arguments, memory="256m"):
        return [self.java, f"-Xmx{memory}", "-Djava.net.preferIPv4Stack=true", "-cp", self.classpath,
                main_class, *arguments]

    def beeline(self, script, log, timeout=None):
        command = self.command("org.apache.hive.beeline.BeeLine", "-u", self.url,
                               "--silent=true", "--showHeader=false", "--outputformat=tsv2", "--force=false", "-f", str(script))
        with Path(log).open("w", encoding="utf-8") as output:
            limit = timeout if timeout is not None else command_timeout("HIVE_QUERY_TIMEOUT_SECONDS", 1800)
            try:
                result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, cwd=self.state, timeout=limit)
            except subprocess.TimeoutExpired as error:
                raise RuntimeError(f"Hive command timed out after {limit:g}s. See {log}") from error
        if result.returncode:
            details = "\n".join(Path(log).read_text(errors="replace").splitlines()[-25:])
            raise RuntimeError(f"Hive SQL failed. See {log}\n{details}")

    def check(self):
        health = self.state/"health"/uuid.uuid4().hex
        health.mkdir(parents=True)
        script, log = health/"check.sql", health/"check.log"
        script.write_text("SELECT 1;\nSELECT concat('HIVE_VERSION=', version());\n"
                          "SET hive.execution.engine;\nSET tez.local.mode;\n", encoding="utf-8")
        self.beeline(script, log, timeout=command_timeout("HIVE_HEALTH_TIMEOUT_SECONDS", 30))
        lines = log.read_text().splitlines()
        versions = [line.removeprefix("HIVE_VERSION=") for line in lines if line.startswith("HIVE_VERSION=")]
        if len(versions) != 1 or "1" not in lines:
            raise RuntimeError(f"Hive health query returned incomplete results; inspect {log}")
        self.version = versions[0]
        if not self.external and ("hive.execution.engine=tez" not in lines or "tez.local.mode=true" not in lines):
            raise RuntimeError("Managed Hive service is not configured for Tez local execution")

    def check_owned_server(self):
        pid_file = self.state/"server.pid"
        if not pid_file.exists():
            raise RuntimeError("Local Hive service is not owned by this runtime; configure HIVE_JDBC_URL explicitly")
        pid = int(pid_file.read_text())
        process = Path(f"/proc/{pid}")
        if not process.exists() or (process/"cwd").resolve() != self.state:
            raise RuntimeError("Hive service ownership cannot be verified")
        arguments = (process/"cmdline").read_bytes().decode().split("\0")
        if "-cp" not in arguments or arguments[arguments.index("-cp")+1] != self.classpath:
            raise RuntimeError("Hive runtime/UDF changed; stop the managed service before restarting it")

    def ensure_started(self):
        self.build_udf()
        if self.external:
            self.check()
            return
        self.state.mkdir(parents=True, exist_ok=True)
        with (self.state/"service.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                self.check()
            except RuntimeError:
                pass
            else:
                self.check_owned_server()
                return
            # Never replace an unrelated service occupying the configured local port.
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", 10000)) == 0:
                    raise RuntimeError("Port 10000 is occupied but Hive health failed; inspect the service or configure HIVE_JDBC_URL")
            self.configure()
            log = self.state/"server.log"
            with log.open("a") as output:
                process = subprocess.Popen(self.command("org.apache.hive.service.server.HiveServer2", memory="1536m"),
                    cwd=self.state, stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.STDOUT,
                    start_new_session=True, close_fds=True)
            (self.state/"server.pid").write_text(str(process.pid))
            deadline = time.monotonic()+180
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError(f"HiveServer2 exited; inspect {log}")
                with socket.socket() as probe:
                    ready = probe.connect_ex(("127.0.0.1", 10000)) == 0
                if ready:
                    try:
                        self.check()
                    except RuntimeError:
                        pass  # Thrift may listen before the metastore finishes starting.
                    else:
                        return
                print(f"Waiting for HiveServer2; log={log}", flush=True)
                time.sleep(5)
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            raise RuntimeError(f"Hive startup timed out; stopped the process started by this call. Inspect {log}")

    def stop(self):
        if self.external:
            raise RuntimeError("External Hive service must be managed by its owner")
        pid_file = self.state/"server.pid"
        if not pid_file.exists():
            return
        pid = int(pid_file.read_text())
        process = Path(f"/proc/{pid}")
        if not process.exists():
            return
        if b"org.apache.hive.service.server.HiveServer2" not in (process/"cmdline").read_bytes() or (process/"cwd").resolve() != self.state:
            raise RuntimeError("PID does not identify this runtime's HiveServer2; refusing to stop it")
        os.kill(pid, signal.SIGTERM)
        for _ in range(40):
            with socket.socket() as probe:
                if probe.connect_ex(("127.0.0.1", 10000)) != 0:
                    return
            time.sleep(.5)
        raise RuntimeError("HiveServer2 did not stop; inspect its log")

    def build_udf(self):
        sources = sorted((Path(__file__).parent/"hive_native").glob("*.java"))
        digest = hashlib.sha256(b"".join(path.read_bytes() for path in sources)).hexdigest()
        directory = self.state/"udf"/digest
        jar = directory/"nasa-log.jar"
        directory.mkdir(parents=True, exist_ok=True)
        with (directory/"build.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not jar.exists():
                classes = directory/"classes"
                classes.mkdir(exist_ok=True)
                subprocess.run([str(self.java_home/"bin/javac"), "-encoding", "UTF-8", "-cp", self.classpath,
                                "-d", str(classes), *map(str, sources)], check=True)
                temporary_jar = directory/"nasa-log.building.jar"
                subprocess.run([str(self.java_home/"bin/jar"), "cf", str(temporary_jar), "-C", str(classes), "."], check=True)
                temporary_jar.replace(jar)
        if str(jar) not in self.classpath.split(os.pathsep):
            self.classpath += os.pathsep+str(jar)
        return jar


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["check", "stop"])
    args = parser.parse_args()
    runtime = HiveRuntime()
    if args.action == "stop":
        runtime.stop()
        raise SystemExit(0)
    runtime.ensure_started()
    mode = "HiveServer2 (configured service)" if runtime.external else "HiveServer2 / Tez local"
    print(json.dumps({"hive": runtime.version, "mode": mode, "parser_jar": str(runtime.build_udf())}, indent=2))
