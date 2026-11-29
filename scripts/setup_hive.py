"""Install the isolated Linux Hive runtime from checksum-verified upstream archives.

Run with Python 3.12+: python scripts/setup_hive.py
No database passwords or machine-specific paths are stored in the repository.
"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tarfile
import tempfile
from urllib.request import Request, urlopen

ROOT = Path(os.environ.get("NASA_STATE_DIR", Path.home()/".local/share/nasa-phase1")).expanduser().resolve()


def fetch(url):
    return urlopen(Request(url, headers={"User-Agent": "NASA-ETL-runtime-setup"}), timeout=120)


def install(name, url, algorithm, expected):
    destination = ROOT/name
    if (destination/".installed.json").exists():
        print(f"Already installed: {destination}", flush=True)
        return
    if destination.exists():
        raise RuntimeError(f"Incomplete installation exists: {destination}; inspect it before retrying")
    cache = ROOT/"downloads"/url.split("/")[-1]
    cache.parent.mkdir(parents=True, exist_ok=True)
    if not cache.exists():
        print(f"Downloading {name}", flush=True)
        with fetch(url) as source, cache.with_suffix(cache.suffix+".partial").open("wb") as target:
            shutil.copyfileobj(source, target)
        cache.with_suffix(cache.suffix+".partial").replace(cache)
    digest = hashlib.new(algorithm)
    with cache.open("rb") as source:
        for block in iter(lambda: source.read(1024*1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected.lower():
        raise RuntimeError(f"Checksum mismatch for {cache}; installation stopped")
    with tempfile.TemporaryDirectory(prefix="hive-install-", dir=ROOT) as temporary:
        with tarfile.open(cache) as archive:
            archive.extractall(temporary, filter="data")
        folders = list(Path(temporary).iterdir())
        if len(folders) != 1 or not folders[0].is_dir():
            raise RuntimeError(f"Unexpected archive layout: {cache}")
        folders[0].rename(destination)
    (destination/".installed.json").write_text(json.dumps({"url": url, algorithm: expected}, indent=2)+"\n")
    print(f"Installed: {destination}", flush=True)


def install_runtime():
    ROOT.mkdir(parents=True, exist_ok=True)
    names = ("java8", "hive", "tez-0.10.4", "hive-hadoop")
    if all((ROOT/name/".installed.json").is_file() for name in names):
        print(f"Hive runtime already installed under {ROOT}", flush=True)
        return
    api = "https://api.adoptium.net/v3/assets/latest/8/hotspot?architecture=x64&image_type=jdk&os=linux"
    with fetch(api) as response:
        package = json.load(response)[0]["binary"]["package"]
    hive = "https://archive.apache.org/dist/hive/hive-4.0.1/apache-hive-4.0.1-bin.tar.gz"
    tez = "https://archive.apache.org/dist/tez/0.10.4/apache-tez-0.10.4-bin.tar.gz"
    hadoop = "https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz"
    with fetch(hadoop+".sha512") as response:
        hadoop_hash = re.search(r"\b[0-9a-fA-F]{128}\b", response.read().decode())[0]
    with fetch(hive+".sha256") as response:
        hive_hash = re.search(r"\b[0-9a-fA-F]{64}\b", response.read().decode())[0]
    with fetch(tez+".sha512") as response:
        tez_hash = re.search(r"\b[0-9a-fA-F]{128}\b", response.read().decode())[0]
    jobs = [("java8", package["link"], "sha256", package["checksum"]),
            ("hive", hive, "sha256", hive_hash), ("tez-0.10.4", tez, "sha512", tez_hash),
            ("hive-hadoop", hadoop, "sha512", hadoop_hash)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(install, *job) for job in jobs]
        for future in futures:
            future.result()


def main():
    if not sys.platform.startswith("linux") or sys.version_info < (3, 12):
        raise SystemExit("Run this installer in Linux/WSL with Python 3.12 or newer")
    import fcntl
    ROOT.mkdir(parents=True, exist_ok=True)
    with (ROOT/"hive-install.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        install_runtime()


if __name__ == "__main__":
    main()
