"""Install the isolated Apache Pig runtime from checksum-verified upstream archives.

Run in Linux/WSL with Python 3.12+: python scripts/setup_pig.py
Installs Pig 0.18.0, its own Apache Hadoop 3.3.6 (Pig's bundled hadoop3-runtime is
missing commons-lang3, so local mode needs a full Hadoop) and a Java 8 JDK under
NASA_STATE_DIR. The JDK directory, its marker and the download cache are the same ones
scripts/setup_hive.py uses, so shared archives are downloaded only once.
Nothing machine-specific is stored in the repository.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tarfile
import tempfile
from urllib.error import URLError
from urllib.request import Request, urlopen

ROOT = Path(os.environ.get("NASA_STATE_DIR", Path.home()/".local/share/nasa-phase1")).expanduser().resolve()
PIG_VERSION = "0.18.0"
PIG_ARCHIVE = f"pig-{PIG_VERSION}.tar.gz"  # Hadoop 3 build; the -hadoop2 archive is the legacy one
# The CDN is much faster; the archive keeps every release and the published checksum.
PIG_MIRRORS = (f"https://dlcdn.apache.org/pig/pig-{PIG_VERSION}/",
               f"https://archive.apache.org/dist/pig/pig-{PIG_VERSION}/")
HADOOP_ARCHIVE = "hadoop-3.3.6.tar.gz"  # the Hadoop version Pig 0.18.0 is built against
HADOOP_MIRRORS = ("https://dlcdn.apache.org/hadoop/common/hadoop-3.3.6/",
                  "https://archive.apache.org/dist/hadoop/common/hadoop-3.3.6/")
JAVA8_API = "https://api.adoptium.net/v3/assets/latest/8/hotspot?architecture=x64&image_type=jdk&os=linux"


def fetch(url):
    return urlopen(Request(url, headers={"User-Agent": "NASA-ETL-runtime-setup"}), timeout=120)


def download(urls, cache):
    """Download into the shared cache, trying each mirror in order."""
    if cache.exists():
        return
    cache.parent.mkdir(parents=True, exist_ok=True)
    partial = cache.with_suffix(cache.suffix+".partial")
    errors = []
    for url in urls:
        print(f"Downloading {url}", flush=True)
        try:
            with fetch(url) as source, partial.open("wb") as target:
                shutil.copyfileobj(source, target, 1024*1024)
        except (URLError, OSError) as error:
            errors.append(f"{url}: {error}")
            continue
        partial.replace(cache)
        return
    raise RuntimeError("Download failed:\n"+"\n".join(errors))


def verify(cache, algorithm, expected):
    digest = hashlib.new(algorithm)
    with cache.open("rb") as source:
        for block in iter(lambda: source.read(1024*1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected.lower():
        raise RuntimeError(f"Checksum mismatch for {cache}; delete it and retry. Installation stopped")


def install(name, urls, algorithm, expected):
    destination = ROOT/name
    if (destination/".installed.json").exists():
        print(f"Already installed: {destination}", flush=True)
        return
    if destination.exists():
        raise RuntimeError(f"Incomplete installation exists: {destination}; inspect it before retrying")
    cache = ROOT/"downloads"/urls[0].split("/")[-1]
    download(urls, cache)
    verify(cache, algorithm, expected)
    with tempfile.TemporaryDirectory(prefix="pig-install-", dir=ROOT) as temporary:
        with tarfile.open(cache) as archive:
            archive.extractall(temporary, filter="data")
        folders = list(Path(temporary).iterdir())
        if len(folders) != 1 or not folders[0].is_dir():
            raise RuntimeError(f"Unexpected archive layout: {cache}")
        folders[0].rename(destination)
    (destination/".installed.json").write_text(json.dumps({"url": urls[0], algorithm: expected}, indent=2)+"\n")
    print(f"Installed: {destination}", flush=True)


def install_java8():
    with fetch(JAVA8_API) as response:
        package = json.load(response)[0]["binary"]["package"]
    install("java8", [package["link"]], "sha256", package["checksum"])


def install_pig():
    # Apache publishes only an MD5 digest (plus a GPG signature) for this release.
    with fetch(PIG_MIRRORS[-1]+PIG_ARCHIVE+".md5") as response:
        expected = re.search(r"\b[0-9a-fA-F]{32}\b", response.read().decode())[0]
    install("pig", [mirror+PIG_ARCHIVE for mirror in PIG_MIRRORS], "md5", expected)


def install_hadoop():
    with fetch(HADOOP_MIRRORS[-1]+HADOOP_ARCHIVE+".sha512") as response:
        expected = re.search(r"\b[0-9a-fA-F]{128}\b", response.read().decode())[0]
    install("pig-hadoop", [mirror+HADOOP_ARCHIVE for mirror in HADOOP_MIRRORS], "sha512", expected)


def main():
    if not sys.platform.startswith("linux") or sys.version_info < (3, 12):
        raise SystemExit("Run this installer in Linux/WSL with Python 3.12 or newer")
    import fcntl
    ROOT.mkdir(parents=True, exist_ok=True)
    with (ROOT/"pig-install.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not (ROOT/"java8"/".installed.json").is_file():
            install_java8()
        install_pig()
        install_hadoop()
    print(f"Pig runtime ready under {ROOT}. Check it with: python -m pipelines.pig_runtime check", flush=True)


if __name__ == "__main__":
    main()
