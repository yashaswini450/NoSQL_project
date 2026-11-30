#!/usr/bin/env bash
# Per-user MongoDB 8.0 for Linux/WSL, no sudo needed. Data stays under
# ~/.local/share/nasa-phase1 (the same runtime root as the Hadoop/Hive setup).
#
#   bash scripts/mongodb_local.sh install   # download the official tarball once
#   bash scripts/mongodb_local.sh start     # start mongod on 127.0.0.1:27017
#   bash scripts/mongodb_local.sh status
#   bash scripts/mongodb_local.sh stop
set -euo pipefail

VERSION="${MONGODB_VERSION:-8.0.17}"
BUILD="mongodb-linux-x86_64-ubuntu2404-$VERSION"
ROOT="${NASA_STATE_DIR:-$HOME/.local/share/nasa-phase1}"
HOME_DIR="$ROOT/mongodb"
DATA="$ROOT/mongodb-data"
LOG="$ROOT/mongod.log"
PORT="${MONGODB_PORT:-27017}"
# WiredTiger cache: fixed so every experiment run sees the same memory budget.
CACHE_GB="${MONGODB_CACHE_GB:-1.5}"

install() {
  mkdir -p "$ROOT"
  if [ ! -x "$ROOT/$BUILD/bin/mongod" ]; then
    echo "Downloading MongoDB $VERSION ..."
    curl -fSL --retry 3 -o "$ROOT/$BUILD.tgz" "https://fastdl.mongodb.org/linux/$BUILD.tgz"
    tar -xzf "$ROOT/$BUILD.tgz" -C "$ROOT"
    rm "$ROOT/$BUILD.tgz"
  fi
  ln -sfn "$BUILD" "$HOME_DIR"
  if ldd "$HOME_DIR/bin/mongod" | grep -q "not found"; then
    ldd "$HOME_DIR/bin/mongod" | grep "not found"
    echo "Missing shared libraries (see above); install them with apt and retry." >&2
    exit 1
  fi
  "$HOME_DIR/bin/mongod" --version | head -1
}

running() {
  [ -f "$DATA/mongod.lock" ] && [ -s "$DATA/mongod.lock" ] && kill -0 "$(cat "$DATA/mongod.lock")" 2>/dev/null
}

start() {
  [ -x "$HOME_DIR/bin/mongod" ] || install
  if running; then
    echo "mongod already running (pid $(cat "$DATA/mongod.lock"))"
    return
  fi
  mkdir -p "$DATA"
  "$HOME_DIR/bin/mongod" --dbpath "$DATA" --bind_ip 127.0.0.1 --port "$PORT" \
      --wiredTigerCacheSizeGB "$CACHE_GB" --fork --logpath "$LOG" --logappend
  echo "mongod started on 127.0.0.1:$PORT (log: $LOG)"
}

stop() {
  if running; then
    "$HOME_DIR/bin/mongod" --dbpath "$DATA" --shutdown
  else
    echo "mongod is not running"
  fi
}

status() {
  if running; then
    echo "mongod running (pid $(cat "$DATA/mongod.lock")) on 127.0.0.1:$PORT, data $DATA"
  else
    echo "mongod is not running"
    return 1
  fi
}

case "${1:-}" in
  install) install ;;
  start) start ;;
  stop) stop ;;
  status) status ;;
  *) echo "usage: $0 {install|start|stop|status}" >&2; exit 2 ;;
esac
