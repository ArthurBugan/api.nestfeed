#!/usr/bin/env bash
# Run the test suite against a brand-new, throwaway Postgres cluster.
#
# The cluster is created with initdb under target/test-pg, listens only on
# 127.0.0.1:$TEST_PG_PORT, and is stopped and deleted when the script exits.
# Production (the DATABASE_URL in .env) is never contacted: both the
# compile-time sqlx macros and the runtime tests are pointed at the local
# cluster, and the test harness refuses any non-local database URL.
#
# Usage: scripts/test.sh [cargo test args...]
#   TEST_PG_PORT  port for the throwaway cluster (default 55432)
#   PG_BIN        directory holding initdb/pg_ctl (default: postgresql@16 from
#                 Homebrew, else whatever is on PATH)
#   KEEP_TEST_PG=1  leave the cluster running afterwards, for debugging
set -euo pipefail

cd "$(dirname "$0")/.."

PORT="${TEST_PG_PORT:-55432}"
if [[ -z "${PG_BIN:-}" ]]; then
  if [[ -x /opt/homebrew/opt/postgresql@16/bin/initdb ]]; then
    PG_BIN=/opt/homebrew/opt/postgresql@16/bin
  else
    PG_BIN="$(dirname "$(command -v initdb)")"
  fi
fi

DATA_DIR="$PWD/target/test-pg/data"
LOG_FILE="$PWD/target/test-pg/postgres.log"

cleanup() {
  if [[ "${KEEP_TEST_PG:-0}" == "1" ]]; then
    echo "Leaving test Postgres running on 127.0.0.1:$PORT (data: $DATA_DIR)"
    return
  fi
  "$PG_BIN/pg_ctl" -D "$DATA_DIR" -m immediate stop >/dev/null 2>&1 || true
  stop_redis
  rm -rf "$PWD/target/test-pg"
}

REDIS_PORT="${TEST_REDIS_PORT:-56379}"
stop_redis() {
  local pidfile="$PWD/target/test-pg/redis.pid"
  if [[ -f "$pidfile" ]]; then
    local pid
    pid="$(cat "$pidfile")"
    kill "$pid" 2>/dev/null || true
    # Wait for it to exit, so it isn't writing files while they're deleted.
    for _ in $(seq 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
  fi
}

# A cluster left over from an interrupted run is stopped and wiped first.
"$PG_BIN/pg_ctl" -D "$DATA_DIR" -m immediate stop >/dev/null 2>&1 || true
stop_redis
rm -rf "$PWD/target/test-pg"
mkdir -p "$PWD/target/test-pg"
trap cleanup EXIT

"$PG_BIN/initdb" -D "$DATA_DIR" -U postgres --auth=trust -E UTF8 --no-locale >/dev/null
# fsync off: the data is thrown away anyway, and it makes migrations much faster.
"$PG_BIN/pg_ctl" -D "$DATA_DIR" -l "$LOG_FILE" -w \
  -o "-p $PORT -k $PWD/target/test-pg -c listen_addresses=127.0.0.1 -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=300" \
  start >/dev/null

BASE_URL="postgres://postgres@127.0.0.1:$PORT"
"$PG_BIN/psql" "$BASE_URL/postgres" -qc "CREATE DATABASE groupify_build" >/dev/null

# Compile-time schema for sqlx::query! macros: migrate a local database so the
# build never reaches the remote server. An exported variable wins over .env.
export DATABASE_URL="$BASE_URL/groupify_build"
for f in $(ls migrations/*.up.sql | sort); do
  "$PG_BIN/psql" "$DATABASE_URL" -q -v ON_ERROR_STOP=1 -f "$f" >/dev/null
done

# Admin URL the harness uses to create one fresh database per test.
export TEST_DATABASE_URL="$BASE_URL/postgres"
# Tests must not talk to production Redis either.
export REDIS_URL="redis://127.0.0.1:1/0"

# Throwaway Redis for cache tests, when redis-server is installed: in-memory
# only, local only, stopped on exit. Without it those tests skip.
if command -v redis-server >/dev/null; then
  redis-server --port "$REDIS_PORT" --bind 127.0.0.1 --save '' --appendonly no \
    --daemonize yes --pidfile "$PWD/target/test-pg/redis.pid" \
    --logfile "$PWD/target/test-pg/redis.log" >/dev/null
  export TEST_REDIS_URL="redis://127.0.0.1:$REDIS_PORT/0"
fi

cargo test "$@"
