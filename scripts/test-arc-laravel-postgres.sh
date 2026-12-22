#!/usr/bin/env bash
# Run the arc-laravel test suite with `--features postgres` against a throwaway
# PostgreSQL 17 container. Each Rust test creates a database of its own in it.
#
#   scripts/test-arc-laravel-postgres.sh [cargo test arguments] [-- test binary arguments]
#
# Only the PostgreSQL half runs by default: the test binaries get `--skip ::sqlite`, since
# plain `cargo test` covers the `::sqlite` variants. ARC_LARAVEL_PG_WITH_SQLITE=1 runs both.
# Tests that exist for one backend only still run.
#
# The container is labelled arc.project=arc and arc.test=arc-laravel, plus the owning
# shell's host, pid and start time, and removed on every exit path. Containers an
# interrupted run left behind (owner gone, or older than two hours) are swept first; a
# concurrent run's container is left alone.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
crate="$root/crates/arc-laravel"
image="${ARC_LARAVEL_PG_IMAGE:-postgres:17-alpine}"

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
    if [ "${CI:-}" = "true" ]; then
        echo "docker is not available in CI: cannot run the arc-laravel Postgres tests" >&2
        exit 1
    fi
    echo "docker is not available: skipping the arc-laravel Postgres tests" >&2
    exit 0
fi

host="$(hostname 2>/dev/null || cat /proc/sys/kernel/hostname)"
now="$(date +%s)"
max_age=$((2 * 60 * 60))

# Sweep containers an interrupted run left behind: on this host, whose owner process is
# gone; anywhere, older than max_age.
for id in $(docker ps -aq --filter label=arc.project=arc --filter label=arc.test=arc-laravel); do
    labels="$(docker inspect -f \
        '{{index .Config.Labels "arc.owner.host"}} {{index .Config.Labels "arc.owner.pid"}} {{index .Config.Labels "arc.started"}}' \
        "$id" 2>/dev/null)" || continue
    read -r owner_host owner_pid started <<<"$labels"
    stale=""
    if ! [[ "${started:-}" =~ ^[0-9]+$ ]] || [ $((now - started)) -gt "$max_age" ]; then
        stale="older than $max_age s"
    elif [ "$owner_host" = "$host" ] && [[ "${owner_pid:-}" =~ ^[0-9]+$ ]] \
        && ! kill -0 "$owner_pid" 2>/dev/null; then
        stale="owner $owner_pid is gone"
    fi
    if [ -n "$stale" ]; then
        echo "removing stale arc-laravel test container $id ($stale)" >&2
        docker rm -f "$id" >/dev/null || true
    fi
done

name="arc-test-laravel-pg-$(cat /proc/sys/kernel/random/uuid 2>/dev/null || date +%s%N)"
cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT
trap 'cleanup; exit 130' INT
trap 'cleanup; exit 143' TERM

docker run -d --name "$name" \
    --label arc.project=arc --label arc.test=arc-laravel \
    --label "arc.owner.host=$host" --label "arc.owner.pid=$$" --label "arc.started=$now" \
    -e POSTGRES_USER=arc -e POSTGRES_PASSWORD=arc -e POSTGRES_DB=arc \
    -p 127.0.0.1::5432 \
    --tmpfs /var/lib/postgresql/data \
    "$image" -c max_connections=500 -c fsync=off >/dev/null

port="$(docker port "$name" 5432/tcp | head -n1 | sed 's/.*://')"
# Over TCP: the image's initialisation server listens on the socket only, so this waits
# for the final server. The data directory is a tmpfs and fsync is off: a throwaway server.
ready() { docker exec "$name" psql -h 127.0.0.1 -U arc -d arc -c 'SELECT 1' >/dev/null 2>&1; }
wait_s="${ARC_LARAVEL_PG_WAIT_S:-300}"
for _ in $(seq 1 $((wait_s * 2))); do
    if ready; then
        break
    fi
    sleep 0.5
done
if ! ready; then
    echo "PostgreSQL did not become ready in $wait_s s" >&2
    docker logs "$name" >&2 || true
    exit 1
fi

export ARC_LARAVEL_PG_URL="postgres://arc:arc@127.0.0.1:$port/arc"
export TMPDIR="${TMPDIR:-$HOME/.cache/arc-laravel-tmp}"
mkdir -p "$TMPDIR"

# Fewer threads than cores by default: several tests assert timings.
export RUST_TEST_THREADS="${RUST_TEST_THREADS:-4}"

# Split cargo's arguments from the test binaries' (after `--`), and skip the `::sqlite`
# variants unless asked for.
cargo_args=()
test_args=()
seen_separator=""
for arg in "$@"; do
    if [ -z "$seen_separator" ] && [ "$arg" = "--" ]; then
        seen_separator=1
    elif [ -n "$seen_separator" ]; then
        test_args+=("$arg")
    else
        cargo_args+=("$arg")
    fi
done
if [ "${ARC_LARAVEL_PG_WITH_SQLITE:-0}" != "1" ]; then
    test_args+=(--skip ::sqlite)
fi

cd "$crate"
cargo test --features postgres "${cargo_args[@]}" -- "${test_args[@]}"
