#!/usr/bin/env bash
# Live test of `arc laravel install` on Laravel's own starter application.
#
#   scripts/test-arc-laravel-install.sh [sqlite|postgres|all]
#
# For each backend the script copies the Laravel for Rust 0.4.0 starter, sets it to that
# backend alone, runs the CLI in it, then builds, migrates and serves the result: the
# install must compile, create Arc's tables and boot, and a second run must change nothing.
# The Arc crates come from this checkout.
#
# Needs git and network access to GitHub. PostgreSQL runs in a throwaway container
# (arc-test-laravel-install-pg-*, labelled arc.project=arc), removed on every exit path.
# Without Docker the PostgreSQL half is skipped, except under CI=true, where it fails.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
starter_url="https://github.com/laravel/rust"
starter_commit="7ea488936809e5f708c9a137fec987337a674cbc" # tag v0.4.0
image="${ARC_LARAVEL_PG_IMAGE:-postgres:17-alpine}"
mode="${1:-all}"
case "$mode" in
sqlite | postgres | all) ;;
*)
    echo "usage: $0 [sqlite|postgres|all]" >&2
    exit 2
    ;;
esac

export TMPDIR="${TMPDIR:-$HOME/.cache/arc-laravel-tmp}"
mkdir -p "$TMPDIR"
work="$(mktemp -d "$TMPDIR/arc-laravel-install.XXXXXX")"
server_pid=""
container=""
cleanup() {
    if [ -n "$server_pid" ]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
    fi
    if [ -n "$container" ]; then docker rm -f "$container" >/dev/null 2>&1 || true; fi
    rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

fail() {
    echo "FAIL $*" >&2
    exit 1
}

start_postgres() {
    # The labels let scripts/test-arc-laravel-e2e.sh sweep a container left by a killed run.
    container="arc-test-laravel-install-pg-$(cat /proc/sys/kernel/random/uuid)"
    docker run -d --name "$container" \
        --label arc.project=arc --label arc.test=arc-laravel-e2e \
        --label "arc.owner.host=$(hostname 2>/dev/null || cat /proc/sys/kernel/hostname)" \
        --label "arc.owner.pid=$$" --label "arc.started=$(date +%s)" \
        -e POSTGRES_USER=arc -e POSTGRES_PASSWORD=arc -e POSTGRES_DB=arc \
        -p 127.0.0.1::5432 --tmpfs /var/lib/postgresql/data "$image" >/dev/null
    local _
    for _ in $(seq 1 240); do
        # Over TCP: the image's initialisation server listens on the socket only.
        if docker exec "$container" psql -h 127.0.0.1 -U arc -d arc -c 'SELECT 1' >/dev/null 2>&1; then
            return 0
        fi
        sleep 0.5
    done
    docker logs "$container" >&2 || true
    fail "PostgreSQL did not become ready"
}

fingerprint() { (cd "$1" && find . -path ./target -prune -o -type f -print0 | sort -z | xargs -0 sha256sum); }

run_backend() {
    local backend="$1" app="$work/$1" url tables port log="$work/$1.log" _
    echo "== $backend"
    cp -r "$work/starter" "$app"
    # The starter has no lockfile. The one of arc-laravel's fixture app pins the packages both
    # share; the starter's others (redis, the AWS SDK) resolve to their latest releases.
    cp "$root/crates/arc-laravel/tests/e2e-app/Cargo.lock" "$app/Cargo.lock"
    if [ "$backend" = sqlite ]; then
        sed -i 's/"database-postgres"/"database-sqlite"/' "$app/Cargo.toml"
        url="sqlite://$app/storage/app/test.sqlite?mode=rwc"
    else
        start_postgres
        url="postgres://arc:arc@$(docker port "$container" 5432/tcp | head -n1)/arc"
    fi
    key="base64:$(head -c 32 /dev/urandom | base64)"
    sed -e "s|^APP_KEY=.*|APP_KEY=$key|" -e "s|^DB_CONNECTION=.*|DB_CONNECTION=$backend|" \
        -e "s|^DATABASE_URL=.*|DATABASE_URL=$url|" "$app/.env.example" >"$app/.env"
    chmod 600 "$app/.env"

    (cd "$app" && ARC_CLI_TEST_LOCAL_ROOT="$root" "$arc" laravel install) | tee "$log"
    grep -q 'Installed arc-laravel' "$log" || fail "$backend: install"
    [ "$(stat -c %a "$app/.env")" = 600 ] || fail "$backend: .env permissions changed"
    (cd "$app" && cargo fmt -- --check) || fail "$backend: the edited app is not formatted"
    (cd "$app" && CARGO_TARGET_DIR="$work/target" cargo build) || fail "$backend: build"
    fingerprint "$app" >"$work/before"
    (cd "$app" && ARC_CLI_TEST_LOCAL_ROOT="$root" "$arc" laravel install) >"$log"
    grep -q 'already installed' "$log" || fail "$backend: second install"
    fingerprint "$app" | cmp - "$work/before" || fail "$backend: a second install changed files"

    local bin="$work/target/debug/laravel-rust-skeleton"
    (cd "$app" && "$bin" migrate) || fail "$backend: migrate"
    local query="SELECT COUNT(*) FROM events"
    if [ "$backend" = sqlite ]; then
        tables="$(python3 -c 'import sqlite3,sys;print(sqlite3.connect(sys.argv[1]).execute(sys.argv[2]).fetchone()[0])' \
            "$app/storage/app/test.sqlite" "$query")"
    else
        tables="$(docker exec "$container" psql -h 127.0.0.1 -U arc -d arc -qAt -c "$query")"
    fi
    [ "$tables" = 0 ] || fail "$backend: no events table"

    port="$(python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])')"
    (cd "$app" && exec "$bin" serve --host 127.0.0.1 --port "$port") >"$log" 2>&1 &
    server_pid=$!
    for _ in $(seq 1 100); do
        if curl -sf -o /dev/null "http://127.0.0.1:$port/up"; then
            kill "$server_pid"
            wait "$server_pid" 2>/dev/null || true
            server_pid=""
            echo "PASS $backend"
            return 0
        fi
        kill -0 "$server_pid" 2>/dev/null || break
        sleep 0.2
    done
    cat "$log" >&2
    fail "$backend: the app did not boot"
}

for tool in git curl python3; do
    command -v "$tool" >/dev/null 2>&1 || fail "$tool is required"
done
backends=(sqlite postgres)
[ "$mode" = all ] || backends=("$mode")
if [[ " ${backends[*]} " == *" postgres "* ]] && ! docker info >/dev/null 2>&1; then
    if [ "${CI:-}" = true ] || [ "$mode" = postgres ]; then fail "Docker is required"; fi
    echo "SKIP postgres: Docker is not available"
    backends=(sqlite)
fi

# `arc-app` also has a binary named `arc`, so the CLI gets a target directory of its own.
(cd "$root" && cargo build --locked -p arc-web-cli --bin arc --target-dir "$work/cli")
arc="$work/cli/debug/arc"
git init -q "$work/starter"
git -C "$work/starter" fetch -q --depth 1 "$starter_url" "$starter_commit"
git -C "$work/starter" checkout -q FETCH_HEAD
rm -rf "$work/starter/.git"

for backend in "${backends[@]}"; do run_backend "$backend"; done
echo "arc laravel install: ${#backends[@]} backend(s) passed"
