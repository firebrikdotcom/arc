#!/usr/bin/env bash
# Live end-to-end test of a real Laravel for Rust application that uses arc-laravel, served
# over HTTP, on SQLite and PostgreSQL.
#
#   scripts/test-arc-laravel-e2e.sh [sqlite|postgres|all] [cargo build arguments, e.g. --locked]
#
# The application is crates/arc-laravel/tests/e2e-app. For each backend the script migrates a
# fresh database, starts `serve` on a free port (from the app directory, as a deployment
# would) and drives it with curl: open, deposits, a snapshot, rejected commands whose
# customers row rolls back, concurrent deposits to one account and concurrent opens, the
# publication cursor, the after-response listener, a restart, and a scan of the server log.
#
# PostgreSQL runs in a throwaway container (arc-test-laravel-e2e-pg-*, labelled
# arc.project=arc and arc.test=arc-laravel-e2e plus the owner's host, pid and start time,
# data on a tmpfs). It and the server are removed on every exit path; containers an
# interrupted run left behind (owner gone, or older than two hours) are swept first. Without
# Docker the PostgreSQL half is skipped, except under CI=true, where it fails.
set -uo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
app="$root/crates/arc-laravel/tests/e2e-app"
image="${ARC_LARAVEL_PG_IMAGE:-postgres:17-alpine}"

mode="all"
case "${1:-}" in
sqlite | postgres | all)
    mode="$1"
    shift
    ;;
esac
cargo_args=("$@")

export TMPDIR="${TMPDIR:-$HOME/.cache/arc-laravel-tmp}"
mkdir -p "$TMPDIR"
work="$(mktemp -d "$TMPDIR/arc-laravel-e2e.XXXXXX")"

for tool in curl python3; do
    command -v "$tool" >/dev/null 2>&1 || {
        echo "$tool is required" >&2
        exit 1
    }
done

server_pid=""
scheduler_pid=""
container=""
cleanup() {
    if [ -n "$scheduler_pid" ]; then
        kill "$scheduler_pid" 2>/dev/null
        wait "$scheduler_pid" 2>/dev/null
        scheduler_pid=""
    fi
    if [ -n "$server_pid" ]; then
        kill "$server_pid" 2>/dev/null
        wait "$server_pid" 2>/dev/null
        server_pid=""
    fi
    if [ -n "$container" ]; then
        docker rm -f "$container" >/dev/null 2>&1 || true
        container=""
    fi
}
final_cleanup() {
    cleanup
    if [ "${ARC_LARAVEL_E2E_KEEP:-0}" != "1" ]; then rm -rf "$work"; fi
}
trap final_cleanup EXIT
trap 'final_cleanup; exit 130' INT
trap 'final_cleanup; exit 143' TERM HUP

total_pass=0
total_fail=0
pass=0
fail=0
ok() {
    echo "PASS $*"
    pass=$((pass + 1))
}
bad() {
    echo "FAIL $*"
    fail=$((fail + 1))
}
check() { # name got want
    if [ "$2" = "$3" ]; then ok "$1 ($2)"; else bad "$1: got '$2', want '$3'"; fi
}

echo "== building the e2e app"
(cd "$app" && cargo build --features postgres "${cargo_args[@]}") || {
    echo "FAIL build"
    exit 1
}
bin="$app/target/debug/arc-laravel-e2e-app"
[ -x "$bin" ] || {
    echo "FAIL build: $bin missing"
    exit 1
}

# A throwaway key: the app only needs a well-formed one to boot.
app_key="base64:$(python3 -c 'import base64,os;print(base64.b64encode(os.urandom(32)).decode())')"

free_port() { python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'; }

start_pg() {
    local host now max_age id labels owner_host owner_pid started stale
    host="$(hostname 2>/dev/null || cat /proc/sys/kernel/hostname)"
    now="$(date +%s)"
    max_age=$((2 * 60 * 60))
    for id in $(docker ps -aq --filter label=arc.project=arc --filter label=arc.test=arc-laravel-e2e); do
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
            echo "removing stale arc-laravel e2e container $id ($stale)" >&2
            docker rm -f "$id" >/dev/null || true
        fi
    done

    container="arc-test-laravel-e2e-pg-$(cat /proc/sys/kernel/random/uuid 2>/dev/null || date +%s%N)"
    docker run -d --name "$container" \
        --label arc.project=arc --label arc.test=arc-laravel-e2e \
        --label "arc.owner.host=$host" --label "arc.owner.pid=$$" --label "arc.started=$now" \
        -e POSTGRES_USER=arc -e POSTGRES_PASSWORD=arc -e POSTGRES_DB=arc \
        -p 127.0.0.1::5432 \
        --tmpfs /var/lib/postgresql/data \
        "$image" -c max_connections=500 -c fsync=off >/dev/null || return 1
    local wait_s="${ARC_LARAVEL_PG_WAIT_S:-300}" _
    # Over TCP: the image's initialisation server listens on the socket only.
    for _ in $(seq 1 $((wait_s * 2))); do
        docker exec "$container" psql -h 127.0.0.1 -U arc -d arc -c 'SELECT 1' >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "PostgreSQL did not become ready in $wait_s s" >&2
    docker logs "$container" >&2 || true
    return 1
}

run_backend() { # sqlite|postgres
    local backend="$1" w="$work/$1" port q page
    mkdir -p "$w"
    pass=0
    fail=0
    echo "== $backend"

    export APP_KEY="$app_key" APP_ENV=testing LOG_CHANNEL=stderr LOG_LEVEL=info
    if [ "$backend" = sqlite ]; then
        export DB_CONNECTION=sqlite
        export DATABASE_URL="sqlite://$w/app.sqlite?mode=rwc&journal_mode=wal&busy_timeout=5000"
        if command -v sqlite3 >/dev/null 2>&1; then
            q() { sqlite3 "$w/app.sqlite" "$1"; }
        else
            q() { python3 -c 'import sqlite3,sys;print(sqlite3.connect(sys.argv[1]).execute(sys.argv[2]).fetchone()[0])' "$w/app.sqlite" "$1"; }
        fi
        tables_sql="SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('events','snapshots','event_publication_cursors','event_publication_acks')"
    else
        local pgport
        if ! start_pg; then
            bad "postgres container did not start"
            return 1
        fi
        pgport="$(docker port "$container" 5432/tcp | head -n1 | sed 's/.*://')"
        export DB_CONNECTION=pgsql DATABASE_URL="postgres://arc:arc@127.0.0.1:$pgport/arc"
        q() { docker exec "$container" psql -h 127.0.0.1 -U arc -d arc -qAt -c "$1"; }
        tables_sql="SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public' AND table_name IN ('events','snapshots','event_publication_cursors','event_publication_acks')"
    fi

    # From the app directory, as a deployment runs it.
    cd "$app" || return 1
    "$bin" migrate --force >"$w/migrate.log" 2>&1 || "$bin" migrate >"$w/migrate.log" 2>&1
    check "migrate exit" "$?" 0
    check "arc tables present" "$(q "$tables_sql")" 4

    port="$(free_port)"
    start() {
        "$bin" serve --host 127.0.0.1 --port "$port" >>"$w/serve.log" 2>&1 &
        server_pid=$!
        local _
        for _ in $(seq 1 150); do
            curl -s -o /dev/null "http://127.0.0.1:$port/up" && return 0
            kill -0 "$server_pid" 2>/dev/null || break
            sleep 0.2
        done
        bad "server did not start"
        tail -n 20 "$w/serve.log" >&2
        return 1
    }
    stop() {
        kill "$server_pid" 2>/dev/null
        wait "$server_pid" 2>/dev/null
        server_pid=""
    }
    post() { curl -s -o "$w/last.body" -w '%{http_code}\n' -X POST -H 'Accept: application/json' "http://127.0.0.1:$port$1" | tr -d '\n'; }
    status_seen() { curl -s "http://127.0.0.1:$port/api/e2e/status" | python3 -c 'import json,sys;print(json.load(sys.stdin)["listener_seen"])' 2>/dev/null; }
    burst() { # prefix count path-template (with %d)
        local pids=() i
        for i in $(seq 1 "$2"); do
            { post "$(printf "$3" "$i")"; echo; } >"$w/$1.$i" &
            pids+=($!)
        done
        wait "${pids[@]}"
    }

    start || {
        cleanup
        echo "== $backend: $pass passed, $fail failed"
        return 1
    }

    check "open alice" "$(post /api/accounts/alice)" 200
    local a
    for a in 10 20 30 40 50 60; do check "deposit $a" "$(post /api/accounts/alice/deposit/$a)" 200; done
    check "duplicate open rejected (422)" "$(post /api/accounts/alice)" 422
    check "duplicate open rolled back its customers row" "$(q "SELECT COUNT(*) FROM customers WHERE account_id='alice'")" 1
    check "deposit to unknown rejected (422)" "$(post /api/accounts/ghost/deposit/5)" 422
    check "no events for unknown" "$(q "SELECT COUNT(*) FROM events WHERE aggregate_id='ghost'")" 0
    check "alice events" "$(q "SELECT COUNT(*) FROM events WHERE aggregate_id='alice'")" 7
    check "alice sequences contiguous" "$(q "SELECT MIN(sequence)||'-'||MAX(sequence) FROM events WHERE aggregate_id='alice'")" 1-7
    check "snapshot at version 5" "$(q "SELECT MAX(version) FROM snapshots WHERE aggregate_id='alice'")" 5

    # Concurrency: conflicts on one aggregate are expected (HTTP 500), but every event written
    # must match a successful request, and independent aggregates must all succeed.
    check "open bob" "$(post /api/accounts/bob)" 200
    burst bob 20 '/api/accounts/bob/deposit/%d'
    local bob_ok
    bob_ok="$(cat "$w"/bob.* | grep -c '^200$')"
    echo "     bob burst: $bob_ok/20 ok"
    check "bob burst: lost races are 409, never 500" "$(cat "$w"/bob.* | grep -c '^500$')" 0
    check "bob burst: every answer is 200 or 409" "$(cat "$w"/bob.* | grep -cE '^(200|409)$')" 20
    check "bob events == successful deposits + open" "$(q "SELECT COUNT(*) FROM events WHERE aggregate_id='bob'")" $((bob_ok + 1))
    burst many 20 '/api/accounts/acct%d'
    check "20 parallel opens all ok" "$(cat "$w"/many.* | grep -c '^200$')" 20
    check "20 parallel opens wrote customers" "$(q "SELECT COUNT(*) FROM customers WHERE account_id LIKE 'acct%'")" 20

    # The relay catches up and the after-response listener sees every committed event.
    local total i cursor max_id seen=""
    total="$(q "SELECT COUNT(*) FROM events")"
    for i in $(seq 1 50); do
        cursor="$(q "SELECT MAX(last_event_id) FROM event_publication_cursors")"
        max_id="$(q "SELECT MAX(id) FROM events")"
        seen="$(status_seen)"
        [ "$cursor" = "$max_id" ] && [ "$seen" = "$total" ] && break
        sleep 0.2
    done
    check "publication cursor caught up" "$cursor" "$max_id"
    check "listener saw every event" "$seen" "$total"

    # Restart: state rebuilds from the snapshot plus the tail; a duplicate is still rejected.
    stop
    start || {
        cleanup
        echo "== $backend: $pass passed, $fail failed"
        return 1
    }
    check "deposit after restart" "$(post /api/accounts/alice/deposit/70)" 200
    check "duplicate open after restart rejected (422)" "$(post /api/accounts/alice)" 422
    check "alice events after restart" "$(q "SELECT COUNT(*) FROM events WHERE aggregate_id='alice'")" 8

    # A request dropped right after its commit leaves its event committed and undelivered: the
    # publication cursor stops below it, and only the scheduled relay (`schedule:run`, a
    # process of its own) delivers it and lets the cursor reach the head.
    check "dropped request answered" "$(post /api/e2e/dropped/ghosted)" 200
    check "dropped request was dropped after its commit" "$(grep -c 'dropped=true' "$w/last.body")" 1
    check "dropped account has its event" "$(q "SELECT COUNT(*) FROM events WHERE aggregate_id='ghosted'")" 1
    check "later commands are delivered" "$(post /api/accounts/after-drop)" 200
    local drop_id head_id
    drop_id="$(q "SELECT id FROM events WHERE aggregate_id='ghosted'")"
    for i in $(seq 1 50); do
        cursor="$(q "SELECT MAX(last_event_id) FROM event_publication_cursors")"
        [ "$cursor" = "$((drop_id - 1))" ] && break
        sleep 0.2
    done
    check "cursor stops below the undelivered event" "$cursor" "$((drop_id - 1))"
    head_id="$(q "SELECT MAX(id) FROM events")"
    # `schedule:run` runs the tasks due now, and the sub-minute ones (the relay, every 5 seconds)
    # until the end of the current minute; `schedule:work` starts one at every minute. A short
    # grace lets it see the event at once.
    local attempt
    for attempt in 1 2 3; do
        ARC_PUBLICATION_GRACE_MS=1000 "$bin" schedule:run >>"$w/scheduler.log" 2>&1 &
        scheduler_pid=$!
        for i in $(seq 1 350); do
            cursor="$(q "SELECT MAX(last_event_id) FROM event_publication_cursors")"
            [ "$cursor" = "$head_id" ] && break
            # The run ended (its minute is over): start the next one instead of waiting.
            kill -0 "$scheduler_pid" 2>/dev/null || break
            sleep 0.2
        done
        kill "$scheduler_pid" 2>/dev/null
        wait "$scheduler_pid" 2>/dev/null
        scheduler_pid=""
        [ "$cursor" = "$head_id" ] && break
    done
    check "scheduled relay let the cursor reach the head" "$cursor" "$head_id"
    # At least once: a scheduler run stopped between delivering and flushing delivers again.
    check "relay delivered the dropped event" "$(( $(grep -c 'relay delivered pending events' "$w/scheduler.log") >= 1 ))" 1
    check "nothing is pending any more" "$(q "SELECT COUNT(*) FROM events e JOIN event_publication_cursors c ON c.aggregate_type = e.aggregate_type WHERE e.id > c.last_event_id")" 0
    stop

    grep -iE "panic|database is locked|ERROR" "$w/serve.log" \
        | grep -viE "account already open|account not open|already open|not open|concurrency conflict|conflict" \
        | head -5 >"$w/unexpected.log"
    check "no unexpected errors in the server log" "$(wc -l <"$w/unexpected.log" | tr -d ' ')" 0
    [ -s "$w/unexpected.log" ] && sed 's/^/     /' "$w/unexpected.log"

    cleanup
    echo "== $backend: $pass passed, $fail failed"
    [ "$fail" = 0 ]
}

backends=()
case "$mode" in
sqlite) backends=(sqlite) ;;
postgres) backends=(postgres) ;;
all) backends=(sqlite postgres) ;;
esac

rc=0
for b in "${backends[@]}"; do
    if [ "$b" = postgres ] && { ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; }; then
        if [ "${CI:-}" = "true" ]; then
            echo "FAIL docker is not available in CI: cannot run the PostgreSQL e2e" >&2
            rc=1
        else
            echo "docker is not available: skipping the PostgreSQL e2e" >&2
        fi
        continue
    fi
    run_backend "$b" || rc=1
    total_pass=$((total_pass + pass))
    total_fail=$((total_fail + fail))
done

echo "== e2e summary: $total_pass passed, $total_fail failed"
[ "$total_fail" = 0 ] && [ "$rc" = 0 ]
