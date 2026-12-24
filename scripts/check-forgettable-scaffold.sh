#!/usr/bin/env bash
# Generates an app with two resources, makes a field forgettable with the code of
# docs/forgettable-payloads.md ("A generated app"), and saves, reads, updates, erases and rebuilds
# over HTTP: on SQLite, and on PostgreSQL when ARC_POSTGRES_TEST_DATABASE_URL is set (needs psql).
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
guide="$repo_root/docs/forgettable-payloads.md"
work="$(mktemp -d)"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$repo_root/target/scaffold-check}"
export ARC_CLI_TEST_LOCAL_ROOT="$repo_root"
postgres_url="${ARC_POSTGRES_TEST_DATABASE_URL:-}"
schema="arc_forget_app_$$"
port=39083
api="http://127.0.0.1:$port/api"
server_pid=""

stop() {
    if [[ -n "$server_pid" ]]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
        server_pid=""
    fi
}

cleanup() {
    status=$?
    stop
    if [[ $status -ne 0 ]]; then
        find "$work" -name server.log -exec tail -n 20 {} \; >&2
    fi
    if [[ -n "$postgres_url" ]]; then
        psql "$postgres_url" --quiet --command "DROP SCHEMA IF EXISTS $schema CASCADE" 2>/dev/null || true
    fi
    rm -rf "$work"
}
trap cleanup EXIT

arc() {
    cargo run --quiet --manifest-path "$repo_root/crates/arc-cli/Cargo.toml" -- "$@"
}

# The code block of the guide that starts with the comment "// $1", without its indentation.
guide_code() {
    awk -v start="// $1" '
        { line = $0; sub(/^ +/, "", line) }
        !on && line == start { on = 1; indent = index($0, "//") - 1; next }
        on && line == "```" { exit }
        on { print substr($0, indent + 1) }
    ' "$guide" >"$work/block"
    test -s "$work/block" || { echo "no code for $1 in the guide" >&2; exit 1; }
    cat "$work/block"
}

# expect STATUS TEXT METHOD PATH [JSON]
expect() {
    local status="$1" text="$2" method="$3" path="$4"
    local answer
    answer="$(curl --silent --write-out ' %{http_code}' --request "$method" \
        --header 'content-type: application/json' ${5:+--data "$5"} "$api$path")"
    if [[ "$answer" != *"$text"*" $status" ]]; then
        echo "$method $path: expected $status with '$text', got: $answer" >&2
        exit 1
    fi
}

serve() {
    env "$@" cargo run --quiet -- serve >>server.log 2>&1 &
    server_pid=$!
    for _ in {1..240}; do
        if curl --silent --fail "http://127.0.0.1:$port/health" >/dev/null; then
            return
        fi
        kill -0 "$server_pid" 2>/dev/null || break
        sleep 0.25
    done
    echo "the server did not start" >&2
    exit 1
}

check() {
    local database="$1" url="$2"
    cd "$work"
    arc new "forget-$database" --no-git --database "$database"
    cd "forget-$database"
    # Customer is not the last one, whose engine is `web::Data<ProjectionEngine>`.
    arc generate resource Customer --api
    arc generate resource Order --api

    local customer=src/domain/customer
    guide_code "$customer/aggregate.rs" >"$work/forgettable"
    sed -i "/^impl Aggregate for CustomerAggregate {/r $work/forgettable" "$customer/aggregate.rs"
    guide_code "$customer/erase.rs" >"$customer/erase.rs"
    echo 'pub mod erase;' >>"$customer/mod.rs"
    sed -i 's/\.service(delete_customer)/&.service(super::erase::erase_customer)/' "$customer/api.rs"
    cargo fmt

    cp .env.example .env
    sed -i -e '/^APP_PORT=/d' -e '/^DATABASE_URL=/d' -e "s/generate-me/$(printf '0a%.0s' {1..64})/" .env
    cat >>.env <<ENV
APP_PORT=$port
DATABASE_URL=$url
ARC_FORGETTABLE_PAYLOADS=true
EVENT_INTEGRITY_KEY=forgettable-scaffold-key-0123456789abcdef
ENV
    cargo run --quiet -- setup
    cargo clippy --quiet --all-targets -- -D warnings
    cargo test --quiet

    serve
    expect 201 Zyxgard POST /customers '{"id":"c-1","name":"Zyxgard One"}'
    expect 201 Bob POST /customers '{"id":"c-2","name":"Bob"}'
    expect 201 Book POST /orders '{"id":"o-1","name":"Book"}'
    expect 200 '"name":"Zyxgard One"' GET /customers/c-1
    expect 200 Zyxgard PUT /customers/c-1 '{"name":"Zyxgard Two"}'
    expect 200 '"name":"Zyxgard Two"' GET /customers/c-1

    expect 200 '{"events":2}' DELETE /customers/c-1/personal-data
    expect 200 '{"events":0}' DELETE /customers/c-1/personal-data
    expect 200 '"name":"[erased]"' GET /customers/c-1
    expect 200 '"name":"Bob"' GET /customers/c-2
    expect 200 '"name":"Book"' GET /orders/o-1
    dump "$database" "$url" >"$work/dump"
    grep -q 'Bob' "$work/dump"
    if grep -q 'Zyxgard' "$work/dump" server.log; then
        echo "the erased name is still in the database or the log" >&2
        exit 1
    fi

    # The aggregate still takes commands, and its projector copes with the erased events.
    expect 200 Again PUT /customers/c-1 '{"name":"Again"}'
    expect 200 '"name":"Again"' GET /customers/c-1
    stop
    serve ARC_PROJECTIONS_REBUILD=CustomerProjector
    expect 200 '"name":"Again"' GET /customers/c-1
    expect 200 '{"events":1}' DELETE /customers/c-1/personal-data
    expect 200 '"name":"[erased]"' GET /customers/c-1
    expect 200 Last PUT /customers/c-1 '{"name":"Last"}'
    expect 200 '"name":"Last"' GET /customers/c-1
    stop
    echo "Forgettable payloads in a generated app passed on $database."
}

dump() {
    if [[ "$1" == sqlite ]]; then
        sqlite3 "$2" .dump
    else
        local table
        for table in $(psql "$postgres_url" --tuples-only --no-align --command \
            "SELECT tablename FROM pg_tables WHERE schemaname = '$schema'"); do
            psql "$postgres_url" --tuples-only --command "SELECT * FROM $schema.$table"
        done
    fi
}

check sqlite database/database.sqlite
if [[ -n "$postgres_url" ]]; then
    psql "$postgres_url" --quiet --command "CREATE SCHEMA $schema"
    separator='?'
    if [[ "$postgres_url" == *\?* ]]; then separator='&'; fi
    check postgres "$postgres_url${separator}options=-csearch_path%3D$schema"
else
    echo "Skipped PostgreSQL: ARC_POSTGRES_TEST_DATABASE_URL is not set."
fi
