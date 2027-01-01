# Sourced by the scaffold checks: runs a generated application and proves that it is the one that
# answers. A server that an earlier run left behind cannot answer for it.
# shellcheck shell=bash
server_pid=""

free_port() {
    python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

# start_server NAME PORT [VARIABLE=VALUE...]: serve the application of the current directory.
start_server() {
    local name="$1" port="$2" instance headers
    shift 2
    instance="scaffold-$$-$RANDOM"
    cargo build --quiet
    # The program itself, not `cargo run`: `stop_server` must reach the server also when `cargo` is a
    # wrapper that stays its parent.
    env "$@" APP_PORT="$port" ARC_INSTANCE_ID="$instance" \
        "$CARGO_TARGET_DIR/debug/$name" serve >>server.log 2>&1 &
    server_pid=$!
    for _ in {1..240}; do
        headers="$(curl --silent --fail --head --request GET "http://127.0.0.1:$port/health")" || true
        if grep -qi "^x-arc-instance-id: $instance" <<<"$headers"; then
            return
        fi
        kill -0 "$server_pid" 2>/dev/null || break
        sleep 0.25
    done
    echo "$name did not start on port $port" >&2
    tail -n 20 server.log >&2
    return 1
}

stop_server() {
    if [[ -n "$server_pid" ]]; then
        kill "$server_pid" 2>/dev/null || true
        wait "$server_pid" 2>/dev/null || true
        server_pid=""
    fi
}
