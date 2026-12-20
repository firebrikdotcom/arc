# shellcheck shell=bash disable=SC2034 # variables are read by the scripts that source this
# Shared by .agents/setup, .agents/resume and .agents/services. Sourced, never run.
#
# One rule decides every path here: on a Firebrik hosted server only
# /home/firebrik is certain to outlive a stop and start, so the toolchain and
# everything that changes while working live under $HOME, and only system
# packages and single static binaries go on the system (they are part of the
# saved template).

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

# Pinned versions. Every download is checked against the checksum written
# here, not against whatever the server returned today.
RUST_TOOLCHAIN=1.100.1
RUSTUP_VERSION=1.29.4
RUSTUP_SHA256=dd881cd289f588cae10e098b675fe77e2dc66cba7246a2ef2381f33a0f363c13
NODE_MAJOR=22
PG_VERSION=16
PG_BIN=/usr/lib/postgresql/$PG_VERSION/bin
# The version .github/workflows/ci.yml installs (NATS_SERVER_VERSION).
NATS_VERSION=v2.14.1
NATS_SHA256=4638c389af67d4c747f5b3e6a9d363bfe8f6b86de37d7c4ee3a36b283a5c2ce2
REDPANDA_CONNECT_VERSION=4.124.0
REDPANDA_CONNECT_SHA256=08e2db1bc3bfc6a23759294f3a3c7a994fc34fc96f603fc5b36499f8c182cf4b
CARGO_WATCH_VERSION=v8.5.3
CARGO_WATCH_SHA256=b4366577bd16763c86820a750ead8a7bc5b838914b75ace05dc9896552e04e57

# Deliberately not named after the checkout: the data belongs to the machine.
# Fixed paths, not XDG variables: a shell that sets those would look for the
# database somewhere other than where resume started it.
DATA_HOME=$HOME/.local/share/arc
STATE_HOME=$HOME/.local/state/arc
PG_DATA=$DATA_HOME/postgres
RUN_DIR=$STATE_HOME/run
LOG_DIR=$STATE_HOME/log

# The test database account, the same one the CI test job's postgres:16
# service creates. It guards nothing: Postgres listens on loopback only.
DB_USER=arc
DB_PASSWORD=arc
DB_NAME=arc_test
DB_PORT=5432
PG_TEST_URL=postgres://$DB_USER:$DB_PASSWORD@127.0.0.1:$DB_PORT/$DB_NAME

# The application the services run, on the SQLite database setup migrates.
WEB_HOST=127.0.0.1
WEB_PORT=8080
SQLITE_DB=database/database.sqlite

case ":$PATH:" in *":$HOME/.cargo/bin:"*) ;; *) PATH=$HOME/.cargo/bin:$PATH ;; esac
export PATH

say() { printf '%s\n' "$*"; }
fail() { printf 'error: %s\n' "$*" >&2; exit 1; }

postgres_installed() { [ -x "$PG_BIN/pg_ctl" ] && [ -s "$PG_DATA/PG_VERSION" ]; }

# One value of a dotenv file, without evaluating the file.
env_value() { # KEY FILE
  [ -f "$2" ] || return 0
  sed -n "s/^$1=//p" "$2" | head -n 1 | sed -e 's/^"\(.*\)"$/\1/'
}

# Runs a build command with none of the caller's variables. Firebrik exports
# the environment's variables to these scripts, and cargo writes the
# environment it saw into dep-info files under target/: a variable that
# reached a build would be on disk, and the template would be refused.
clean_env() {
  env -i HOME="$HOME" PATH="$PATH" USER="${USER:-$(id -un)}" LANG=C.UTF-8 \
    TERM=dumb CARGO_TERM_COLOR=never "$@"
}

# Firebrik's runner holds a lock on a descriptor it never closes. A process
# that inherited it would keep the lock for as long as it lives, and every
# later resume would be skipped as "already running". So: nothing above 2.
close_inherited() {
  local fd
  for fd in /proc/self/fd/*; do
    fd=${fd##*/}
    case "$fd" in *[!0-9]*) continue ;; esac
    if [ "$fd" -gt 2 ]; then eval "exec $fd>&-" 2>/dev/null || :; fi
  done
}

# arc-cli's binary is also named `arc`, so any build of the whole workspace
# (`make test`, `cargo test --workspace`) can leave the generator, not the app,
# at target/debug/arc. This puts the app back; when nothing changed cargo only
# relinks, in about a second.
app_binary() {
  grep -qF 'Arc application generator' "$ROOT/target/debug/arc" || return 0
  mkdir -p "$LOG_DIR"
  (
    cd "$ROOT" && close_inherited
    clean_env cargo build -p arc --bin arc >> "$LOG_DIR/build.log" 2>&1 < /dev/null
  )
}
