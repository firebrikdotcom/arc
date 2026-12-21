#!/usr/bin/env bash
# Production-scale load test of arc-laravel on a local RELEASE build of the e2e application
# (crates/arc-laravel/tests/e2e-app), on SQLite and PostgreSQL, with an integrity audit of the
# database after every scenario.
#
#   scripts/load-test-arc-laravel.sh [sqlite|postgres|all] [cargo build arguments, e.g. --locked]
#
# Knobs (environment):
#   LOAD_DURATION_S      seconds of load per scenario (default 60)
#   LOAD_CONCURRENCY     concurrent keep-alive connections (default 64)
#   LOAD_PROCS           load generator processes sharing the connections (default 2)
#   LOAD_HOT_STREAMS     streams in the high-contention scenarios (default 4)
#   LOAD_SPREAD_STREAMS  streams in the spread scenarios (default 2000)
#   LOAD_MIXED_STREAMS   streams in the mixed and restart scenarios (default 500)
#   LOAD_GROUP_COMMIT    commands per group-commit batch in the group-commit scenarios (default 32)
#   LOAD_GROUP_WAIT_MS   group-commit wait (default 2)
#   LOAD_GROUP_PG        1 also runs the group-commit scenarios on PostgreSQL (default 0)
#   LOAD_SCENARIOS       space-separated subset of: contention spread mixed gc-spread
#                        gc-contention restart (default: all; gc-* only on SQLite unless LOAD_GROUP_PG=1)
#   LOAD_RESTART_SIGNAL  signal that stops the server mid-load in `restart` (default KILL: a crash)
#   LOAD_TIMEOUT_S       per-request client timeout (default 30)
#   LOAD_KEEP=1          keep the work directory (logs, raw results, the PostgreSQL log) after the run
#   LOAD_PG_ARGS         extra PostgreSQL server options, e.g. "-c log_lock_waits=on"
#   LOAD_PG_DIRECT=1     connect to the container's address instead of the published port
#   LOAD_PG_DOCKER_ARGS  extra `docker run` arguments for the PostgreSQL container (diagnosis,
#                        e.g. "--cap-add=SYS_PTRACE")
#
# Scenarios (each on a fresh database and a fresh server process):
#   contention     deposits to LOAD_HOT_STREAMS streams: lost optimistic races must be 409
#   spread         deposits spread over LOAD_SPREAD_STREAMS streams
#   mixed          40% plain deposits, 20% transactional deposits (customers row + command in
#                  arc_laravel::transaction), 40% reads (snapshot + tail) over LOAD_MIXED_STREAMS
#   gc-spread      spread with ARC_GROUP_COMMIT_MAX_COMMANDS=LOAD_GROUP_COMMIT (compare to spread)
#   gc-contention  contention with group commit (compare to contention)
#   restart        mixed, with the server stopped by LOAD_RESTART_SIGNAL halfway and restarted
#                  2 s later while the clients keep going; the scheduled relay then delivers what
#                  the dead process left pending
#
# Every deposit carries a unique amount (odd for transactional deposits), so the audit can tie
# each event to the request that wrote it. After the load the script waits for every event to
# be acknowledged and the after-response listener to go quiet, then checks: no lost event
# (every 2xx deposit has exactly one event), no duplicate, no event for a request that was
# answered 409/422/refused, contiguous per-stream sequences, every event acknowledged (the
# cursor's compaction lag is reported), every event delivered to the listener at least once
# (redeliveries counted apart from missing or phantom deliveries), snapshots fewer than 5 events
# behind their stream whose state equals the replay, and customers rows equal to the events of
# their transaction.
#
# PostgreSQL runs in a throwaway container (arc-test-laravel-load-pg-*, labelled
# arc.project=arc and arc.test=arc-laravel-load plus the owner's host, pid and start time, data
# on a tmpfs, one database per scenario). It, the servers and the load generators are removed
# on every exit path; containers an interrupted run left behind are swept first.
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

duration="${LOAD_DURATION_S:-60}"
concurrency="${LOAD_CONCURRENCY:-64}"
procs="${LOAD_PROCS:-2}"
hot="${LOAD_HOT_STREAMS:-4}"
spread="${LOAD_SPREAD_STREAMS:-2000}"
mixed="${LOAD_MIXED_STREAMS:-500}"
gc="${LOAD_GROUP_COMMIT:-32}"
gc_wait="${LOAD_GROUP_WAIT_MS:-2}"
gc_pg="${LOAD_GROUP_PG:-0}"
scenarios="${LOAD_SCENARIOS:-contention spread mixed gc-spread gc-contention restart}"
restart_signal="${LOAD_RESTART_SIGNAL:-KILL}"
req_timeout="${LOAD_TIMEOUT_S:-30}"

export TMPDIR="${TMPDIR:-$HOME/.cache/arc-laravel-tmp}"
mkdir -p "$TMPDIR"
work="$(mktemp -d "$TMPDIR/arc-laravel-load.XXXXXX")"

for tool in curl python3; do
    command -v "$tool" >/dev/null 2>&1 || {
        echo "$tool is required" >&2
        exit 1
    }
done

server_pid=""
scheduler_pid=""
load_pid=""
step_pid=""
container=""
# Runs a step in the background and waits for it, so a TERM or INT is handled at once (bash runs
# traps only between foreground commands) and cleanup can stop the step: `step OUT CMD...`.
step() {
    local out="$1" rc
    shift
    "$@" >"$out" &
    step_pid=$!
    wait "$step_pid"
    rc=$?
    step_pid=""
    return "$rc"
}
cleanup() {
    local p
    for p in "$step_pid" "$load_pid" "$scheduler_pid" "$server_pid"; do
        [ -n "$p" ] || continue
        kill "$p" 2>/dev/null
        wait "$p" 2>/dev/null
    done
    step_pid=""
    load_pid=""
    scheduler_pid=""
    server_pid=""
    if [ -n "$container" ]; then
        [ "${LOAD_KEEP:-0}" = 1 ] && docker logs "$container" >"$work/postgres.log" 2>&1
        docker rm -f "$container" >/dev/null 2>&1 || true
        container=""
    fi
}
# shellcheck disable=SC2329 # invoked by the traps below
final_cleanup() {
    cleanup
    if [ "${LOAD_KEEP:-0}" != "1" ]; then rm -rf "$work"; else echo "kept $work" >&2; fi
}
trap final_cleanup EXIT
trap 'final_cleanup; exit 130' INT
trap 'final_cleanup; exit 143' TERM HUP

# The load generator and the auditor: Python 3 standard library only.
tool="$work/loadtool.py"
cat >"$tool" <<'PY'
import asyncio, json, math, multiprocessing as mp, os, random, signal, socket, sqlite3, subprocess, sys, time
from collections import Counter, defaultdict


# ---------------------------------------------------------------- HTTP/1.1 keep-alive client
class Conn:
    def __init__(self, host, port):
        self.host, self.port, self.r, self.w = host, port, None, None

    async def open(self):
        self.r, self.w = await asyncio.open_connection(self.host, self.port)

    def close(self):
        if self.w is not None:
            try:
                self.w.close()
            except Exception:
                pass
        self.r = self.w = None

    async def request(self, method, path):
        if self.w is None:
            await self.open()
        self.w.write(f"{method} {path} HTTP/1.1\r\nHost: {self.host}\r\nAccept: application/json\r\n"
                     f"Content-Length: 0\r\n\r\n".encode())
        await self.w.drain()
        line = await self.r.readline()
        if not line:
            raise ConnectionResetError("eof before status")
        status = int(line.split()[1])
        length, chunked, close = None, False, False
        while True:
            h = await self.r.readline()
            if h in (b"\r\n", b"\n", b""):
                break
            k, _, v = h.decode("latin1").partition(":")
            k, v = k.strip().lower(), v.strip().lower()
            if k == "content-length":
                length = int(v)
            elif k == "transfer-encoding" and "chunked" in v:
                chunked = True
            elif k == "connection" and v == "close":
                close = True
        if chunked:
            body = b""
            while True:
                size = int((await self.r.readline()).strip().split(b";")[0], 16)
                if size == 0:
                    await self.r.readline()
                    break
                body += await self.r.readexactly(size)
                await self.r.readline()
        elif length is not None:
            body = await self.r.readexactly(length)
        else:
            body = await self.r.read()
            close = True
        if close:
            self.close()
        return status, body


def parse_mix(text):
    mix = []
    for part in text.split(","):
        k, _, v = part.partition("=")
        mix.append((k, float(v)))
    return mix


async def worker_proc_main(cfg, idx, out_path):
    host, port = "127.0.0.1", cfg["port"]
    streams = [f"{cfg['prefix']}{i}" for i in range(cfg["streams"])]
    kinds, weights = zip(*parse_mix(cfg["mix"]))
    deadline = time.monotonic() + cfg["duration"]
    nprocs = cfg["procs"]
    counter = [0]
    lat = defaultdict(list)
    status = defaultdict(Counter)
    errors = defaultdict(Counter)
    ok_amounts, rejected_amounts, unknown_amounts, err5xx_amounts = [], [], [], []
    rng = random.Random(cfg["seed"] * 1000 + idx)

    async def one(conn):
        kind = rng.choices(kinds, weights)[0]
        sid = rng.choice(streams)
        amount = None
        if kind == "read":
            path = f"/api/accounts/{sid}"
            method = "GET"
        else:
            counter[0] += 1
            # Unique over the run: (n * procs + idx), then odd for transactional deposits.
            amount = 2 * (counter[0] * nprocs + idx) + (1 if kind == "tx" else 0) + 2
            route = "deposit-tx" if kind == "tx" else "deposit"
            path = f"/api/accounts/{sid}/{route}/{amount}"
            method = "POST"
        sent = False
        t0 = time.monotonic()
        try:
            if conn.w is None:
                await conn.open()
            sent = True
            st, _ = await asyncio.wait_for(conn.request(method, path), cfg["timeout"])
        except asyncio.TimeoutError:
            conn.close()
            errors[kind]["timeout"] += 1
            if amount is not None:
                unknown_amounts.append(amount)
            return
        except ConnectionRefusedError:
            conn.close()
            errors[kind]["refused"] += 1
            if amount is not None:
                rejected_amounts.append(amount)
            await asyncio.sleep(0.05)
            return
        except (ConnectionError, OSError, asyncio.IncompleteReadError, ValueError, IndexError) as e:
            conn.close()
            errors[kind][type(e).__name__] += 1
            if amount is not None:
                (unknown_amounts if sent else rejected_amounts).append(amount)
            await asyncio.sleep(0.01)
            return
        dt = time.monotonic() - t0
        status[kind][st] += 1
        lat[kind].append(dt)
        if amount is not None:
            if 200 <= st < 300:
                ok_amounts.append(amount)
            elif st in (409, 422):
                rejected_amounts.append(amount)
            else:
                err5xx_amounts.append(amount)

    parent = os.getppid()

    async def loop():
        conn = Conn(host, port)
        # Stop at the deadline, or at once if the parent died (killed without a chance to stop us).
        while time.monotonic() < deadline and os.getppid() == parent:
            await one(conn)
        conn.close()

    per = cfg["concurrency"] // nprocs + (1 if idx < cfg["concurrency"] % nprocs else 0)
    started = time.monotonic()
    await asyncio.gather(*(loop() for _ in range(per)))
    elapsed = time.monotonic() - started
    with open(out_path, "w") as f:
        json.dump({"elapsed": elapsed, "lat": lat, "status": {k: dict(v) for k, v in status.items()},
                   "errors": {k: dict(v) for k, v in errors.items()}, "ok": ok_amounts,
                   "rejected": rejected_amounts, "unknown": unknown_amounts, "err5xx": err5xx_amounts}, f)


def run_proc(cfg, idx, out_path):
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    asyncio.run(worker_proc_main(cfg, idx, out_path))


def pct(values, p):
    if not values:
        return float("nan")
    values = sorted(values)
    k = max(0, min(len(values) - 1, math.ceil(p / 100 * len(values)) - 1))
    return values[k]


def cmd_load(argv):
    cfg = json.loads(argv[0])
    out = argv[1]
    parts = [f"{out}.{i}" for i in range(cfg["procs"])]
    # Daemon workers, and an interrupt of this process stops them at once, so an interrupted run
    # leaves no generator behind (the script's cleanup only signals this process).
    # `fork`: each worker's parent is this process, so a worker sees it die (getppid changes)
    # even when it was killed without a chance to stop them.
    ctx = mp.get_context("fork")
    ps = [ctx.Process(target=run_proc, args=(cfg, i, parts[i]), daemon=True) for i in range(cfg["procs"])]

    def stop(signum, _frame):
        for p in ps:
            if p.is_alive():
                p.terminate()
        for p in ps:
            p.join(5)
            if p.is_alive():
                p.kill()
        for part in parts:
            try:
                os.unlink(part)
            except OSError:
                pass
        sys.exit(128 + signum)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    for p in ps:
        p.start()
    for p in ps:
        p.join()
    merged = {"elapsed": 0.0, "lat": defaultdict(list), "status": defaultdict(Counter),
              "errors": defaultdict(Counter), "ok": [], "rejected": [], "unknown": [], "err5xx": []}
    for part in parts:
        with open(part) as f:
            d = json.load(f)
        os.unlink(part)
        merged["elapsed"] = max(merged["elapsed"], d["elapsed"])
        for k, v in d["lat"].items():
            merged["lat"][k].extend(v)
        for k, v in d["status"].items():
            merged["status"][k].update({int(s): n for s, n in v.items()})
        for k, v in d["errors"].items():
            merged["errors"][k].update(v)
        for key in ("ok", "rejected", "unknown", "err5xx"):
            merged[key].extend(d[key])
    summary = {"elapsed": round(merged["elapsed"], 2), "kinds": {}}
    all_lat = []
    total = 0
    for kind in sorted(set(merged["status"]) | set(merged["errors"])):
        l = merged["lat"].get(kind, [])
        all_lat.extend(l)
        n = sum(merged["status"][kind].values()) + sum(merged["errors"][kind].values())
        total += n
        summary["kinds"][kind] = {
            "requests": n, "status": dict(sorted(merged["status"][kind].items())),
            "errors": dict(merged["errors"][kind]),
            "p50_ms": round(pct(l, 50) * 1000, 2), "p95_ms": round(pct(l, 95) * 1000, 2),
            "p99_ms": round(pct(l, 99) * 1000, 2), "max_ms": round(max(l) * 1000, 2) if l else None}
    summary["requests"] = total
    summary["rps"] = round(total / merged["elapsed"], 1) if merged["elapsed"] else 0
    summary["p50_ms"] = round(pct(all_lat, 50) * 1000, 2)
    summary["p95_ms"] = round(pct(all_lat, 95) * 1000, 2)
    summary["p99_ms"] = round(pct(all_lat, 99) * 1000, 2)
    with open(out, "w") as f:
        json.dump({"summary": summary, "ok": merged["ok"], "rejected": merged["rejected"],
                   "unknown": merged["unknown"], "err5xx": merged["err5xx"]}, f)
    print(json.dumps(summary))


# ---------------------------------------------------------------- database access for the audit
class Db:
    def __init__(self, spec):
        self.spec = spec

    def rows(self, sql):
        if self.spec.startswith("sqlite:"):
            con = sqlite3.connect(self.spec[7:], timeout=30)
            try:
                return [tuple("" if c is None else str(c) for c in r) for r in con.execute(sql)]
            finally:
                con.close()
        _, container, dbname = self.spec.split(":", 2)
        out = subprocess.run(["docker", "exec", container, "psql", "-h", "127.0.0.1", "-U", "arc", "-d", dbname,
                              "-qAt", "-F", "\t", "-v", "ON_ERROR_STOP=1", "-c", sql],
                             check=True, capture_output=True, text=True).stdout
        return [tuple(line.split("\t")) for line in out.splitlines() if line != ""]

    def one(self, sql):
        r = self.rows(sql)
        return r[0][0] if r else ""


def cmd_open(argv):
    # Opens the streams, 32 at a time: `open port prefix count`
    port, prefix, count = int(argv[0]), argv[1], int(argv[2])

    async def main():
        q = asyncio.Queue()
        for i in range(count):
            q.put_nowait(f"{prefix}{i}")
        bad = Counter()

        async def w():
            c = Conn("127.0.0.1", port)
            while not q.empty():
                sid = q.get_nowait()
                for _ in range(20):
                    try:
                        st, _ = await c.request("POST", f"/api/accounts/{sid}")
                    except Exception as e:
                        c.close()
                        bad[type(e).__name__] += 1
                        await asyncio.sleep(0.05)
                        continue
                    if st == 200:
                        break
                    bad[st] += 1
                    await asyncio.sleep(0.01)
                else:
                    raise SystemExit(f"could not open {sid}")
            c.close()

        t0 = time.monotonic()
        await asyncio.gather(*(w() for _ in range(32)))
        print(json.dumps({"opened": count, "seconds": round(time.monotonic() - t0, 2),
                          "retries": {str(k): v for k, v in bad.items()}}))

    asyncio.run(main())


def http_get(port, path):
    import urllib.request
    with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=60) as r:
        return r.read().decode()


# Events above the cursor that no acknowledgement covers: undelivered as far as the store knows.
UNACKED = "SELECT COUNT(*) FROM events e JOIN event_publication_cursors c ON c.aggregate_type = e.aggregate_type " \
    "WHERE e.id > c.last_event_id AND NOT EXISTS (SELECT 1 FROM event_publication_acks a WHERE a.id = e.id)"


def cmd_drain(argv):
    # Waits until every event is acknowledged and the listener went quiet: `drain db port timeout`.
    # The cursor itself may stay below acknowledged events: a flush that missed its lock leaves
    # the compaction to the next acknowledgement or relay pass (reported by the audit).
    db, port, timeout = Db(argv[0]), int(argv[1]), float(argv[2])
    t0 = time.monotonic()
    last_seen, stable = -1, 0
    while time.monotonic() - t0 < timeout:
        unacked = int(db.one(UNACKED) or 0)
        seen = json.loads(http_get(port, "/api/e2e/status"))["listener_seen"]
        stable = stable + 1 if seen == last_seen else 0
        last_seen = seen
        if unacked == 0 and stable >= 3:
            print(json.dumps({"drained": True, "seconds": round(time.monotonic() - t0, 1)}))
            return
        time.sleep(0.5)
    print(json.dumps({"drained": False, "seconds": round(time.monotonic() - t0, 1), "unacknowledged": unacked}))


def cmd_audit(argv):
    # `audit db port results.json [deliveries_from_event_id] [deliveries-file]`
    db, port, results = Db(argv[0]), int(argv[1]), json.load(open(argv[2]))
    boundary = int(argv[3]) if len(argv) > 3 and argv[3] else 0
    v = {}  # violations (must be 0)
    info = {}

    ev = db.rows("SELECT id, event_id, aggregate_id, sequence, event_type, payload FROM events "
                 "WHERE aggregate_type = 'Account' ORDER BY id")
    info["events"] = len(ev)
    v["duplicate_event_ids"] = len(ev) - len({r[1] for r in ev})
    streams = defaultdict(list)
    amounts = Counter()
    tx_event_amounts = Counter()
    opens = Counter()
    for _id, _eid, agg, seq, etype, payload in ev:
        streams[agg].append((int(seq), etype, payload))
        if etype == "Deposited":
            a = json.loads(payload)["amount"]
            amounts[a] += 1
            if a % 2 == 1:
                tx_event_amounts[(agg, a)] += 1
        elif etype == "AccountOpened":
            opens[agg] += 1
    noncontig = 0
    for agg, rows in streams.items():
        seqs = sorted(s for s, _, _ in rows)
        if seqs != list(range(1, len(seqs) + 1)):
            noncontig += 1
    v["streams_with_noncontiguous_sequences"] = noncontig
    v["streams_opened_more_than_once"] = sum(1 for n in opens.values() if n > 1)
    v["streams_whose_first_event_is_not_open"] = sum(
        1 for rows in streams.values() if min(rows)[1] != "AccountOpened")
    info["streams"] = len(streams)

    ok, rejected = Counter(results["ok"]), set(results["rejected"])
    unknown, err5xx = set(results["unknown"]), set(results["err5xx"])
    v["lost_events_2xx_without_event"] = sum(1 for a in ok if amounts[a] == 0)
    v["duplicate_events_same_request"] = sum(n - 1 for n in amounts.values() if n > 1)
    v["events_for_409_422_or_unsent"] = sum(1 for a in amounts if a in rejected)
    v["events_for_unknown_amounts"] = sum(1 for a in amounts if a not in ok and a not in rejected
                                          and a not in unknown and a not in err5xx)
    info["5xx_committed_anyway"] = sum(1 for a in err5xx if amounts[a] > 0)
    info["5xx_not_committed"] = sum(1 for a in err5xx if amounts[a] == 0)
    info["unknown_outcome_committed"] = sum(1 for a in unknown if amounts[a] > 0)
    info["unknown_outcome_not_committed"] = sum(1 for a in unknown if amounts[a] == 0)

    # Atomicity: the customers row of an open or a transactional deposit exists iff its event does.
    cust = db.rows("SELECT account_id, name FROM customers")
    cust_open = Counter(a for a, n in cust if n == "api")
    cust_tx = Counter((a, int(n.split(":", 1)[1])) for a, n in cust if n.startswith("deposit:"))
    v["open_customers_rows_without_event_or_vice_versa"] = sum(
        abs(cust_open[k] - opens[k]) for k in set(cust_open) | set(opens))
    v["tx_customers_rows_without_event_or_vice_versa"] = sum(
        abs(cust_tx[k] - tx_event_amounts[k]) for k in set(cust_tx) | set(tx_event_amounts))
    info["tx_deposits_committed"] = sum(tx_event_amounts.values())

    # Snapshots: at the last multiple of 5, never ahead of the stream, state equal to the replay.
    snaps = db.rows("SELECT aggregate_id, version, state FROM snapshots WHERE aggregate_type = 'Account'")
    info["snapshots"] = len(snaps)
    ahead = lag = bad_state = 0
    have = set()
    for agg, ver, state in snaps:
        ver = int(ver)
        have.add(agg)
        rows = sorted(streams.get(agg, []))
        if ver > len(rows):
            ahead += 1
            continue
        # Policy EveryNEvents(5): a command snapshots once its new version is 5 past the
        # snapshot it loaded, so the stored one is never 5 or more behind the stream.
        if len(rows) - ver >= 5:
            lag += 1
        st = json.loads(state)
        st = st.get("state", st)
        bal = sum(json.loads(p)["amount"] for s, t, p in rows[:ver] if t == "Deposited")
        if st.get("version") != ver or st.get("balance") != bal or not st.get("opened"):
            bad_state += 1
    v["snapshots_ahead_of_stream"] = ahead
    v["snapshots_with_wrong_state"] = bad_state
    v["snapshots_5_or_more_behind_stream"] = lag
    info["streams_with_5plus_events_and_no_snapshot"] = sum(
        1 for agg, rows in streams.items() if len(rows) >= 5 and agg not in have)

    # Publication: every event acknowledged. The cursor's lag below acknowledged events (a
    # compaction a flush left for later) is reported, not a violation.
    head = int(db.one("SELECT COALESCE(MAX(id),0) FROM events") or 0)
    cur = int(db.one("SELECT COALESCE(MAX(last_event_id),0) FROM event_publication_cursors WHERE aggregate_type='Account'") or 0)
    info["cursor"], info["head"] = cur, head
    v["unacknowledged_after_drain"] = int(db.one(UNACKED) or 0)
    info["events_above_cursor_acknowledged"] = int(db.one(
        "SELECT COUNT(*) FROM events e JOIN event_publication_cursors c ON c.aggregate_type = e.aggregate_type "
        "WHERE e.id > c.last_event_id") or 0) - v["unacknowledged_after_drain"]
    info["leftover_acks"] = int(db.one("SELECT COUNT(*) FROM event_publication_acks") or 0)

    # After-response listener (this server process only: events with id > boundary).
    lines = [l for l in http_get(port, "/api/e2e/deliveries").splitlines() if l]
    seen = Counter(lines)
    expected = Counter(f"{etype} {agg}#{seq}" for _id, _eid, agg, seq, etype, _p in ev if int(_id) > boundary)
    if boundary:
        # Deliveries of events the dead process committed, redelivered by nobody but the relay,
        # are not expected here; deliveries of older events by this process are allowed.
        older = {f"{etype} {agg}#{seq}" for _id, _eid, agg, seq, etype, _p in ev if int(_id) <= boundary}
    else:
        older = set()
    v["listener_missing_deliveries"] = sum(1 for k in expected if seen[k] == 0)
    v["listener_phantom_deliveries"] = sum(n for k, n in seen.items() if k not in expected and k not in older)
    info["listener_deliveries"] = len(lines)
    info["listener_redeliveries_allowed"] = sum(n - 1 for k, n in seen.items() if n > 1)
    info["listener_deliveries_of_pre_restart_events"] = sum(n for k, n in seen.items() if k in older)

    verdict = "PASS" if all(n == 0 for n in v.values()) else "FAIL"
    print(json.dumps({"verdict": verdict, "violations": v, "info": info}))


if __name__ == "__main__":
    {"load": cmd_load, "open": cmd_open, "drain": cmd_drain, "audit": cmd_audit}[sys.argv[1]](sys.argv[2:])
PY

echo "== machine: $(nproc) CPUs, $(awk '/MemTotal/{printf "%.1f GiB RAM", $2/1048576}' /proc/meminfo), $(uname -sr)"
echo "== building the e2e app (release)"
(cd "$app" && cargo build --release --features postgres "${cargo_args[@]}") || {
    echo "FAIL build"
    exit 1
}
bin="$app/target/release/arc-laravel-e2e-app"
[ -x "$bin" ] || {
    echo "FAIL build: $bin missing"
    exit 1
}

app_key="base64:$(python3 -c 'import base64,os;print(base64.b64encode(os.urandom(32)).decode())')"
free_port() { python3 -c 'import socket;s=socket.socket();s.bind(("127.0.0.1",0));print(s.getsockname()[1])'; }

start_pg() {
    local host now max_age id labels owner_host owner_pid started stale
    host="$(hostname 2>/dev/null || cat /proc/sys/kernel/hostname)"
    now="$(date +%s)"
    max_age=$((2 * 60 * 60))
    for id in $(docker ps -aq --filter label=arc.project=arc --filter label=arc.test=arc-laravel-load); do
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
            echo "removing stale arc-laravel load container $id ($stale)" >&2
            docker rm -f "$id" >/dev/null || true
        fi
    done
    container="arc-test-laravel-load-pg-$(cat /proc/sys/kernel/random/uuid 2>/dev/null || date +%s%N)"
    # LOAD_PG_DOCKER_ARGS and LOAD_PG_ARGS are deliberately word-split into separate arguments.
    # shellcheck disable=SC2086
    docker run -d --name "$container" \
        --label arc.project=arc --label arc.test=arc-laravel-load \
        --label "arc.owner.host=$host" --label "arc.owner.pid=$$" --label "arc.started=$now" \
        -e POSTGRES_USER=arc -e POSTGRES_PASSWORD=arc -e POSTGRES_DB=arc \
        -p 127.0.0.1::5432 --shm-size=256m ${LOAD_PG_DOCKER_ARGS:-} \
        --tmpfs /var/lib/postgresql/data \
        "$image" -c max_connections=500 ${LOAD_PG_ARGS:-} >/dev/null || return 1
    local _
    for _ in $(seq 1 600); do
        docker exec "$container" psql -h 127.0.0.1 -U arc -d arc -c 'SELECT 1' >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "PostgreSQL did not become ready" >&2
    return 1
}

results=()
rc=0
scenario_index=0

# run_scenario backend name streams mix [group-commit]
run_scenario() {
    local backend="$1" name="$2" streams="$3" mix="$4" group="${5:-1}"
    scenario_index=$((scenario_index + 1))
    local w="$work/$backend-$name-$scenario_index" port dbspec pgport pghost
    mkdir -p "$w"
    echo "== $backend / $name: $streams streams, mix $mix, group commit $group, ${duration}s x $concurrency connections"
    # Production mode: TrustHosts checks the Host header against APP_URL.
    export APP_KEY="$app_key" APP_ENV=production APP_DEBUG=false APP_URL=http://127.0.0.1 LOG_CHANNEL=stderr LOG_LEVEL=info
    export ARC_GROUP_COMMIT_MAX_COMMANDS="$group" ARC_GROUP_COMMIT_MAX_WAIT_MS="$gc_wait"
    if [ "$backend" = sqlite ]; then
        export DB_CONNECTION=sqlite
        export DATABASE_URL="sqlite://$w/app.sqlite?mode=rwc&journal_mode=wal&busy_timeout=5000"
        dbspec="sqlite:$w/app.sqlite"
    else
        local dbname="load_${name//-/_}_$scenario_index"
        docker exec "$container" psql -h 127.0.0.1 -U arc -d arc -qc "CREATE DATABASE $dbname" >/dev/null || return 1
        if [ "${LOAD_PG_DIRECT:-0}" = 1 ]; then
            # The container's own address: no docker-proxy between the app and PostgreSQL.
            pghost="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$container")"
            pgport=5432
        else
            pghost=127.0.0.1
            pgport="$(docker port "$container" 5432/tcp | head -n1 | sed 's/.*://')"
        fi
        export DB_CONNECTION=pgsql DATABASE_URL="postgres://arc:arc@$pghost:$pgport/$dbname"
        dbspec="pg:$container:$dbname"
    fi
    cd "$app" || return 1
    if ! { "$bin" migrate --force >"$w/migrate.log" 2>&1 || "$bin" migrate >>"$w/migrate.log" 2>&1; }; then
        echo "FAIL $backend/$name: migrate"
        tail -5 "$w/migrate.log"
        rc=1
        return 1
    fi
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
        echo "FAIL server did not start" >&2
        tail -n 20 "$w/serve.log" >&2
        return 1
    }
    start || {
        rc=1
        return 1
    }
    local prefix="s"
    step "$w/open.json" python3 "$tool" open "$port" "$prefix" "$streams"
    echo "   opening $streams streams: $(cat "$w/open.json")"
    local cfg
    cfg="{\"port\":$port,\"duration\":$duration,\"concurrency\":$concurrency,\"procs\":$procs,\"streams\":$streams,\"prefix\":\"$prefix\",\"mix\":\"$mix\",\"timeout\":$req_timeout,\"seed\":$RANDOM}"
    python3 "$tool" load "$cfg" "$w/results.json" >"$w/summary.json" &
    load_pid=$!
    local boundary=""
    if [ "$name" = restart ]; then
        step /dev/null sleep $((duration / 2))
        echo "   stopping the server with SIG$restart_signal mid-load"
        kill "-$restart_signal" "$server_pid" 2>/dev/null
        wait "$server_pid" 2>/dev/null
        server_pid=""
        boundary="$(python3 -c 'import sys;sys.path.insert(0,sys.argv[1]);import loadtool;print(loadtool.Db(sys.argv[2]).one("SELECT COALESCE(MAX(id),0) FROM events"))' "$work" "$dbspec")"
        echo "   events at the crash: $boundary; restarting in 2 s"
        sleep 2
        start || {
            rc=1
            return 1
        }
    fi
    wait "$load_pid"
    load_pid=""
    echo "   load: $(cat "$w/summary.json")"
    if [ "$name" = restart ]; then
        # The dead process's pending events are delivered only by the scheduled relay.
        local head _attempt _i
        for _attempt in 1 2 3; do
            ARC_PUBLICATION_GRACE_MS=1000 "$bin" schedule:run >>"$w/scheduler.log" 2>&1 &
            scheduler_pid=$!
            for _i in $(seq 1 350); do
                head="$(python3 -c 'import sys;sys.path.insert(0,sys.argv[1]);import loadtool;d=loadtool.Db(sys.argv[2]);print(d.one("SELECT COALESCE(MAX(id),0) FROM events"), d.one("SELECT COALESCE(MAX(last_event_id),0) FROM event_publication_cursors"))' "$work" "$dbspec")"
                [ "${head% *}" = "${head#* }" ] && break
                kill -0 "$scheduler_pid" 2>/dev/null || break
                sleep 0.2
            done
            kill "$scheduler_pid" 2>/dev/null
            wait "$scheduler_pid" 2>/dev/null
            scheduler_pid=""
            [ "${head% *}" = "${head#* }" ] && break
        done
        echo "   relay: $(grep -o 'delivered=[0-9]*' "$w/scheduler.log" | awk -F= '{s+=$2} END {print s+0}') events delivered by schedule:run"
    fi
    step "$w/drain.json" python3 "$tool" drain "$dbspec" "$port" 120
    echo "   drain: $(cat "$w/drain.json")"
    local audit
    step "$w/audit.json" python3 "$tool" audit "$dbspec" "$port" "$w/results.json" "$boundary"
    audit="$(cat "$w/audit.json")"
    echo "   audit: $audit"
    kill "$server_pid" 2>/dev/null
    wait "$server_pid" 2>/dev/null
    server_pid=""
    local retries_cmd retries_tx exhausted unexpected
    retries_cmd="$(grep -c 'retrying the command' "$w/serve.log")"
    retries_tx="$(grep -c 'retrying the transaction' "$w/serve.log")"
    exhausted="$(grep -c 'retries exhausted' "$w/serve.log")"
    grep -iE "panic|database is locked|ERROR" "$w/serve.log" \
        | grep -viE "account already open|account not open|concurrency conflict|conflict" >"$w/unexpected.log"
    unexpected="$(wc -l <"$w/unexpected.log" | tr -d ' ')"
    echo "   log: first retries cmd=$retries_cmd tx=$retries_tx, exhausted=$exhausted, unexpected error lines=$unexpected"
    [ "$unexpected" != 0 ] && sort "$w/unexpected.log" | sed -E 's/^[^ ]+ +//' | cut -c1-300 | sort | uniq -c | sort -rn | head -5 | sed 's/^/     /'
    results+=("$(python3 - "$backend" "$name" "$w/summary.json" "$audit" "$retries_cmd" "$retries_tx" "$exhausted" "$unexpected" <<'PY'
import json, sys
b, n, s, a, rc, rt, ex, un = sys.argv[1:]
s = json.load(open(s)); a = json.loads(a)
st = {}
err = {}
for k in s["kinds"].values():
    for c, m in k["status"].items(): st[c] = st.get(c, 0) + m
    for c, m in k["errors"].items(): err[c] = err.get(c, 0) + m
codes = " ".join(f"{c}:{m}" for c, m in sorted(st.items()))
errs = " ".join(f"{c}:{m}" for c, m in sorted(err.items())) or "-"
bad = [k for k, v in a["violations"].items() if v]
print(f"| {b} | {n} | {s['requests']} | {s['rps']} | {s['p50_ms']} | {s['p95_ms']} | {s['p99_ms']} | {codes} | {errs} | {rc}/{rt}/{ex} | {un} | {a['verdict']}{(' ' + ','.join(bad)) if bad else ''} |")
PY
)")
    case "$audit" in *'"verdict": "PASS"'*) ;; *) rc=1 ;; esac
}

# A scenario that could not run fails the whole test, and leaves no server or generator behind.
scenario() {
    if ! run_scenario "$@"; then
        rc=1
        results+=("| $1 | $2 | - | - | - | - | - | - | - | - | - | DID NOT RUN |")
        local p
        for p in "$step_pid" "$load_pid" "$scheduler_pid" "$server_pid"; do
            [ -n "$p" ] && kill "$p" 2>/dev/null && wait "$p" 2>/dev/null
        done
        step_pid=""
        load_pid=""
        scheduler_pid=""
        server_pid=""
    fi
}

run_backend() {
    local backend="$1" s
    if [ "$backend" = postgres ]; then
        start_pg || {
            echo "FAIL postgres container did not start"
            rc=1
            return 1
        }
    fi
    for s in $scenarios; do
        case "$s" in
        contention) scenario "$backend" contention "$hot" "plain=1" ;;
        spread) scenario "$backend" spread "$spread" "plain=1" ;;
        mixed) scenario "$backend" mixed "$mixed" "plain=40,tx=20,read=40" ;;
        gc-spread)
            if [ "$backend" = sqlite ] || [ "$gc_pg" = 1 ]; then scenario "$backend" gc-spread "$spread" "plain=1" "$gc"; fi
            ;;
        gc-contention)
            if [ "$backend" = sqlite ] || [ "$gc_pg" = 1 ]; then scenario "$backend" gc-contention "$hot" "plain=1" "$gc"; fi
            ;;
        restart) scenario "$backend" restart "$mixed" "plain=40,tx=20,read=40" ;;
        *) echo "unknown scenario $s" >&2 ;;
        esac
    done
    cleanup
}

backends=()
case "$mode" in
sqlite) backends=(sqlite) ;;
postgres) backends=(postgres) ;;
all) backends=(sqlite postgres) ;;
esac
for b in "${backends[@]}"; do
    if [ "$b" = postgres ] && { ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; }; then
        echo "docker is not available: skipping PostgreSQL" >&2
        continue
    fi
    run_backend "$b"
done

echo
echo "| backend | scenario | requests | req/s | p50 ms | p95 ms | p99 ms | HTTP status | client errors | retries cmd/tx/exhausted | unexpected log lines | integrity |"
echo "|---|---|---|---|---|---|---|---|---|---|---|---|"
printf '%s\n' "${results[@]}"
[ "$rc" = 0 ] && echo "== load test: PASS" || echo "== load test: FAIL"
exit "$rc"
