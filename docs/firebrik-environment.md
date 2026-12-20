# Firebrik Environment

This repository can be added to [Firebrik](https://firebrik.com) as an
**environment**: a hosted server template that starts with everything needed to
work on Arc itself already installed and built. Three scripts define it:

| File               | When Firebrik runs it                                   | What it does                                                         |
| ------------------ | ------------------------------------------------------- | -------------------------------------------------------------------- |
| `.agents/setup`    | Once per build, on a throwaway builder                  | Installs the toolchain, builds the workspace and the frontend        |
| `.agents/resume`   | On every boot and wake of a server from the environment | Generates the server's keys, starts the services, checks them. Installs nothing |
| `.agents/services` | Called by the two above, and by hand on the server      | Starts and stops Postgres and the app on port 8080                   |

`.agents/lib.sh` holds what the three share: the pinned versions and their
checksums, and the paths below.

A hosted server is Debian 12 (bookworm, amd64) with passwordless `sudo`, and it
has **no Docker and no systemd**. CI provisions the same tools as containers
and downloads; here they are installed on the machine itself.

This page is for developing Arc. Applications made with `arc new` do not use
these scripts.

## Adding it in Firebrik

1. **Environment.** Settings > Environments > New environment, with the
   repository's HTTPS address (an SSH address is not accepted). The repository
   is public, so no `FIREBRIK_GIT_TOKEN` is needed:

   ```text
   https://github.com/firebrikdotcom/arc.git
   ```

2. **Build.** Press Build and watch the log. Each step prints the seconds
   elapsed so far. Compiling the test binaries is the last step and is cut off
   at 16 minutes, so the build always finishes inside the builder's 20.
3. **Server.** New server, and choose this environment instead of the Firebrik
   base. When it is ready, the checkout is at `~/arc` and the app is answering
   on `127.0.0.1:8080`.

The template is built from the commit the builder cloned. Changing these
scripts changes nothing on servers that already exist: rebuild, then start a
new server.

## What setup installs

| Part             | Version, and what it matches                                                   |
| ---------------- | ------------------------------------------------------------------------------ |
| Rust             | 1.100.1 with clippy and rustfmt, through rustup 1.29.4. CI uses `stable`       |
| System libraries | `build-essential`, `pkg-config`, OpenSSL, SQLite and libpq development files   |
| Node             | 22, from NodeSource                                                            |
| PostgreSQL       | 16, as the CI test job's `postgres:16` service, with its `arc` / `arc` account and `arc_test` database |
| nats-server      | v2.14.1, the `NATS_SERVER_VERSION` of `.github/workflows/ci.yml`                |
| redpanda-connect | 4.124.0, for `make benthos-lint` and the Benthos routing test                  |
| Chromium         | Playwright's, with its system libraries, for `make e2e`                         |
| cargo-watch      | v8.5.3, prebuilt, for `make dev`                                               |
| Builds           | `cargo fetch --locked`, `cargo build -p arc --bin arc` (as `make e2e-build`), `npm ci`, `npm run build`, and as many test binaries of `cargo test --workspace --all-features` as fit in the time left |
| Database         | `database/database.sqlite`, migrated                                           |

Trust:

- Package repositories that are not Debian's own (NodeSource, and the
  PostgreSQL project's PGDG) are trusted by a signing key fingerprint written
  in the script, not by whatever key the download returned.
- rustup-init, nats-server, redpanda-connect and cargo-watch are downloaded at
  the pinned version and checked against a SHA-256 written in
  `.agents/lib.sh`. The first three match the checksum their publisher
  releases; cargo-watch publishes none, so its value was computed from the
  release file when it was pinned.

The toolchain, `target/` and `~/.cargo/registry` are kept in the template, so
the first `make check` or `make test` on a new server starts from a warm build.

### Leaving parts out

The optional parts can be left out by setting `ARC_SETUP_SKIP` as a variable
of the environment in Firebrik, for example `browser warm`. The names are:

| Name       | Leaves out                                                    |
| ---------- | ------------------------------------------------------------- |
| `postgres` | PostgreSQL. The Postgres tests then skip, as they do locally |
| `nats`     | nats-server. The NATS tests then skip                         |
| `benthos`  | redpanda-connect. `make benthos-lint` then fails, and the routing test skips |
| `browser`  | Chromium. `make e2e` then needs `make e2e-install` first      |
| `watch`    | cargo-watch. `make dev` then needs `cargo install cargo-watch` |
| `warm`     | Building the test binaries. The first `make test` builds them |

**Any variable of 16 bytes or more must not appear in the checkout.** Before
saving a template Firebrik searches the disk for the value of every variable,
secret or not, and refuses the build when it finds one. A value such as
`database/database.sqlite` is in `.env.example`, so setting it as a variable
fails the build. Setup runs cargo and npm with an empty environment for the
same reason: cargo records the environment it saw in files under `target/`.

## Where things live

Only `/home/firebrik` is certain to outlive a server's stop and start, so the
rule is: system packages and single binaries (`/usr/local/bin`) on the system,
the toolchain and anything that changes under the home directory.

| What                 | Where                                                |
| -------------------- | ---------------------------------------------------- |
| The checkout         | `~/arc`                                              |
| Rust toolchain       | `~/.rustup` and `~/.cargo`                           |
| SQLite database      | `~/arc/database/database.sqlite`                     |
| Postgres data        | `~/.local/share/arc/postgres`                        |
| Logs of the services | `~/.local/state/arc/log`                             |
| Pid files, socket    | `~/.local/state/arc/run`                             |
| Secrets              | `~/.env`, written by Firebrik on each boot and wake  |

Setup adds one marked block to `~/.profile` and `~/.bashrc`: it loads
`~/.cargo/env` and, when Postgres is installed, exports
`ARC_POSTGRES_TEST_DATABASE_URL=postgres://arc:arc@127.0.0.1:5432/arc_test`,
the variable the Postgres tests read. A rerun replaces the block.

## Working on a server

The `make` targets are the ones documented everywhere else:

```bash
make check lint test        # the repository gates
make e2e                    # the browser suite, on its own port 18080
make benthos-lint
.agents/services status     # or up, down, restart, logs [web|postgres]
```

| Port  | Service                                                       |
| ----- | ------------------------------------------------------------- |
| 8080  | The app, started by `.agents/resume`                          |
| 18080 | The server `make e2e` starts and stops for the browser suite  |
| 5432  | Postgres, as `arc` / `arc`, with the `arc_test` database      |

All of them listen on loopback only. To open the app from a laptop, forward
the port over the server's SSH connection, for example
`ssh -L 8080:127.0.0.1:8080 <server>`.

`make dev` and `make serve` also listen on 8080. Run `.agents/services down`
before either, and `.agents/services up` to go back.

The app `.agents/services` starts always uses the SQLite database at
`database/database.sqlite`, on `127.0.0.1:8080`, whatever the server's
variables say. It is started with a random `ARC_INSTANCE_ID`, which the app
returns as the `X-Arc-Instance-Id` header, and it only counts as up when
`/health` answers with that value. A server left over on the port from
another process does not pass.

`arc-cli` also builds a binary named `arc`, so after `make test` (or any build
of the whole workspace) `target/debug/arc` can be the generator instead of the
app. Setup, resume and `.agents/services up` notice this and relink the app
with `cargo build -p arc --bin arc`, which takes about a second when nothing
changed; its output goes to `~/.local/state/arc/log/build.log`.

## Secrets

A build is refused when a secret is found on the builder's disk, and a template
is shared by every server started from it, so:

- **Setup writes no secret anywhere.** `.env` is a copy of `.env.example`, with
  its placeholder `SECRET_KEY` and `JWT_SECRET`.
- **Resume generates `SECRET_KEY` and `JWT_SECRET`** in `.env`, 128 hex
  characters each from `/dev/urandom`, on each server's first boot, so two
  servers of the template never share a key. It only replaces a value that is
  still the `.env.example` placeholder, and it makes `.env` readable by its
  owner only.
- **Real credentials go in Firebrik's secrets**, at account, environment or
  server scope. They arrive in `~/.env`, and `.agents/services` exports them
  to the app when it starts it. A real environment variable wins over the
  checkout's `.env`. Run `.agents/services restart` after changing them.
- **A `SECRET_KEY` set as a secret must be at least 64 bytes.** The session
  cookie key is built from it, and a shorter value makes the app panic at
  start.
- **Never set a variable whose value is in the checkout**: see the 16 byte
  rule above.
- **Setup and resume only ever migrate the local SQLite database.** A
  `DATABASE_URL` among the secrets cannot point them, or the app on 8080, at
  another database.

## What differs from CI and a laptop

- **No Docker.** `make docker-build`, `docker-up` and `docker-down` do not
  work. Tests that look for a binary first and Docker second
  (`benthos_projection_routing`, `make benthos-lint`) use the installed
  `nats-server` and `redpanda-connect`; anything that needs Docker alone skips
  or fails as it would on any machine without it.
- **Postgres is a local cluster**, not a container, with the same account and
  database as the CI service.
- **Nothing is supervised.** A service that dies stays down until
  `.agents/resume` or `.agents/services up` runs again.

## Requirements

1. `.agents/setup` must be safe to run twice and must finish well inside the
   builder's 20 minutes on 2 vCPU and 4 GB. The test build is bounded to end
   at 16 minutes; a timeout there is not an error.
2. `.agents/setup` must leave no process running and no secret on disk, and
   must not let the environment's variables reach a build.
3. `.agents/resume` must install nothing, be safe to run on a server whose
   services are already up, and exit non-zero when a check fails.
4. Every process either script starts must be detached, with its standard
   streams redirected and every other inherited descriptor closed. Firebrik
   reads a script's output through a pipe and waits for the pipe to close, and
   it holds a lock on a descriptor of its own: a service that inherits the
   first hangs the run, and one that inherits the second makes every later
   resume skip itself.
5. Every download is pinned to a version and a checksum or signing key
   written in the repository.
6. Nothing outside `.agents/` changes behaviour: the `Makefile`, CI and Docker
   workflows are untouched.

## Verification

Checked on 2026-12-19 in Debian 12 (bookworm, amd64) containers with a
`firebrik` user and a passwordless `sudo` rule, limited to 2 CPUs and 4 GB, no
Docker and no systemd inside, with the scripts started the way Firebrik's
runner starts them: output read through a pipe, a lock held on an extra
inherited descriptor, and two fake variables of 24 random bytes exported.

- Setup from scratch exits 0 in 6 minutes 20 seconds on a busy host, the test
  binaries included, and again in 9 seconds when repeated. The pipe closes, no
  process of the user is left running, and neither fake value is found on
  disk, text or binary.
- On a copy of that disk, resume exits 0 in about one second, gives two
  servers of the same template different 128 character `SECRET_KEY` and
  `JWT_SECRET` values, and releases the runner's lock. `/health` answers 200
  with the `X-Arc-Instance-Id` header, and the app receives the variables of
  `~/.env`. A second resume is a no-op, and after `kill -9` of the app resume
  starts it again. After a build leaves `arc-cli` at `target/debug/arc`,
  resume relinks the app and passes.
- On that server, in a login shell: `make deps-check`, `check`, `lint`,
  `test` (531 passed, 0 failed, 12 ignored, with the NATS, Benthos routing and
  Postgres suites running rather than skipping), `make e2e` (19 passed) and
  `make benthos-lint` pass.
- With `ARC_SETUP_SKIP="postgres benthos browser warm"`, setup exits 0 and
  resume starts the app.

**Not yet verified, because no build has run on Firebrik itself:**

- that the saved template keeps `/home/firebrik` (the checkout, `target/`,
  the toolchain and the Postgres data) as well as the system packages, and
  how long a template of about 13 GB takes to save and start;
- that setup fits the builder's 20 minutes on Firebrik's own hardware and
  network;
- that Chromium starts inside Firebrik's sandbox;
- how Firebrik writes `~/.env` (quoting, `export` prefixes), which
  `.agents/services` reads as shell.

The first real build settles these. Record the result here.

## Decision history

- **2026-12-19: added.** Firebrik environments run a repository's
  `.agents/setup` once and `.agents/resume` on every boot and wake, on servers
  that cannot run Docker. The scripts follow the pattern of an existing
  Firebrik environment, adapted to a Rust workspace: no marker file and no
  Makefile change, because every `make` target already runs natively.
