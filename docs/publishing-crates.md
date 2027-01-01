# Publishing Arc Crates

Every Arc crate has its own version and is published on its own. `scripts/crates.py` edits the
versions, keeps dependents consistent, verifies a release and uploads it.

## Release one crate

```bash
python3 scripts/crates.py status                    # what is released, changed or pending
python3 scripts/crates.py bump arc-es-sqlite=patch  # patch, minor, major, exact or keep
```

Bump when you are ready to release, not with each change: naming a crate again before it is published
skips a version number.

Describe the release in `CHANGELOG.md` under a heading that names the crate, for example
`## arc-es-sqlite 0.13.2 - 2027-01-15`, and merge it. Then, on the
merged commit (run `cargo login` once on your machine):

```bash
python3 scripts/crates.py publish arc-es-sqlite            # verifies, uploads nothing
python3 scripts/crates.py publish arc-es-sqlite --execute  # uploads and tags the commit locally
git push origin arc-es-sqlite-v0.13.2
```

Name several crates to release them together, or pass `--pending` for every crate whose version is
not on crates.io yet. They are published in dependency order. Uploading needs a clean tree
and a commit that is in `origin/master`. Each crate is tagged locally just before its upload, so if
an upload fails partway, run `publish --pending --execute` again: it continues with the crates that
are still missing. If you had to commit a fix first, merge it; `publish` then names the leftover tag to
delete.

`--execute` repeats the verification, so expect it to compile everything again. Push at most three
tags per `git push`, and push `vX.Y.Z` by itself: GitHub starts no workflow when more than three tags
arrive in one push.

`make crates-status` and `make crates-check` run the status and the consistency check.

## What a bump changes

- **A compatible release** (`patch`; from 1.0 also `minor`) moves only the crates you name. Other crates and
  existing applications accept it as it is, through `cargo update`.
- **A breaking release** (`minor` before 1.0) also moves every crate that depends on it, because
  their public types include its types. The command bumps them and lists them. A crate that needs
  it only for tests gets a patch release. A crate already waiting as a breaking release keeps its
  number and only gets the new requirements. In practice `arc-core` moves every crate.
- **A bumped crate requires its siblings' current versions**, the ones it is tested with. If one of
  those is not on crates.io, `publish` stops and names it. If a sibling is bumped again before the
  crate is published, `bump <crate>=keep` refreshes the requirements without a new version.
- **The CLI** writes the versions in `crates/arc-cli/arc-versions.toml` into generated projects.
  Bumping `arc-web-cli` refreshes that file. A breaking release of a crate in it bumps the CLI too.
  After a compatible release the CLI can stay as it is: new web and Laravel projects pick up the
  newest compatible crates. Generated Android projects pin exact versions, so they need a CLI
  release to move.
- The reference application (`crates/arc-app`, not published) has the CLI's version.
- The lockfiles and the version table and examples in the docs follow.

`publish` warns when:

- you publish a breaking crate without its pending dependents;
- a crate yours depends on has unreleased code. The verification compiles your crate against the
  published version, so it fails if your crate needs the new code;
- a crate that depends on yours has changed since its release. The warning shows how to see the
  changes. If one was needed to follow yours, make yours a breaking release: applications may still
  have the published dependent. No build checks this.

For `arc-web-cli`, unreleased code in a crate it writes into projects is an error: nothing compiles
its templates against the published crates, so release those crates first or together. This also
holds for an urgent CLI fix: do not merge framework work you cannot release.

`publish` compares crates with their release tags, and stops if one it needs is missing. Push every
tag, and run `git fetch --tags` before a release.

## Tags

| Tag | Meaning |
|---|---|
| `<crate>-vX.Y.Z` | That crate's release on crates.io. `status` compares against it. |
| `vX.Y.Z` | A release of `arc-web-cli`. Pushing it builds the CLI binaries, the GitHub release and the documentation site, which therefore shows library releases only from the next CLI release on. |

Up to `v0.13.1`, a `vX.Y.Z` tag covers all crates.

## Verification

`publish` runs the package isolation gate, which you can also run alone:

```bash
make publish-check PUBLISH_CRATES="arc-es-sqlite"   # without PUBLISH_CRATES: every workspace crate
```

It packages the selected crates, compiles each packaged crate's tests, and compiles `arc-stack`,
`arc-web`, and the `arc-ffi` concrete native fixture from temporary consumers outside the
workspace when they are selected. Crates you did not select come from crates.io. This gate is
required because `cargo publish --dry-run` can accidentally see workspace-root files that will not
exist when a downstream project downloads the crate.

`arc-laravel` is outside the workspace, with its own lockfile and Rust 1.99. `publish` handles it
with `cargo publish` in `crates/arc-laravel`. When it is released together with a crate it needs,
it can be verified only after that crate is on crates.io.

## Adding a crate

1. Add it to `members` in the root `Cargo.toml`. (Only `arc-laravel` can be published from outside the
   workspace.)
2. Give it its own `version`, a `description` and the license files described below.
3. Declare sibling dependencies on one line with both `path` and `version`.
4. Add it to both tables in [Published Packages](packages.md).
5. If the CLI writes it into projects, add it to `crates/arc-cli/arc-versions.toml` and to the test
   table in `crates/arc-cli/src/versions.rs`.

`make crates-check` checks steps 1 and 3, the version and the version table. The first release needs
no `bump`: run `publish <crate>`.

The gate also compiles the tests, so a test must not include a file outside its crate, such as a guide or
a template of another crate: add a symlink to the file inside the crate's `tests/` and include that
(Cargo packages the content). A test that needs a crate published later is listed under `exclude` in
the `Cargo.toml`, as in `arc-auth-db`.

Arc is dual licensed under MIT or Apache-2.0, set once in the workspace
`license` field. Cargo packages only files inside a crate's directory, so each
published crate carries `LICENSE-MIT` and `LICENSE-APACHE` symlinks to the
root files; Cargo copies their contents into the archive. Give a new publishable
crate the same two symlinks, and confirm them with
`cargo package --list -p <crate>`.

## Public API Policy

All reusable crates are pre-1.0 and versioned independently
([ADR 0002](architecture-decisions/0002-framework-upgrade-contract.md)). Within a compatible minor
release line:

- Keep `arc-core` traits source-compatible unless there is a documented migration.
- Treat the event envelope, `EventStore`, `ReadModelStore`, `EventBus`, `Aggregate`, and projection
  traits as public API.
- Treat handler manifest semantics and Benthos envelope fields as integration API.
- Prefer additive changes for read-model, event, audit, session, and integrity structs.
- Document breaking changes in release notes and bump the minor version before `1.0`.

Do not publish adapter crates with direct database-writing Benthos behavior. Benthos remains the
routing/delivery layer; Arc-owned code owns projection writes.

The native adapter requires exact UniFFI 0.32.2; host binding generation is separate
from its shipped dependencies. See [Native Adapters](ffi.md) for runtime, registry,
feature isolation and the external Kotlin/Swift component smoke.
