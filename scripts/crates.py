#!/usr/bin/env python3
"""Version and release Arc's crates one by one. See docs/publishing-crates.md.

  crates.py status                    source, published and changed state of every crate
  crates.py bump CRATE=LEVEL...       LEVEL is patch, minor, major, an exact version,
                                      or keep: only refresh what a pending crate requires
  crates.py check                     offline consistency check (CI)
  crates.py sync-docs                 rewrite the crate versions in the docs
  crates.py order [CRATE...]          crates in publish order
  crates.py version CRATE             a crate's source version
  crates.py requirement CRATE DEP     the version of DEP that CRATE requires
  crates.py publish CRATE...|--pending [--execute]
                                      verify the crates; upload them only with --execute
"""
import argparse
import json
import re
import subprocess
import sys
import tomllib
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CLI = "arc-web-cli"
# Outside the workspace: it has its own lockfile and toolchain.
STANDALONE = "arc-laravel"
# The Arc versions the CLI writes into the projects it generates.
CLI_VERSIONS = "crates/arc-cli/arc-versions.toml"
PACKAGES_DOC = "docs/packages.md"
EXAMPLE_DOCS = (PACKAGES_DOC, "docs/auth-plugins.md", "docs/laravel.md", "docs/android.md", "docs/ffi.md")
# The reference application is not published; it reports the CLI release it shipped with.
APP_MANIFEST = "crates/arc-app/Cargo.toml"
RELEASE_BRANCH = "origin/master"
# Package fields that do not change what the crate does.
DESCRIPTIVE = {
    "version", "authors", "description", "readme", "keywords", "categories", "repository", "homepage", "documentation",
}
LOCKED_PROJECTS = (
    ".",
    "crates/arc-laravel",
    "crates/arc-laravel/tests/e2e-app",
    "crates/arc-ffi/tests/fixtures/native-app",
)
# Up to this version every crate was released together under one `vX.Y.Z` tag.
LAST_LOCKSTEP = (0, 13, 1)
# The crates of those joint releases. Do not add newer crates: they never had such a tag.
JOINT = frozenset(
    "arc-core arc-auth-core arc-es-nats arc-es-postgres arc-es-sqlite arc-stack arc-web arc-auth-session "
    "arc-auth-admin arc-auth-db arc-auth-jwt arc-auth-rbac arc-ffi arc-laravel arc-web-cli".split()
)
# Paths in a crate that never reach its users. Anchored: the CLI embeds templates with such names.
UNSHIPPED = re.compile(r"(tests|benches|examples)/|[^/]+\.md$|(LICENSE-\w+|Cargo\.lock|Cargo\.toml)$")
REQUIREMENT = re.compile(r'(?m)^(arc-[a-z-]+)( = \{.*?\bversion = ")[^"]*"')


class ReleaseError(Exception):
    pass


def parse(version):
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)", version)
    if not match:
        raise ReleaseError(f"`{version}` is not an X.Y.Z version")
    return tuple(map(int, match.groups()))


def line_of(version):
    """What must stay equal for a release to be compatible: X, or 0.Y before 1.0."""
    major, minor, patch = parse(version)
    if major:
        return (major,)
    return (0, minor) if minor else (0, 0, patch)


def compatible(old, new):
    return line_of(old) == line_of(new) and parse(new) >= parse(old)


def raised(version, level):
    major, minor, patch = parse(version)
    if level == "patch":
        return f"{major}.{minor}.{patch + 1}"
    if level == "minor":
        return f"{major}.{minor + 1}.0"
    if level == "major":
        return f"{major + 1}.0.0"
    if level == "keep":
        return version
    if not re.fullmatch(r"\d+\.\d+\.\d+", level):
        raise ReleaseError(f"`{level}` is not a level; use patch, minor, major, keep or a version such as 0.14.0")
    if parse(level) <= parse(version):
        raise ReleaseError(f"{level} is not newer than {version}")
    return level


def joint_tag(name, version):
    """The shared tag of a joint release, or None."""
    return f"v{version}" if name in JOINT and parse(version) <= LAST_LOCKSTEP else None


def breaking(version):
    return raised(version, "major" if parse(version)[0] else "minor")


class Crate:
    def __init__(self, directory, manifest):
        self.directory = directory
        self.manifest = manifest
        package = manifest["package"]
        self.name = package["name"]
        self.version = package.get("version")
        # name -> requirement; dev-dependencies without a version are not published.
        self.requires = {}
        self.dev_requires = {}
        for section, target in (
            ("dependencies", self.requires),
            ("build-dependencies", self.requires),
            ("dev-dependencies", self.dev_requires),
        ):
            for name, spec in manifest.get(section, {}).items():
                if isinstance(spec, dict) and "path" in spec and "version" in spec:
                    target[name] = spec["version"]

    def all_requires(self):
        return [*self.requires.items(), *self.dev_requires.items()]


class Repo:
    def __init__(self, root=ROOT):
        self.root = Path(root)
        self.crates = {}
        for path in sorted(self.root.glob("crates/*/Cargo.toml")):
            manifest = tomllib.loads(path.read_text())
            if manifest["package"].get("publish") is False:
                continue
            crate = Crate(path.parent.relative_to(self.root).as_posix(), manifest)
            self.crates[crate.name] = crate
        self.cli_versions = tomllib.loads((self.root / CLI_VERSIONS).read_text())

    def crate(self, name):
        if name not in self.crates:
            raise ReleaseError(f"unknown crate `{name}`; one of: {', '.join(self.crates)}")
        return self.crates[name]

    def undeclared(self, crate):
        """Siblings whose requirement the tool could not follow: they would break unnoticed."""
        lines = {match[1] for match in REQUIREMENT.finditer(self.manifest_text(crate))}
        known = dict(crate.all_requires())
        for section in ("dependencies", "build-dependencies", "dev-dependencies"):
            for dep, spec in crate.manifest.get(section, {}).items():
                # A dev-dependency by path alone is allowed: Cargo leaves it out of the package.
                local = section == "dev-dependencies" and isinstance(spec, dict) and "path" in spec
                if dep in self.crates and (dep not in known and not local or dep in known and dep not in lines):
                    yield dep
        for tables in crate.manifest.get("target", {}).values():
            yield from (dep for table in tables.values() for dep in table if dep in self.crates)

    def stale_locks(self):
        for project in LOCKED_PROJECTS:
            path = self.root / project / "Cargo.lock"
            for package in tomllib.loads(path.read_text())["package"] if path.exists() else []:
                crate = self.crates.get(package["name"])
                if crate and "source" not in package and package["version"] != crate.version:
                    yield path.relative_to(self.root).as_posix()
                    break

    def indirect(self, names):
        """Every crate that `names` need, directly or through another crate."""
        found, waiting = set(), list(names)
        while waiting:
            for dep in self.crate(waiting.pop()).requires:
                if dep not in found:
                    found.add(dep)
                    waiting.append(dep)
        return found

    def manifest_text(self, crate):
        return (self.root / crate.directory / "Cargo.toml").read_text()

    def order(self, names=None):
        """Dependencies first. The CLI comes after every crate it writes into projects."""
        ordered, visiting = [], []

        def visit(name):
            if name in ordered:
                return
            if name in visiting:
                raise ReleaseError(f"dependency cycle: {' -> '.join([*visiting, name])}")
            visiting.append(name)
            needed = [dep for dep, _ in self.crate(name).all_requires()]
            if name == CLI:
                needed += self.cli_versions
            for dep in sorted(needed):
                visit(dep)
            visiting.pop()
            ordered.append(name)

        for name in self.crates:
            visit(name)
        for name in names or []:
            self.crate(name)
        return [name for name in ordered if names is None or name in names]

    # check -------------------------------------------------------------

    def problems(self):
        found = []
        for name, crate in self.crates.items():
            if not isinstance(crate.version, str):
                found.append(f"{crate.directory}/Cargo.toml: {name} must set its own `version`")
        if found:
            return found
        app = tomllib.loads((self.root / APP_MANIFEST).read_text())["package"].get("version")
        if app != self.crate(CLI).version:
            found.append(f"{APP_MANIFEST}: version {app} must match {CLI} {self.crate(CLI).version}")
        members = tomllib.loads((self.root / "Cargo.toml").read_text())["workspace"].get("members", [])
        for name, crate in self.crates.items():
            if name != STANDALONE and crate.directory not in members:
                found.append(f"{name}: add {crate.directory} to the workspace `members` in Cargo.toml")
            for dep in sorted(set(self.undeclared(crate))):
                found.append(
                    f"{name}: declare {dep} on one line in its own dependencies, "
                    f"`{dep} = {{ path = ..., version = ... }}`"
                )
            for dep, requirement in crate.all_requires():
                current = self.crate(dep).version
                if not compatible(requirement, current):
                    found.append(
                        f"{name} requires {dep} {requirement}, but its source is {current}; "
                        "change versions with `scripts/crates.py bump`, not by hand"
                    )
        for dep, requirement in self.cli_versions.items():
            current = self.crate(dep).version
            if not compatible(requirement, current):
                found.append(f"{CLI_VERSIONS}: {dep} {requirement} does not match its source {current}")
        try:
            self.order()
        except ReleaseError as error:
            found.append(str(error))
        for path in EXAMPLE_DOCS:
            text = (self.root / path).read_text()
            if self.updated_doc(text) != text:
                found.append(f"{path}: outdated Arc versions; run `scripts/crates.py sync-docs`")
        listed = re.findall(r"^\| `(arc-[a-z-]+)` \| \d", (self.root / PACKAGES_DOC).read_text(), re.M)
        if sorted(listed) != sorted(self.crates):
            wrong = sorted(name for name in {*listed, *self.crates} if listed.count(name) != 1 or name not in self.crates)
            found.append(f"{PACKAGES_DOC}: the version table must list each crate once; check {', '.join(wrong)}")
        for path in self.stale_locks():
            found.append(f"{path}: outdated crate versions; run `cargo update --workspace` in its directory")
        return list(dict.fromkeys(found))

    # bump --------------------------------------------------------------

    def plan_bump(self, requested, published):
        """The new version of every crate that must move, including dependents of a break."""
        plan = {}
        for name, level in requested.items():
            version = self.crate(name).version
            if level == "keep" and version in published[name]:
                raise ReleaseError(f"{name} {version} is already released; `keep` is only for a pending crate")
            plan[name] = raised(version, level)
        for name in self.order():
            crate = self.crates[name]
            pending = crate.version not in published[name]
            latest = newest(published[name])
            # A number that waits to be published as a breaking release covers this break too.
            breaks_already = pending and (latest == "-" or not compatible(latest, crate.version))

            def broken(requires):
                return [d for d in requires if d in plan and not compatible(self.crates[d].version, plan[d])]

            exposed = broken([*crate.requires, *(self.cli_versions if name == CLI else [])])
            if exposed:
                if requested.get(name, "keep") == "keep":
                    plan[name] = crate.version if breaks_already else breaking(crate.version)
                elif compatible(crate.version, plan[name]) and not breaks_already:
                    raise ReleaseError(
                        f"{name} {plan[name]} must be a breaking release, because {', '.join(exposed)} breaks"
                    )
            elif broken(crate.dev_requires) and name not in plan:
                plan[name] = crate.version if pending else raised(crate.version, "patch")
        return plan

    def apply_bump(self, plan):
        versions = {name: plan.get(name, crate.version) for name, crate in self.crates.items()}
        for name in plan:
            path = self.root / self.crates[name].directory / "Cargo.toml"
            text = re.sub(r'(?m)^version = "[^"]*"', f'version = "{plan[name]}"', path.read_text(), count=1)
            # A released crate requires the sibling versions it was built and tested with.
            text = REQUIREMENT.sub(
                lambda m: f'{m[1]}{m[2]}{versions[m[1]]}"' if m[1] in versions else m[0], text
            )
            path.write_text(text)
        if CLI in plan:
            path = self.root / APP_MANIFEST
            path.write_text(
                re.sub(r'(?m)^version = "[^"]*"', f'version = "{plan[CLI]}"', path.read_text(), count=1)
            )
            path = self.root / CLI_VERSIONS
            path.write_text(
                re.sub(
                    r'(?m)^(arc-[a-z-]+) = "[^"]*"',
                    lambda m: f'{m[1]} = "{versions[m[1]]}"',
                    path.read_text(),
                )
            )
        self.__init__(self.root)
        self.sync_docs()

    def updated_doc(self, text):
        def row(match):
            crate = self.crates.get(match[2])
            return f"{match[1]}{crate.version}{match[3]}" if crate else match[0]

        def example(match):
            crate = self.crates.get(match[2])
            if not crate:
                return match[0]
            written = match[3].split(".")
            full = ".".join([*written, "0", "0"][:3])
            if compatible(full, crate.version):
                return match[0]
            return match[1] + ".".join(crate.version.split(".")[: len(written)])

        text = re.sub(r"(?m)^(\| `(arc-[a-z-]+)` \| )\d+\.\d+\.\d+( \|)", row, text)
        return re.sub(r'(?m)^((arc-[a-z-]+) = (?:\{ version = )?"=?)(\d+(?:\.\d+){1,2})(?=")', example, text)

    def sync_docs(self):
        for name in EXAMPLE_DOCS:
            path = self.root / name
            path.write_text(self.updated_doc(path.read_text()))

    # release state -----------------------------------------------------

    def tag(self, name, version=None):
        version = version or self.crate(name).version
        # `vX.Y.Z` builds the CLI binaries and the GitHub release.
        return f"v{version}" if name == CLI else f"{name}-v{version}"

    def git(self, *args):
        return subprocess.run(["git", *args], cwd=self.root, capture_output=True, text=True)

    def release_tag(self, name, version):
        for tag in filter(None, (self.tag(name, version), joint_tag(name, version))):
            if self.git("rev-parse", "--verify", "--quiet", f"refs/tags/{tag}").returncode == 0:
                return tag
        return None

    def released_requires(self, name, tag):
        """The sibling versions a release required; for the CLI, the ones it wrote into projects."""
        manifest = self.git("show", f"{tag}:{self.crates[name].directory}/Cargo.toml")
        requires = {} if manifest.returncode else Crate("", tomllib.loads(manifest.stdout)).requires
        if name == CLI:
            table = self.git("show", f"{tag}:{CLI_VERSIONS}")
            # Joint releases had no table: the CLI wrote its own version everywhere.
            written = dict.fromkeys(JOINT & self.cli_versions.keys(), tag.removeprefix("v"))
            requires = {**requires, **(written if table.returncode else tomllib.loads(table.stdout))}
        return requires

    def shipped_manifest(self, manifest, workspace, siblings):
        """What a manifest means to the crate's users, with workspace inheritance resolved."""
        inherited, dependencies = workspace.get("package", {}), workspace.get("dependencies", {})

        def resolved(specs):
            result = {}
            for name, spec in specs.items():
                spec = dict(spec) if isinstance(spec, dict) else {"version": spec}
                if spec.pop("workspace", False):
                    base = dependencies.get(name, {})
                    base = dict(base) if isinstance(base, dict) else {"version": base}
                    features = [*base.get("features", []), *spec.get("features", [])]
                    spec = {**base, **spec, **({"features": sorted(features)} if features else {})}
                if name in self.crates and not siblings:
                    spec.pop("version", None)
                result[name] = spec
            return result

        shipped = {key: value for key, value in manifest.items() if key not in ("dev-dependencies", "workspace", "lints")}
        shipped["package"] = {
            key: inherited.get(key) if isinstance(value, dict) and value.get("workspace") else value
            for key, value in manifest["package"].items()
            if key not in DESCRIPTIVE
        }
        for section in ("dependencies", "build-dependencies"):
            shipped[section] = resolved(manifest.get(section, {}))
        shipped["target"] = {
            target: {section: resolved(specs) for section, specs in tables.items() if section != "dev-dependencies"}
            for target, tables in manifest.get("target", {}).items()
        }
        return shipped

    def changed_since(self, name, tag, siblings=True):
        """Whether shipped code differs from a tag; `siblings=False` ignores raised arc-* requirements."""
        directory = self.crates[name].directory
        files = self.git("diff", "--name-only", tag, "--", directory).stdout.splitlines()
        if any(not UNSHIPPED.match(file.removeprefix(f"{directory}/")) for file in files):
            return True
        old = self.git("show", f"{tag}:{directory}/Cargo.toml")
        old_root = self.git("show", f"{tag}:Cargo.toml")
        if old.returncode or old_root.returncode:
            return True
        now_root = tomllib.loads((self.root / "Cargo.toml").read_text())
        return self.shipped_manifest(
            tomllib.loads(old.stdout), tomllib.loads(old_root.stdout)["workspace"], siblings
        ) != self.shipped_manifest(self.crates[name].manifest, now_root["workspace"], siblings)

    def state(self, name, published):
        version = self.crates[name].version
        if version not in published:
            return "pending"
        tag = self.release_tag(name, version)
        if tag is None:
            return "untagged"
        return "changed" if self.changed_since(name, tag) else "released"


def published_versions(name):
    """Every version on crates.io, and whether it is yanked: its number stays taken either way."""
    url = f"https://index.crates.io/{name[:2]}/{name[2:4]}/{name}"
    request = urllib.request.Request(url, headers={"User-Agent": "cargo-index-reader"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            entries = [json.loads(line) for line in response.read().splitlines() if line]
        return {entry["vers"]: entry["yanked"] for entry in entries}
    except urllib.error.HTTPError as error:
        if error.code in (404, 410):
            return {}
        raise ReleaseError(f"crates.io index: {name}: {error}") from error
    except urllib.error.URLError as error:
        raise ReleaseError(f"crates.io index: {error.reason}") from error


def available(versions):
    return [v for v, yanked in versions.items() if not yanked and re.fullmatch(r"\d+\.\d+\.\d+", v)]


def newest(versions):
    return max(available(versions), key=parse, default="-")


def publish_plan(repo, names, published):
    """(order, errors, warnings) for releasing `names` and nothing else."""
    order, errors, warnings = repo.order(names), [], []
    states = {name: repo.state(name, published[name]) for name in repo.crates}
    # One `bump` that settles every version problem: separate ones would outdate each other.
    levels, unreleased, missing = {}, [], {}

    def last_tag(name):
        """The tag of a crate's last release, which tells what changed since."""
        version = repo.crates[name].version
        version = version if version in published[name] else newest(published[name])
        if version == "-":
            return None
        tag = repo.release_tag(name, version)
        if tag is None:
            expected = joint_tag(name, version) or repo.tag(name, version)
            missing.setdefault(expected, []).append(f"{name} {version}")
        return tag

    for name in order:
        crate, cli = repo.crates[name], name == CLI
        latest, since = newest(published[name]), last_tag(name)
        requires = crate.all_requires() + (list(repo.cli_versions.items()) if cli else [])
        if crate.version in published[name]:
            if states[name] != "changed":
                errors.append(f"{name} {crate.version} is already on crates.io; leave it out, or use --pending")
                continue
            errors.append(f"{name} {crate.version} is already on crates.io, and has changed since")
            levels[name] = "LEVEL"
        elif since and compatible(latest, crate.version):
            # `bump` saw to this, but a dependent can be published before the break is merged.
            required = dict(requires)
            for dep, old in repo.released_requires(name, since).items():
                if dep in required and line_of(old) != line_of(required[dep]):
                    errors.append(
                        f"{name} {crate.version} must be a breaking release: "
                        f"it moves from {dep} {old} to {required[dep]}"
                    )
                    levels[name] = breaking(latest)
        for dep, requirement in requires:
            source, usable = repo.crates[dep].version, available(published[dep])
            last_tag(dep)
            # What a crate requires must be what it was tested with, or applications that hold an
            # older sibling get code that does not compile. No build catches that: Cargo picks the
            # newest sibling here. Nothing at all compiles the CLI's templates against its table.
            if requirement != source and (dep in names or cli or source in usable):
                errors.append(f"{name} requires {dep} {requirement}, but was tested with {source}")
                levels.setdefault(name, "keep")
            elif dep in names:
                continue
            elif not (requirement in usable if cli else any(compatible(requirement, v) for v in usable)):
                errors.append(f"{name} needs {dep} {requirement}, which is not on crates.io; publish {dep} too")
            elif states[dep] == "changed" and cli:
                errors.append(f"{dep} has unreleased changes that new projects may need")
                unreleased.append(dep)
                levels[dep] = "LEVEL"
                levels.setdefault(name, "keep")
            elif states[dep] in ("changed", "pending"):
                warnings.append(f"{dep} has unreleased changes; {name} will run on the published {dep}")
        if cli:
            for dep in sorted(repo.indirect(repo.cli_versions) - {*names, *repo.cli_versions}):
                last_tag(dep)
                if states[dep] in ("changed", "pending"):
                    warnings.append(f"{dep} has unreleased changes; new projects get the published {dep}")
        left_out = {
            other: last_tag(other)
            for other, sibling in repo.crates.items()
            if other not in names and (name in sibling.requires or other == CLI and name in repo.cli_versions)
        }
        if latest == "-":
            continue
        if not compatible(latest, crate.version):
            waiting = [other for other in left_out if states[other] in ("changed", "pending")]
            if waiting:
                warnings.append(f"{name} {crate.version} breaks; also publish {', '.join(waiting)}")
            continue
        for other, tag in left_out.items():
            if other != CLI and tag and repo.changed_since(other, tag, siblings=False):
                warnings.append(
                    f"{other} has changed since its release. See `git diff {tag} -- {repo.crates[other].directory}`: "
                    f"if it had to follow {name}, make {name} a breaking release, or it breaks the published {other}"
                )
    for tag, crates in missing.items():
        errors.append(
            f"tag {tag} is not here ({', '.join(dict.fromkeys(crates))}), so unreleased changes would go unnoticed: "
            "run `git fetch --tags`, or tag the released commit"
        )
    for name in order:
        needed = [*repo.crates[name].requires, *repo.crates[name].dev_requires, *(repo.cli_versions if name == CLI else [])]
        if states[name] == "pending" and any(levels.get(dep, "keep") != "keep" for dep in needed):
            levels.setdefault(name, "keep")
    if levels:
        command = " ".join(f"{name}={levels[name]}" for name in repo.order(levels))
        also = f", with {', '.join(dict.fromkeys(unreleased))}" if unreleased else ""
        errors.append(f"run `scripts/crates.py bump {command}`, commit, then publish again{also}")
    return order, list(dict.fromkeys(errors)), list(dict.fromkeys(warnings))


def tag_problems(repo, names):
    """Tags already on another commit: a leftover of a failed upload, or a wrong version."""
    head = repo.git("rev-parse", "HEAD").stdout
    found = []
    for name in names:
        version = repo.crates[name].version
        joint = joint_tag(name, version)
        for tag in dict.fromkeys(filter(None, (joint, repo.tag(name)))):
            commit = repo.git("rev-parse", "--verify", "--quiet", f"refs/tags/{tag}^{{commit}}")
            if commit.returncode == 0 and commit.stdout != head:
                upload = f"cargo publish --locked` in crates/{name}" if name == STANDALONE else f"cargo publish --locked -p {name}`"
                found.append(
                    f"{name} {version} belongs to the joint release {tag}, which predates this script: "
                    f"run `git checkout {tag}`, then `{upload}"
                    if tag == joint
                    else f"tag {tag} is on another commit; its version is not published, so: git tag -d {tag}"
                )
    return found


def run(*command, cwd):
    print("+", *command, flush=True)
    if subprocess.run(command, cwd=cwd).returncode:
        raise ReleaseError(f"`{' '.join(command)}` failed")


def command_status(repo, _):
    print(f"{'crate':<18}{'source':<10}{'crates.io':<11}state")
    for name in repo.order():
        published = published_versions(name)
        print(f"{name:<18}{repo.crates[name].version:<10}{newest(published):<11}{repo.state(name, published)}")
    print(
        "\npending: bumped, not published. changed: shipped code differs from the published version."
        "\nuntagged: published, but its tag is not here: run `git fetch --tags`, or tag the released commit."
    )


def command_bump(repo, args):
    requested = {}
    for item in args.crates:
        name, separator, level = item.partition("=")
        if not separator:
            raise ReleaseError(f"`{item}` must be CRATE=LEVEL, for example arc-web=patch")
        requested[name] = level
    published = {name: published_versions(name) for name in repo.crates}
    plan = repo.plan_bump(requested, published)
    before = {name: repo.crates[name].version for name in plan}
    repo.apply_bump(plan)
    for name in repo.order(plan):
        if plan[name] == before[name]:
            print(f"{name}: stays at {plan[name]}, requirements refreshed")
        else:
            asked = requested.get(name, "keep") != "keep"
            print(f"{name}: {before[name]} -> {plan[name]}{'' if asked else '  (a dependency breaks)'}")
    try:
        for project in LOCKED_PROJECTS:
            # Rewrites the local crates' versions in each lockfile and nothing else.
            run("cargo", "update", "--workspace", "--quiet", cwd=repo.root / project)
    except ReleaseError as error:
        again = " ".join(f"{name}=keep" for name in repo.order(plan))
        raise ReleaseError(f"{error}. The versions are written; finish with: scripts/crates.py bump {again}") from error
    command_check(repo, args)


def command_requirement(repo, args):
    if args.dependency not in repo.crate(args.crate).requires:
        raise ReleaseError(f"{args.crate} does not depend on {args.dependency}")
    print(repo.crate(args.crate).requires[args.dependency])


def command_check(repo, _):
    problems = repo.problems()
    if problems:
        raise ReleaseError("\n".join(problems))
    print(f"crates: OK: {len(repo.crates)} independently versioned crates are consistent.")


def command_publish(repo, args):
    if bool(args.crates) == args.pending:
        raise ReleaseError("name the crates to publish, or use --pending")
    command_check(repo, args)
    published = {name: published_versions(name) for name in repo.crates}
    names = args.crates or [n for n, c in repo.crates.items() if c.version not in published[n]]
    if not names:
        print("Nothing is pending.")
        return
    order, errors, warnings = publish_plan(repo, names, published)
    for warning in warnings:
        print(f"warning: {warning}", file=sys.stderr)
    if errors:
        raise ReleaseError("\n".join(errors))
    if args.execute:
        if repo.git("status", "--porcelain").stdout:
            raise ReleaseError("commit the release first: the working tree has changes")
        if repo.git("merge-base", "--is-ancestor", "HEAD", RELEASE_BRANCH).returncode:
            raise ReleaseError(f"HEAD is not in {RELEASE_BRANCH}: merge the release, then `git fetch`")
        if problems := tag_problems(repo, order):
            raise ReleaseError("\n".join(problems))
    print("Publish order:", ", ".join(f"{n} {repo.crates[n].version}" for n in order))

    workspace = [name for name in order if name != STANDALONE]
    if workspace:
        run("bash", "scripts/check-publish-packages.sh", *workspace, cwd=repo.root)
    if STANDALONE in order and not args.execute:
        waiting = [d for d, _ in repo.crates[STANDALONE].all_requires() if d in names]
        if waiting:
            print(f"{STANDALONE}: can only be verified once {', '.join(sorted(set(waiting)))} is on crates.io.")
        else:
            run("cargo", "publish", "--dry-run", "--locked", "--allow-dirty", cwd=repo.root / "crates" / STANDALONE)
    if not args.execute:
        print("Verified. Nothing was uploaded; add --execute to publish.")
        return
    for name in order:
        # Tag first: an interrupted run then never leaves a published crate without its tag.
        tag = repo.tag(name)
        if repo.git("rev-parse", "--verify", "--quiet", f"refs/tags/{tag}").returncode:
            run("git", "tag", tag, cwd=repo.root)
        if name == STANDALONE:
            run("cargo", "publish", "--locked", cwd=repo.root / "crates" / STANDALONE)
        else:
            run("cargo", "publish", "--locked", "-p", name, cwd=repo.root)
        print(f"Published {name} {repo.crates[name].version}. Push its tag: git push origin {tag}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status").set_defaults(run=command_status)
    commands.add_parser("check").set_defaults(run=command_check)
    commands.add_parser("sync-docs").set_defaults(run=lambda repo, _: repo.sync_docs())
    order = commands.add_parser("order")
    order.add_argument("crates", nargs="*")
    order.set_defaults(run=lambda repo, args: print(*repo.order(args.crates or None), sep="\n"))
    version = commands.add_parser("version")
    version.add_argument("crate")
    version.set_defaults(run=lambda repo, args: print(repo.crate(args.crate).version))
    requirement = commands.add_parser("requirement")
    requirement.add_argument("crate")
    requirement.add_argument("dependency")
    requirement.set_defaults(run=command_requirement)
    bump = commands.add_parser("bump")
    bump.add_argument(
        "crates",
        nargs="+",
        metavar="CRATE=LEVEL",
        help="LEVEL: patch, minor, major, an exact version, or keep (only refresh what a pending crate requires)",
    )
    bump.set_defaults(run=command_bump)
    publish = commands.add_parser("publish")
    publish.add_argument("crates", nargs="*", help="verified only, unless --execute is given")
    publish.add_argument("--pending", action="store_true", help="every crate whose version is not on crates.io")
    publish.add_argument("--execute", action="store_true", help="upload to crates.io and tag locally")
    publish.set_defaults(run=command_publish)
    args = parser.parse_args()
    try:
        args.run(Repo(), args)
    except ReleaseError as error:
        print(f"crates: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
