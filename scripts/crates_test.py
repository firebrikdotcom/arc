#!/usr/bin/env python3
"""Tests of scripts/crates.py on a small repository. Run: python3 scripts/crates_test.py"""
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest import mock

sys.dont_write_bytecode = True
import crates  # noqa: E402
from crates import CLI, Repo, ReleaseError, command_bump, command_publish, compatible, publish_plan, tag_problems

# directory, name, version, dependencies, dev-dependencies
CRATES = [
    ("arc-core", "arc-core", "0.13.1", [], []),
    ("arc-stack", "arc-stack", "0.13.1", ["arc-core"], []),
    ("arc-web", "arc-web", "0.13.1", ["arc-core", "arc-stack"], []),
    ("arc-es-nats", "arc-es-nats", "0.13.1", ["arc-core"], []),
    ("arc-auth-rbac", "arc-auth-rbac", "0.13.1", ["arc-core"], ["arc-es-nats"]),
    ("arc-laravel", "arc-laravel", "0.13.1", ["arc-es-nats"], []),
    ("arc-cli", CLI, "0.13.1", [], []),
]


class CratesTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        members = ", ".join(f'"crates/{directory}"' for directory, *_ in CRATES if directory != "arc-laravel")
        self.write("Cargo.toml", f'[workspace]\nmembers = [{members}]\n[workspace.package]\nedition = "2021"\n[workspace.dependencies]\nserde = "1"\n')
        for directory, name, version, deps, dev in CRATES:
            manifest = f'[package]\nname = "{name}"\nversion = "{version}"\nedition.workspace = true\n\n[dependencies]\n'
            manifest += "serde.workspace = true\n" + "".join(self.dependency(dep) for dep in deps)
            manifest += "\n[dev-dependencies]\n" + "".join(self.dependency(dep) for dep in dev)
            self.write(f"crates/{directory}/Cargo.toml", manifest)
            self.write(f"crates/{directory}/src/lib.rs", "")
        self.write("crates/arc-app/Cargo.toml", '[package]\nname = "arc"\nversion = "0.13.1"\npublish = false\n')
        self.write(crates.CLI_VERSIONS, 'arc-core = "0.13.1"\narc-web = "0.13.1"\n')
        table = "".join(f"| `{name}` | {version} | x |\n" for _, name, version, *_ in CRATES)
        self.write(crates.PACKAGES_DOC, table + 'arc-core = "0.13.1"\n')
        self.write("docs/auth-plugins.md", 'arc-web = { version = "0.13.1", features = ["postgres"] }\n')
        self.write("docs/laravel.md", 'arc-core = "0.13"\n')
        self.write("docs/android.md", 'arc-core = { version = "=0.13.1" }\n')
        self.write("docs/ffi.md", "")
        self.git("init", "-q")
        self.commit("start")
        self.git("tag", "v0.13.1")

    @staticmethod
    def dependency(name):
        return f'{name} = {{ path = "../{name}", version = "0.13.1", features = ["x"] }}\n'

    def write(self, path, text):
        path = self.root / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def read(self, path):
        return (self.root / path).read_text()

    def git(self, *args):
        identity = ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", *identity, *args], cwd=self.root, check=True, capture_output=True)

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-qm", message)

    def bump(self, published=None, **requested):
        repo = Repo(self.root)
        requested = {name.replace("_", "-"): level for name, level in requested.items()}
        plan = repo.plan_bump(requested, published or self.published())
        repo.apply_bump(plan)
        self.assertEqual(Repo(self.root).problems(), [])
        return plan

    def test_compatibility_follows_cargo(self):
        self.assertTrue(compatible("0.13.1", "0.13.4"))
        self.assertFalse(compatible("0.13.4", "0.13.1"))
        self.assertFalse(compatible("0.13.1", "0.14.0"))
        self.assertFalse(compatible("0.0.1", "0.0.2"))
        self.assertTrue(compatible("1.2.0", "1.3.0"))
        self.assertFalse(compatible("1.2.0", "2.0.0"))

    def test_order_puts_dependencies_first_and_checks_names(self):
        order = Repo(self.root).order()
        self.assertLess(order.index("arc-core"), order.index("arc-stack"))
        self.assertLess(order.index("arc-stack"), order.index("arc-web"))
        self.assertLess(order.index("arc-es-nats"), order.index("arc-auth-rbac"))
        self.assertLess(order.index("arc-web"), order.index(CLI))
        with self.assertRaises(ReleaseError):
            Repo(self.root).order(["arc-nope"])

    def test_a_patch_moves_one_crate_only(self):
        before = self.read("crates/arc-web/Cargo.toml")
        self.assertEqual(self.bump(arc_core="patch"), {"arc-core": "0.13.2"})
        self.assertEqual(self.read("crates/arc-web/Cargo.toml"), before)
        self.assertIn('arc-core = "0.13.1"', self.read(crates.CLI_VERSIONS))
        self.assertIn("| `arc-core` | 0.13.2 |", self.read(crates.PACKAGES_DOC))
        # A later release of a dependent requires the core it was tested with.
        self.assertEqual(self.bump(arc_web="patch"), {"arc-web": "0.13.2"})
        self.assertIn('arc-core = { path = "../arc-core", version = "0.13.2"', self.read("crates/arc-web/Cargo.toml"))
        self.bump(**{CLI: "patch"})
        self.assertEqual(self.read(crates.CLI_VERSIONS), 'arc-core = "0.13.2"\narc-web = "0.13.2"\n')

    def test_a_break_moves_every_dependent(self):
        plan = self.bump(arc_stack="minor")
        self.assertEqual(plan, {"arc-stack": "0.14.0", "arc-web": "0.14.0", CLI: "0.14.0"})
        self.assertIn('version = "0.14.0"', self.read("docs/auth-plugins.md"))
        self.assertIn('arc-core = "0.13"', self.read("docs/laravel.md"))

    def test_a_break_seen_only_by_tests_is_a_patch(self):
        self.assertEqual(self.bump(arc_es_nats="minor"), {"arc-es-nats": "0.14.0", "arc-laravel": "0.14.0", "arc-auth-rbac": "0.13.2"})
        self.assertEqual(self.bump(arc_es_nats="minor")["arc-auth-rbac"], "0.13.2")

    def test_a_dependent_of_a_break_cannot_be_a_patch(self):
        with self.assertRaisesRegex(ReleaseError, "arc-web 0.13.2 must be a breaking release"):
            Repo(self.root).plan_bump({"arc-stack": "minor", "arc-web": "patch"}, self.published())
        with self.assertRaisesRegex(ReleaseError, "not newer"):
            Repo(self.root).plan_bump({"arc-core": "0.13.1"}, self.published())

    def test_check_reports_drift(self):
        for path, old, new, expected in [
            ("crates/arc-core/Cargo.toml", 'version = "0.13.1"', 'version = "0.14.0"', "arc-stack requires arc-core"),
            ("crates/arc-core/Cargo.toml", 'version = "0.13.1"', "version.workspace = true", "its own `version`"),
            (crates.CLI_VERSIONS, 'web = "0.13.1"', 'web = "0.12.0"', "arc-versions.toml: arc-web 0.12.0"),
            ("crates/arc-app/Cargo.toml", "0.13.1", "0.13.0", "must match arc-web-cli 0.13.1"),
            ("crates/arc-stack/Cargo.toml", 'arc-core = { path', 'arc-core  =  { path', "declare arc-core on one line"),
            (crates.PACKAGES_DOC, "| `arc-web` | 0.13.1", "| `arc-web` | 0.13.0", "outdated Arc versions"),
            (crates.PACKAGES_DOC, "| `arc-web` | 0.13.1 | x |\n", "", "check arc-web"),
        ]:
            original = self.read(path)
            self.write(path, original.replace(old, new, 1))
            self.assertIn(expected, "\n".join(Repo(self.root).problems()))
            self.write(path, original)
        self.assertEqual(Repo(self.root).problems(), [])

    def test_state_compares_shipped_code_with_the_released_tag(self):
        published = {"0.13.1": False}
        state = lambda name: Repo(self.root).state(name, published)
        self.assertEqual(state("arc-core"), "released")
        self.write("crates/arc-core/tests/new.rs", "// test")
        self.write("crates/arc-core/README.md", "docs")
        self.commit("tests")
        self.assertEqual(state("arc-core"), "released")
        self.write("crates/arc-core/src/lib.rs", "pub fn new() {}")
        self.commit("code")
        self.assertEqual(state("arc-core"), "changed")
        self.assertEqual(state("arc-web"), "released")
        # A shared dependency requirement reaches every crate that inherits it.
        self.write("Cargo.toml", self.read("Cargo.toml").replace('serde = "1"', 'serde = "1.1"'))
        self.assertEqual(state("arc-web"), "changed")
        self.bump(arc_core="patch")
        self.assertEqual(state("arc-core"), "pending")

    def test_tags_are_per_crate_and_plain_for_the_cli(self):
        repo = Repo(self.root)
        self.assertEqual(repo.tag("arc-core", "0.13.2"), "arc-core-v0.13.2")
        self.assertEqual(repo.tag(CLI, "0.13.2"), "v0.13.2")
        # `v0.13.2` is a CLI release, so it says nothing about arc-core 0.13.2.
        self.git("tag", "v0.13.2")
        self.assertIsNone(repo.release_tag("arc-core", "0.13.2"))
        self.assertEqual(repo.release_tag("arc-core", "0.13.1"), "v0.13.1")

    def test_publish_needs_a_new_version_and_published_dependencies(self):
        published = self.published()
        _, errors, _ = publish_plan(Repo(self.root), ["arc-web"], published)
        self.assertRegex(errors[0], "arc-web 0.13.1 is already on crates.io")
        self.bump(arc_core="patch")
        self.bump(arc_web="patch")
        self.commit("release")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-web"], published)
        self.assertEqual(errors, ["arc-web needs arc-core 0.13.2, which is not on crates.io; publish arc-core too"])
        order, errors, warnings = publish_plan(Repo(self.root), ["arc-web", "arc-core"], published)
        self.assertEqual((order, errors, warnings), (["arc-core", "arc-web"], [], []))
        published["arc-core"]["0.13.2"] = True
        self.git("tag", "arc-core-v0.13.2")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-web"], published)
        self.assertRegex(errors[0], "arc-web needs arc-core 0.13.2")  # yanked

    def test_crates_released_together_require_each_other(self):
        published = self.published()
        self.bump(arc_web="patch")
        self.bump(arc_core="patch")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core", "arc-web"], published)
        self.assertRegex(errors[-1], "bump arc-web=keep`")
        self.assertEqual(self.bump(arc_web="keep"), {"arc-web": "0.13.2"})
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core", "arc-web"], published)
        self.assertEqual(errors, [])

    def test_the_cli_only_writes_versions_that_exist(self):
        published = self.published()
        self.bump(arc_core="patch")
        self.bump(**{CLI: "patch"})
        self.assertIn('version = "0.13.2"', self.read("crates/arc-app/Cargo.toml"))
        self.bump(arc_core="patch")
        published["arc-core"]["0.13.3"] = False
        self.git("tag", "arc-core-v0.13.3")
        _, errors, _ = publish_plan(Repo(self.root), [CLI], published)
        self.assertRegex(errors[0], "arc-core 0.13.2, but was tested with 0.13.3")
        self.bump(**{CLI: "keep"})
        # An Android project pins the exact version, so a compatible older one is not enough.
        older = self.published()
        older["arc-core"] |= {"0.13.2": False, "0.13.4": False}
        _, errors, _ = publish_plan(Repo(self.root), [CLI], older)
        self.assertRegex(errors[0], "needs arc-core 0.13.3, which is not on crates.io")
        self.assertEqual(publish_plan(Repo(self.root), [CLI], published)[1], [])

    def test_a_break_published_alone_warns(self):
        self.bump(arc_stack="minor")
        _, errors, warnings = publish_plan(Repo(self.root), ["arc-stack"], self.published())
        self.assertEqual((errors, warnings), ([], ["arc-stack 0.14.0 breaks; also publish arc-web"]))
        _, _, warnings = publish_plan(Repo(self.root), ["arc-stack", "arc-web"], self.published())
        self.assertEqual(warnings, ["arc-web 0.14.0 breaks; also publish arc-web-cli"])

    def test_a_tag_must_be_on_the_released_commit(self):
        self.assertEqual(tag_problems(Repo(self.root), ["arc-core", "arc-web"]), [])
        self.bump(arc_core="patch")
        self.git("tag", "arc-core-v0.13.2")
        self.assertEqual(tag_problems(Repo(self.root), ["arc-core"]), [])
        self.commit("later")
        self.assertRegex(tag_problems(Repo(self.root), ["arc-core"])[0], "git tag -d arc-core-v0.13.2")

    def test_embedded_templates_are_shipped_code(self):
        self.write("crates/arc-cli/templates/android/README.md", "x")
        self.write("crates/arc-cli/templates/android/rust/tests/empty.rs", "x")
        self.commit("templates")
        self.assertEqual(Repo(self.root).state(CLI, {"0.13.1": False}), "changed")

    def test_check_reports_what_it_cannot_follow(self):
        path, line = "crates/arc-stack/Cargo.toml", self.dependency("arc-core")
        original = self.read(path)
        for declared in ("arc-core.workspace = true\n", 'arc-core = { path = "../arc-core" }\n', 'arc-core = "0.13.1"\n'):
            self.write(path, original.replace(line, declared))
            self.assertIn("declare arc-core on one line", "\n".join(Repo(self.root).problems()))
        self.write(path, original + "[target.'cfg(unix)'.dependencies]\n" + line)
        self.assertIn("declare arc-core on one line", "\n".join(Repo(self.root).problems()))
        # A test-only sibling by path alone is not published, so it needs no version.
        self.write(path, original + 'arc-es-nats = { path = "../arc-es-nats" }\n')
        self.assertEqual(Repo(self.root).problems(), [])
        self.write("Cargo.lock", '[[package]]\nname = "arc-core"\nversion = "0.13.0"\n')
        self.assertIn("Cargo.lock: outdated", "\n".join(Repo(self.root).problems()))
        (self.root / "Cargo.lock").unlink()
        self.write("Cargo.toml", self.read("Cargo.toml").replace('"crates/arc-stack", ', ""))
        self.assertIn("add crates/arc-stack to the workspace", "\n".join(Repo(self.root).problems()))

    def test_a_second_break_before_publishing_keeps_the_pending_number(self):
        self.bump(arc_stack="minor")
        plan = self.bump(arc_core="minor")
        self.assertEqual((plan["arc-core"], plan["arc-stack"], plan["arc-web"], plan[CLI]), ("0.14.0",) * 4)
        self.assertIn('arc-core = { path = "../arc-core", version = "0.14.0"', self.read("crates/arc-web/Cargo.toml"))

    def test_a_library_changed_in_its_manifest_is_changed(self):
        path = "crates/arc-stack/Cargo.toml"
        self.write(path, self.read(path) + '\n[lib]\ncrate-type = ["cdylib"]\n')
        self.assertEqual(Repo(self.root).state("arc-stack", {"0.13.1": False}), "changed")

    def test_crates_published_one_by_one_require_what_they_were_tested_with(self):
        published = self.published()
        self.bump(arc_web="patch")
        self.bump(arc_core="patch")
        published["arc-core"]["0.13.2"] = False
        self.git("tag", "arc-core-v0.13.2")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-web"], published)
        self.assertRegex("\n".join(errors), "tested with 0.13.2\nrun `scripts/crates.py bump arc-web=keep`")

    def test_the_cli_waits_for_unreleased_framework_code(self):
        self.write("crates/arc-web/src/lib.rs", "pub fn new() {}")
        self.bump(**{CLI: "patch"})
        _, errors, _ = publish_plan(Repo(self.root), [CLI], self.published())
        self.assertEqual(errors, [
            "arc-web has unreleased changes that new projects may need",
            "run `scripts/crates.py bump arc-web=LEVEL arc-web-cli=keep`, commit, then publish again, with arc-web",
        ])
        # The advice works in one step.
        self.bump(**{"arc_web": "patch", CLI: "keep"})
        self.assertEqual(publish_plan(Repo(self.root), ["arc-web", CLI], self.published())[1], [])

    def test_the_cli_warns_about_crates_it_uses_indirectly(self):
        self.write("crates/arc-stack/src/lib.rs", "pub fn new() {}")
        self.bump(**{CLI: "patch"})
        _, errors, warnings = publish_plan(Repo(self.root), [CLI], self.published())
        self.assertEqual((errors, warnings), ([], ["arc-stack has unreleased changes; new projects get the published arc-stack"]))

    def test_the_cli_table_must_match_a_pending_sibling(self):
        self.bump(**{CLI: "patch"})
        self.bump(arc_core="patch")
        _, errors, _ = publish_plan(Repo(self.root), [CLI], self.published())
        self.assertRegex(errors[-1], "bump arc-web-cli=keep`")

    def test_publish_needs_the_tags_it_compares_with(self):
        published = self.published()
        plan = self.bump(arc_stack="minor")
        for name, version in plan.items():
            published[name][version] = False
        self.commit("a break whose tags never arrived here")
        # crates.io decides what is pending, not the tags.
        self.assertEqual(self.bump(published, arc_stack="minor")["arc-web"], "0.15.0")
        self.git("checkout", "-q", ".")
        self.bump(published, arc_es_nats="patch", arc_core="patch")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core"], published)
        self.assertIn("tag arc-stack-v0.14.0 is not here (arc-stack 0.14.0)", "\n".join(errors))
        self.assertEqual(Repo(self.root).state("arc-stack", published["arc-stack"]), "untagged")

    def test_a_new_crate_waiting_for_its_first_release_keeps_its_number(self):
        published = {**self.published(), "arc-web": {}}
        self.assertEqual(self.bump(published, arc_core="minor")["arc-web"], "0.13.1")

    def test_one_tag_is_missing_after_a_joint_release(self):
        self.git("tag", "-d", "v0.13.1")
        self.bump(arc_core="patch")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core"], self.published())
        self.assertEqual(len(errors), 1)
        self.assertRegex(errors[0], r"^tag v0.13.1 is not here \(arc-core 0.13.1, .*arc-web 0.13.1")

    def test_the_cli_needs_the_tags_of_its_crates(self):
        published = self.published()
        published["arc-web"]["0.13.2"] = False
        self.bump(arc_web="patch")
        self.bump(published, **{CLI: "patch"})
        _, errors, _ = publish_plan(Repo(self.root), [CLI], published)
        self.assertRegex("\n".join(errors), "tag arc-web-v0.13.2 is not here")

    def test_a_pending_dependent_needs_the_tag_of_its_last_release(self):
        published = self.published()
        published["arc-web"]["0.13.2"] = False
        self.bump(arc_web="patch")
        self.write("crates/arc-web/src/lib.rs", "pub fn new() {}")
        self.bump(published, arc_web="patch")
        self.bump(published, arc_core="patch")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core"], published)
        self.assertRegex(errors[0], "tag arc-web-v0.13.2 is not here")

    def test_a_dependent_with_only_yanked_versions_does_not_block(self):
        published = {**self.published(), "arc-web": {"0.13.0": True}}
        self.bump(arc_core="patch")
        self.assertEqual(publish_plan(Repo(self.root), ["arc-core"], published)[1], [])

    def test_a_pending_patch_becomes_a_break_with_its_dependency(self):
        self.bump(arc_web="patch")
        self.assertEqual(self.bump(arc_core="minor")["arc-web"], "0.14.0")

    def test_a_break_merged_after_its_dependent_was_published_is_not_a_patch(self):
        # Both wait as breaking releases, then core breaks again on a branch while web is published.
        published = self.published()
        self.bump(arc_web="minor")
        self.commit("web breaks")
        self.git("tag", "arc-web-v0.14.0")
        self.bump(arc_core="minor")
        published["arc-web"]["0.14.0"] = False
        _, _, warnings = publish_plan(Repo(self.root), ["arc-core"], published)
        self.assertRegex(warnings[0], "arc-core 0.14.0 breaks; also publish .*arc-web")
        published["arc-core"]["0.14.0"] = published["arc-stack"]["0.14.0"] = False
        self.git("tag", "arc-core-v0.14.0")
        self.git("tag", "arc-stack-v0.14.0")
        self.bump(published, arc_web="patch")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-web"], published)
        self.assertIn("arc-web 0.14.1 must be a breaking release: it moves from arc-core 0.13.1 to 0.14.0", errors)
        self.assertRegex(errors[-1], "bump arc-web=0.15.0`")
        self.bump(published, arc_web="0.15.0")
        self.assertEqual(publish_plan(Repo(self.root), ["arc-web"], published)[1], [])

    def test_a_cli_patch_cannot_move_projects_to_another_line(self):
        self.bump(arc_core="minor")
        for path in ("crates/arc-cli/Cargo.toml", "crates/arc-app/Cargo.toml"):
            self.write(path, self.read(path).replace("0.14.0", "0.13.2"))
        repo = Repo(self.root)
        _, errors, _ = publish_plan(repo, list(repo.crates), self.published())
        self.assertIn("arc-web-cli 0.13.2 must be a breaking release: it moves from arc-core 0.13.1 to 0.14.0", errors)

    def test_a_cli_patch_is_compared_with_what_the_last_release_wrote(self):
        table, manifests = self.read(crates.CLI_VERSIONS), ("crates/arc-cli/Cargo.toml", "crates/arc-app/Cargo.toml")
        published = self.published()

        def cli_errors(version):
            for path in manifests:
                self.write(path, self.read(path).replace(Repo(self.root).crate(CLI).version, version))
            repo = Repo(self.root)
            return "\n".join(publish_plan(repo, list(repo.crates), published)[1])

        # The joint release had no table; a crate added to it since then breaks nobody.
        (self.root / crates.CLI_VERSIONS).unlink()
        self.commit("the joint release")
        self.git("tag", "-f", "v0.13.1")
        self.write(crates.CLI_VERSIONS, table)
        with mock.patch("crates.JOINT", crates.JOINT - {"arc-web"}):
            self.write(crates.CLI_VERSIONS, table.replace('web = "0.13.1"', 'web = "0.1.0"'))
            self.assertNotIn("must be a breaking release", cli_errors("0.13.2"))
        self.write(crates.CLI_VERSIONS, table)
        self.assertNotIn("must be a breaking release", cli_errors("0.13.2"))
        self.write(crates.CLI_VERSIONS, table.replace("0.13.1", "0.14.0"))
        self.assertIn("arc-web-cli 0.13.2 must be a breaking release", cli_errors("0.13.2"))
        # Later releases have one, and the CLI's own version says nothing about it.
        self.write(crates.CLI_VERSIONS, table)
        cli_errors("0.14.0")
        self.commit("a CLI release with a table")
        self.git("tag", "v0.14.0")
        published[CLI]["0.14.0"] = False
        self.assertNotIn("must be a breaking release", cli_errors("0.14.1"))
        self.write(crates.CLI_VERSIONS, table.replace("0.13.1", "0.14.0"))
        self.assertIn("arc-web-cli 0.14.1 must be a breaking release", cli_errors("0.14.1"))

    def test_a_new_crate_never_had_a_joint_tag(self):
        with mock.patch("crates.JOINT", crates.JOINT - {"arc-es-nats"}):
            self.assertIsNone(Repo(self.root).release_tag("arc-es-nats", "0.13.1"))
            self.bump(arc_laravel="patch")
            _, errors, _ = publish_plan(Repo(self.root), ["arc-laravel"], self.published())
        self.assertRegex(errors[0], "tag arc-es-nats-v0.13.1 is not here")

    def test_a_joint_version_is_published_from_its_own_commit(self):
        self.write("crates/arc-cli/src/lib.rs", "pub fn new() {}")
        self.commit("work after the joint release")
        for name, upload in [
            (CLI, "`cargo publish --locked -p arc-web-cli`"),
            ("arc-web", "`cargo publish --locked -p arc-web`"),
            ("arc-laravel", "`cargo publish --locked` in crates/arc-laravel"),
        ]:
            self.assertEqual(tag_problems(Repo(self.root), [name]), [
                f"{name} 0.13.1 belongs to the joint release v0.13.1, which predates this script: "
                f"run `git checkout v0.13.1`, then {upload}"
            ])

    def test_a_finished_crate_is_left_out_of_a_repeated_publish(self):
        published = self.published()
        self.bump(arc_core="patch", arc_stack="patch")
        self.commit("release")
        self.git("tag", "arc-core-v0.13.2")
        published["arc-core"]["0.13.2"] = False
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core", "arc-stack"], published)
        self.assertEqual(errors, ["arc-core 0.13.2 is already on crates.io; leave it out, or use --pending"])
        self.write("crates/arc-core/src/lib.rs", "pub fn new() {}")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-core", "arc-stack"], published)
        self.assertRegex(errors[-1], "bump arc-core=LEVEL arc-stack=keep`")

    def test_the_command_covers_pending_dependents(self):
        self.bump(arc_stack="patch", **{CLI: "patch"})
        self.write("crates/arc-core/src/lib.rs", "pub fn new() {}")
        _, errors, _ = publish_plan(Repo(self.root), ["arc-stack", CLI], self.published())
        self.assertRegex(errors[-1], "bump arc-core=LEVEL arc-stack=keep arc-web-cli=keep`")
        # Whatever the level, the command works and settles everything.
        for level in ("patch", "minor"):
            plan = self.bump(arc_core=level, arc_stack="keep", **{CLI: "keep"})
            self.assertEqual(publish_plan(Repo(self.root), list(plan), self.published())[1], [])
        self.assertEqual((plan["arc-stack"], plan[CLI]), ("0.14.0", "0.14.0"))

    def test_one_command_settles_every_version(self):
        self.write("crates/arc-web/src/lib.rs", "pub fn new() {}")
        self.write("crates/arc-core/src/lib.rs", "pub fn new() {}")
        self.bump(**{CLI: "patch"})
        _, errors, _ = publish_plan(Repo(self.root), [CLI], self.published())
        self.assertEqual(errors[-1], (
            "run `scripts/crates.py bump arc-core=LEVEL arc-web=LEVEL arc-web-cli=keep`, "
            "commit, then publish again, with arc-core, arc-web"
        ))
        self.bump(**{"arc_core": "patch", "arc_web": "patch", CLI: "keep"})
        self.assertEqual(publish_plan(Repo(self.root), ["arc-core", "arc-web", CLI], self.published())[1], [])

    def test_keep_is_for_pending_crates(self):
        with self.assertRaisesRegex(ReleaseError, "arc-web 0.13.1 is already released"):
            self.bump(arc_web="keep")

    def test_a_pending_break_can_be_patched(self):
        self.bump(arc_stack="minor")
        self.assertEqual(self.bump(arc_core="minor", arc_web="patch")["arc-web"], "0.14.1")

    def test_a_compatible_release_warns_about_adapted_dependents(self):
        self.write("crates/arc-web/src/lib.rs", "pub fn adapted() {}")
        self.bump(arc_core="patch")
        _, errors, warnings = publish_plan(Repo(self.root), ["arc-core"], self.published())
        self.assertEqual(errors, [])
        self.assertEqual(len(warnings), 1)
        self.assertRegex(warnings[0], "arc-web has changed .* `git diff v0.13.1 -- crates/arc-web`: .* arc-core a breaking")

    def test_a_dependent_with_only_new_requirements_does_not_warn(self):
        self.bump(arc_core="patch")
        self.bump(arc_web="patch")
        self.assertEqual(publish_plan(Repo(self.root), ["arc-core"], self.published())[1:], ([], []))

    def test_levels_are_explained(self):
        with self.assertRaisesRegex(ReleaseError, "`pach` is not a level; use patch"):
            Repo(self.root).plan_bump({"arc-core": "pach"}, self.published())
        self.assertEqual(Repo(self.root).plan_bump({"arc-es-nats": "major"}, self.published())["arc-es-nats"], "1.0.0")

    def test_a_bump_refreshes_every_lockfile_and_explains_a_failure(self):
        index = mock.patch("crates.published_versions", lambda name: {"0.13.1": False})
        index.start()
        self.addCleanup(index.stop)
        with mock.patch("crates.run") as run:
            command_bump(Repo(self.root), Namespace(crates=["arc-core=patch"]))
        self.assertEqual([call.kwargs["cwd"] for call in run.mock_calls], [self.root / p for p in crates.LOCKED_PROJECTS])
        with mock.patch("crates.run", side_effect=ReleaseError("offline")):
            with self.assertRaisesRegex(ReleaseError, "finish with: scripts/crates.py bump arc-core=keep"):
                command_bump(Repo(self.root), Namespace(crates=["arc-core=patch"]))

    # publish: `run` is replaced, so nothing here can reach crates.io.

    def release(self, *names, execute=True, pending=False, published=None, fail=None):
        """Run `publish`; returns the commands. An upload registers its version, except `fail`."""
        published = self.published() if published is None else published
        commands = []

        def run(*command, cwd):
            place = cwd.relative_to(self.root).as_posix()
            commands.append(" ".join(command) + ("" if place == "." else f" in {place}"))
            if command[:2] == ("git", "tag"):
                self.git(*command[1:])
            if command[:2] == ("cargo", "publish"):
                name = command[-1] if "-p" in command else cwd.name
                if name == fail:
                    raise ReleaseError("upload failed")
                if "--dry-run" not in command:
                    published[name][Repo(self.root).crate(name).version] = False

        with mock.patch("crates.run", run), mock.patch("crates.published_versions", lambda name: dict(published[name])):
            try:
                command_publish(Repo(self.root), Namespace(crates=list(names), pending=pending, execute=execute))
            except ReleaseError as error:
                commands.append(f"error: {error}")
        return commands

    def merged(self):
        self.commit("release")
        self.merged_head()

    GATE = "bash scripts/check-publish-packages.sh"

    def test_publish_without_execute_uploads_and_tags_nothing(self):
        self.bump(arc_core="patch")
        self.merged()
        self.assertEqual(self.release("arc-core", execute=False), [f"{self.GATE} arc-core"])

    def test_publish_verifies_then_tags_then_uploads_in_order(self):
        self.bump(arc_core="patch")
        self.bump(arc_web="patch")
        self.merged()
        expected = [
            f"{self.GATE} arc-core arc-web",
            "git tag arc-core-v0.13.2",
            "cargo publish --locked -p arc-core",
            "git tag arc-web-v0.13.2",
            "cargo publish --locked -p arc-web",
        ]
        self.assertEqual(self.release(pending=True), expected)

    def test_publish_resumes_after_a_failed_upload(self):
        published = self.published()
        self.bump(arc_core="patch")
        self.bump(arc_web="patch")
        self.merged()
        self.assertEqual(self.release(pending=True, published=published, fail="arc-web")[-1], "error: upload failed")
        resumed = self.release(pending=True, published=published)
        self.assertEqual(resumed, [f"{self.GATE} arc-web", "cargo publish --locked -p arc-web"])

    def test_arc_laravel_is_published_from_its_own_directory(self):
        self.bump(arc_laravel="patch")
        self.merged()
        dry = "cargo publish --dry-run --locked --allow-dirty in crates/arc-laravel"
        self.assertEqual(self.release("arc-laravel", execute=False), [dry])
        uploads = ["git tag arc-laravel-v0.13.2", "cargo publish --locked in crates/arc-laravel"]
        self.assertEqual(self.release("arc-laravel"), uploads)

    def test_arc_laravel_waits_for_a_crate_released_with_it(self):
        self.bump(arc_es_nats="patch")
        self.bump(arc_laravel="patch")
        self.merged()
        self.assertEqual(self.release(pending=True, execute=False), [f"{self.GATE} arc-es-nats"])

    def test_publish_checks_consistency_first(self):
        self.bump(arc_core="patch")
        self.write(crates.CLI_VERSIONS, 'arc-core = "0.12.0"\n')
        self.assertRegex(self.release("arc-core", execute=False)[0], "error: .*arc-core 0.12.0 does not match")

    def test_publish_refuses_the_wrong_commit(self):
        self.bump(arc_core="patch")
        self.merged()
        self.write("untracked", "")
        self.assertRegex(self.release("arc-core")[0], "error: commit the release first")
        self.commit("not merged")
        self.assertRegex(self.release("arc-core")[0], "error: HEAD is not in origin/master")
        self.git("tag", "arc-core-v0.13.2", "HEAD~1")
        self.merged_head()
        self.assertRegex(self.release("arc-core")[0], "error: tag arc-core-v0.13.2 is on another commit")

    def merged_head(self):
        self.git("update-ref", "refs/remotes/origin/master", "HEAD")

    def test_publish_selects_nothing_by_accident(self):
        self.merged_head()
        self.assertEqual(self.release(pending=True), [])
        self.assertRegex(self.release()[0], "error: name the crates")
        self.assertRegex(self.release("arc-core", pending=True)[0], "error: name the crates")

    def test_a_crate_missing_from_the_index_has_no_versions(self):
        missing = crates.urllib.error.HTTPError("", 404, "", {}, None)
        with mock.patch("crates.urllib.request.urlopen", side_effect=missing):
            self.assertEqual(crates.published_versions("arc-new"), {})

    @staticmethod
    def published():
        return {name: {"0.13.1": False} for _, name, *_ in CRATES}

    def test_publish_warns_about_a_pending_dependency(self):
        self.bump(arc_web="patch")
        self.bump(arc_core="patch")
        _, errors, warnings = publish_plan(Repo(self.root), ["arc-web"], self.published())
        self.assertEqual((errors, warnings), ([], ["arc-core has unreleased changes; arc-web will run on the published arc-core"]))

    def test_publish_warns_about_unreleased_dependency_changes(self):
        published = self.published()
        self.write("crates/arc-stack/src/lib.rs", "pub fn new() {}")
        self.bump(arc_web="patch")
        _, errors, warnings = publish_plan(Repo(self.root), ["arc-web"], published)
        self.assertEqual(errors, [])
        self.assertEqual(warnings, ["arc-stack has unreleased changes; arc-web will run on the published arc-stack"])


if __name__ == "__main__":
    unittest.main(buffer=True)
