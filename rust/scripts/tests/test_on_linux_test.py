"""The rules of scripts/test_on_linux.py, held with a cargo and a rustup made up here: nothing is compiled and nothing
is fetched. Run on any system:

    python3 rust/scripts/tests/test_on_linux_test.py
"""

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).resolve().parents[1] / "test_on_linux.py"
spec = importlib.util.spec_from_file_location("test_on_linux", SCRIPT)
linux = importlib.util.module_from_spec(spec)
spec.loader.exec_module(linux)

# A cargo that says what the file `cargo-says.json` beside it holds: for the first key that is among its words (and,
# where the key has a second half, for that value of PLANTED), what it prints and how it ends. It notes each call.
CARGO = f"""#!{sys.executable}
import json, os, pathlib, signal, sys
here = pathlib.Path(__file__).parent
words = " ".join(sys.argv[1:])
with open(here / "calls.txt", "a") as calls:
    calls.write(json.dumps({{"words": words, "env": dict(os.environ), "at": os.getcwd()}}) + "\\n")
for key, says, code in json.loads((here / "cargo-says.json").read_text()):
    part, _, planted = key.partition("@")
    if part in words and planted in ("", os.environ.get("PLANTED", "")):
        if says == "hang":
            print("test a_test_that_waits_for_ever has been running for over 60 seconds", flush=True)
            signal.pause()
        print(says)
        sys.exit(code)
print("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s")
"""

GOOD = "test a ... ok\ntest result: ok. 41 passed; 0 failed; 2 ignored; 0 measured; 0 filtered out; finished in 1.00s"
BAD = """test tests::a_row_stays ... ok
test tests::a_row_goes ... FAILED
test tests::a_page_is_right - should panic ... FAILED

failures:

---- tests::a_row_goes stdout ----

thread 'tests::a_row_goes' (7) panicked at crates/a/src/lib.rs:41:9:
assertion `left == right` failed: the row is still there
  left: 1
 right: 0

---- tests::a_page_is_right stdout ----
note: test did not panic as expected

failures:
    tests::a_row_goes
    tests::a_page_is_right

test result: FAILED. 1 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.00s
"""


def git(at, *words):
    """git, with nothing of this machine's own settings."""
    env = {"PATH": os.environ["PATH"], "HOME": str(at), "GIT_CONFIG_NOSYSTEM": "1"}
    who = ["-c", "user.name=a", "-c", "user.email=a@example.com", "-c", "init.defaultBranch=main"]
    done = subprocess.run(["git", *who, *words], cwd=at, env=env, check=True, capture_output=True, text=True)
    return done.stdout.strip()


class OnLinux(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.at = Path(folder.name).resolve()
        self.work = self.at / "work"
        # A repository of three folders. Its second commit is on no server: it comes as a bundle.
        self.repo = self.at / "repo"
        for name, text in {
            "rust/src/lib.rs": "one\n",
            "protocol/fixtures/line/one.json": "{}\n",
            "server/big": "not needed\n",
        }.items():
            (self.repo / name).parent.mkdir(parents=True)
            (self.repo / name).write_text(text)
        git(self.repo, "init", "-q")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-qm", "one")
        self.first = git(self.repo, "rev-parse", "HEAD")
        self.bundle = self.at / "more.bundle"

    def a_second_commit(self):
        """In a copy, so the repository itself does not know it."""
        copy = self.at / "copy"
        git(self.at, "clone", "-q", str(self.repo), str(copy))
        (copy / "rust" / "src" / "lib.rs").write_text("two\n")
        git(copy, "commit", "-qam", "two")
        git(copy, "bundle", "create", "-q", str(self.bundle), "origin/main..main")
        return git(copy, "rev-parse", "HEAD")

    def a_cargo(self, *says):
        """Where the script looks for the compiler: there already, so none is fetched."""
        folder = self.work / "cargo" / "bin"
        folder.mkdir(parents=True)
        (self.work / linux.MADE).touch()
        (folder / "cargo").write_text(CARGO)
        (folder / "cargo").chmod(0o755)
        (folder / "cargo-says.json").write_text(json.dumps(says))

    def calls(self):
        return [json.loads(line) for line in (self.work / "cargo" / "bin" / "calls.txt").read_text().splitlines()]

    def run_script(self, *words, system="Linux", root=False):
        """-> how it ended, and all it said."""
        said = io.StringIO()
        with (
            mock.patch.object(linux.platform, "system", return_value=system),
            mock.patch.object(linux.os, "geteuid", return_value=0 if root else 501),
            mock.patch.object(linux, "missing_programs", return_value=[]),
            contextlib.redirect_stdout(said),
            contextlib.redirect_stderr(said),
        ):
            try:
                code = linux.main(["--clone", str(self.repo), "--work", str(self.work), *words])
            except SystemExit as stop:
                code = stop.code
        return code, said.getvalue()

    # What is tested: one commit, from a clean clone.

    def test_the_clone_holds_what_the_tests_read_and_no_more_at_the_commit_asked_for(self):
        tree = self.at / "tree"
        self.assertEqual(linux.clone(str(self.repo), self.first, None, tree), self.first)
        self.assertEqual((tree / "rust" / "src" / "lib.rs").read_text(), "one\n")
        # The messages of a session that an example answers lie beside `rust/`.
        self.assertEqual((tree / "protocol" / "fixtures" / "line" / "one.json").read_text(), "{}\n")
        self.assertFalse((tree / "server").exists())

    def test_commits_that_are_on_no_server_come_from_a_bundle(self):
        second, tree = self.a_second_commit(), self.at / "tree"
        self.assertEqual(linux.clone(str(self.repo), None, self.bundle, tree), second)
        self.assertEqual((tree / "rust" / "src" / "lib.rs").read_text(), "two\n")

    def test_what_lies_uncommitted_in_a_checkout_is_not_tested(self):
        (self.repo / "rust" / "src" / "lib.rs").write_text("not committed\n")
        tree = self.at / "tree"
        linux.clone(str(self.repo), None, None, tree)
        self.assertEqual((tree / "rust" / "src" / "lib.rs").read_text(), "one\n")

    def test_a_folder_it_did_not_make_is_left_alone(self):
        self.work.mkdir()
        (self.work / "mine.txt").write_text("keep")
        code, said = self.run_script("core")
        self.assertEqual(code, 73, said)
        self.assertEqual((self.work / "mine.txt").read_text(), "keep")

    # How a suite is judged.

    def test_each_suite_is_built_and_then_run_and_the_table_has_a_row_for_it(self):
        self.a_cargo(["--no-run", "Finished", 0], ["instant-core", GOOD + "\n" + GOOD, 0])
        code, said = self.run_script("core", "ffi")
        self.assertEqual(code, 0, said)
        asked = [call["words"] for call in self.calls()]
        self.assertEqual(["--no-run" in words for words in asked], [True, False, True, False])
        self.assertRegex(said, r"(?m)^core +ok +82 +0 +4 ")
        self.assertRegex(said, r"(?m)^ffi +ok +1 +0 +0 ")
        result = json.loads((self.work / "out" / "result.json").read_text())
        self.assertEqual(result["commit"], self.first)
        self.assertEqual([row["passed"] for row in result["suites"]], [82, 1])

    def test_the_table_says_how_many_processors_the_run_had_and_not_how_many_there_are(self):
        self.a_cargo()
        with mock.patch.object(linux.os, "sched_getaffinity", return_value={0, 1, 4}, create=True):
            _, said = self.run_script("core")
        self.assertRegex(said, r"machine \S+, 3 processors, ")

    def test_a_failing_test_is_named_and_the_other_suites_run_all_the_same(self):
        self.a_cargo(["--no-run", "Finished", 0], ["instant-core", BAD, 101])
        code, said = self.run_script("core", "ffi")
        self.assertEqual(code, 1, said)
        self.assertRegex(said, r"(?m)^core +FAILED +1 +2 +0 ")
        self.assertRegex(said, r"(?m)^ffi +ok ")
        self.assertIn("core: tests::a_row_goes\n", said)
        self.assertIn("core: tests::a_page_is_right - should panic\n", said)
        # Why, too: the machine it ran on is gone by the time somebody reads this.
        self.assertIn("    assertion `left == right` failed: the row is still there\n      left: 1\n", said)
        self.assertIn("    note: test did not panic as expected\n", said)

    def test_code_that_does_not_build_says_where_and_is_not_run(self):
        errors = "error[E0308]: mismatched types\n   --> crates/a/src/lib.rs:7:5\nerror: could not compile `a`"
        self.a_cargo(["--no-run", errors, 101])
        code, said = self.run_script("core")
        self.assertEqual(code, 1, said)
        self.assertRegex(said, r"(?m)^core +DOES NOT BUILD ")
        self.assertIn("mismatched types", said)
        self.assertIn("crates/a/src/lib.rs:7:5", said)
        self.assertEqual(len(self.calls()), 1)

    def test_a_run_in_which_no_test_ran_is_no_pass(self):
        nothing = "test result: ok. 0 passed; 0 failed; 3 ignored; 0 measured; 9 filtered out; finished in 0.00s"
        self.a_cargo(["--no-run", "Finished", 0], ["instant-core", nothing, 0])
        code, said = self.run_script("core")
        self.assertEqual(code, 1, said)
        self.assertRegex(said, r"(?m)^core +NO TEST RAN ")

    def test_a_test_that_never_ends_is_ended_at_the_limit(self):
        self.a_cargo(["--no-run", "Finished", 0], ["instant-core", "hang", 0])
        code, said = self.run_script("core", "--limit", "0.02")
        self.assertEqual(code, 1, said)
        self.assertRegex(said, r"(?m)^core +OVER THE LIMIT ")
        self.assertIn("a_test_that_waits_for_ever has been running", said)

    # That a test finds what it is there to find.

    def test_a_suites_memory_is_what_its_own_processes_hold(self):
        def process(pid, name, session, **holds):
            folder = self.at / "proc" / str(pid)
            folder.mkdir(parents=True)
            (folder / "stat").write_text(f"{pid} ({name}) S 1 {pid} {session} 0 -1 4194560 1 2 3")
            (folder / "status").write_text("".join(f"{key}:\t {kb} kB\n" for key, kb in holds.items()))

        process(41, "cargo", 41, VmHWM=900, RssAnon=100, RssFile=700, RssShmem=0)
        process(42, "a (test) 1 2", 41, VmHWM=5000, RssAnon=2000, RssFile=3000, RssShmem=50)
        process(43, "somebody else's", 7, VmHWM=9000, RssAnon=8000, RssFile=0, RssShmem=0)
        process(44, "a kernel's", 41)
        (self.at / "proc" / "uptime").write_text("1")
        self.assertEqual(linux.held_by(41, self.at / "proc"), 2150 * 1024)
        self.assertEqual(linux.held_by(41, self.at / "no such folder"), 0)

    def test_a_fault_put_in_on_purpose_has_to_be_found(self):
        patch = self.at / "plant.patch"
        patch.write_text(
            "Faults, one at a time.\nplant core 1 2 -- -p instant-core --lib -- kept::\n\n"
            "diff --git a/rust/src/lib.rs b/rust/src/lib.rs\n--- a/rust/src/lib.rs\n+++ b/rust/src/lib.rs\n"
            "@@ -1 +1 @@\n-one\n+planted\n"
        )
        self.a_cargo(["--no-run", "Finished", 0], ["kept::@1", BAD, 101], ["kept::@2", GOOD, 0], ["kept::@0", GOOD, 0])
        code, said = self.run_script("core", "--plant", str(patch))
        self.assertEqual(code, 1, said)
        self.assertRegex(said, r"(?m)^core with no fault: +good")
        self.assertRegex(said, r"(?m)^core fault 1: +FOUND by 2 tests: tests::a_row_goes, ")
        self.assertRegex(said, r"(?m)^core fault 2: +NOT FOUND")
        # The faults go in after the suites have run, and are taken out again.
        self.assertEqual((self.work / "tree" / "rust" / "src" / "lib.rs").read_text(), "one\n")

    def test_a_test_has_to_fail_before_its_cure(self):
        half = "test a ... ok\ntest b ... FAILED\ntest result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured"
        none = "test b ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured"
        self.a_cargo(["--no-run", "Finished", 0], ["-- half", half, 101], ["-- none", none, 101])
        second = self.a_second_commit()
        before = f"{self.first} -p a --lib --"
        code, said = self.run_script("core", "--with", str(self.bundle), "--red", f"{before} none")
        self.assertEqual(code, 0, said)
        self.assertRegex(said, rf"(?m)^before the cure, {self.first[:9]}: +1 of 1 fail: good")
        code, said = self.run_script("core", "--with", str(self.bundle), "--red", f"{before} half")
        self.assertEqual(code, 1, said)
        self.assertRegex(said, rf"(?m)^before the cure, {self.first[:9]}: +1 of 2 fail: NOT ALL FAIL")
        self.assertEqual(git(self.work / "tree", "rev-parse", "HEAD"), second)

    # What reaches the tests, and who runs them.

    def test_nothing_of_the_machine_reaches_the_tests(self):
        self.a_cargo(["--no-run", "Finished", 0])
        around = {
            "INSTANT_TEST_API_URI": "http://a-server",
            "INSTANT_OLDER_STORE": "/a/store",
            "A_TOKEN": "a-secret",
            "RUSTC_WRAPPER": "sccache",
            "HTTPS_PROXY": "http://a-proxy",
        }
        with mock.patch.dict(os.environ, around):
            self.run_script("core")
        build, run = (call["env"] for call in self.calls())
        for env in (build, run):
            self.assertFalse({"INSTANT_TEST_API_URI", "INSTANT_OLDER_STORE", "A_TOKEN", "RUSTC_WRAPPER"} & env.keys())
        # The build fetches over the machine's proxy; a test on the loopback must not go through it.
        self.assertEqual(build["HTTPS_PROXY"], "http://a-proxy")
        self.assertNotIn("HTTPS_PROXY", run)

    def test_root_hands_over_to_a_user_of_its_own(self):
        self.a_cargo()
        with mock.patch.object(linux, "hand_over", side_effect=SystemExit(0)) as handed:
            code, said = self.run_script("core", "ffi", "--limit", "7", root=True)
        self.assertEqual(code, 0, said)
        self.assertFalse((self.work / "cargo" / "bin" / "calls.txt").exists(), "root ran a test")
        words = handed.call_args.args[1]
        self.assertEqual(words[:2], ["core", "ffi"])
        self.assertIn("--inside", words)
        self.assertEqual(words[words.index("--limit") + 1], "7.0")

    def test_a_mac_is_told_what_would_run_and_no_more(self):
        code, said = self.run_script("core", system="Darwin")
        self.assertEqual(code, 69, said)
        self.assertFalse(self.work.exists())
        code, said = self.run_script("core", "--plan", system="Darwin")
        self.assertEqual(code, 0, said)
        self.assertIn("cargo test --locked --no-fail-fast -p instant-core", said)
        self.assertFalse(self.work.exists())

    def test_the_plan_names_what_has_to_fail_as_well(self):
        patch = self.at / "plant.patch"
        patch.write_text("plant core 1 2 -- -p a --lib\n\ndiff --git a/x b/x\n")
        code, said = self.run_script("core", "--plan", "--plant", str(patch), "--red", f"{self.first} -p a -- b")
        self.assertEqual(code, 0, said)
        self.assertIn("core, each of the faults 1 2 found:\n    cargo test --locked --no-fail-fast -p a --lib\n", said)
        self.assertIn(f"every test fails at {self.first[:9]}:\n    cargo test --locked --no-fail-fast -p a -- b", said)

    def test_a_suite_nobody_knows_is_refused_with_the_names_there_are(self):
        code, said = self.run_script("cores")
        self.assertEqual(code, 2, said)
        for name in linux.SUITES:
            self.assertIn(name, said)


if __name__ == "__main__":
    unittest.main()
