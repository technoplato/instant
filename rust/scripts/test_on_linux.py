#!/usr/bin/env python3
"""Build the Rust workspace and run its tests on a bare Linux machine, from a clean clone.

  python3 test_on_linux.py                          every suite, at the commit of the checkout this file lies in
  python3 test_on_linux.py core ffi                 these suites
  python3 test_on_linux.py --clone URL --at BRANCH  a repository on the network. This one file is then all the
                                                    machine needs; without a checkout around it, URL is this fork
  python3 test_on_linux.py --with FILE.bundle       commits that are on no server, from `git bundle create FILE.bundle
                                                    BASE..BRANCH`: BASE is fetched, the rest is in the file
  python3 test_on_linux.py --plan                   what would run, and nothing else (on any system)

  clone (rust/ and little more) ─▶ the compiler, its version pinned ─▶ each suite: built, then run ─▶ one table, one
  exit code

From outside it needs: Python 3, git, a C compiler (ring and SQLite are compiled) and /bin/kill, which root on a
Debian or an Ubuntu fetches by itself, all but Python; and downloads from github.com (or URL's server),
static.rust-lang.org, index.crates.io and static.crates.io. No key, no sign-in, no server and nobody's data: the
tests that need one are `#[ignore]`d.

It never tests as root: two tests take the read right off a file and expect to be refused, and root is refused
nothing. Root makes a user of its own and hands over to it.

Ends with 0 when all is as it has to be, 1 when a test says otherwise, 2 for words it does not know, 69 when the
machine lacks something, 73 when the folder it is to work in is somebody else's.
"""

import argparse
import hashlib
import json
import os
import platform
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

RUST = "1.99.1"
FORK = "https://github.com/technoplato/instant.git"
USER = "rust-tests"
MADE = ".made-by-test-on-linux"
# All the tests read: the code, and the messages of a session that an example answers.
READ = ("rust", "protocol/fixtures")

# What a suite holds, and what cargo is asked for.
SUITES = {
    "core": (
        "the answers: kept in step with each change, against the question asked whole, in worlds made by dice",
        "-p instant-core --tests",
    ),
    "client": (
        "the client's own tests: its store on disk, its waiting writes, a device's rows",
        "-p instant-client --lib",
    ),
    "sockets": ("the client over files, loopback sockets and a made-up server", "-p instant-client --test *"),
    "ffi": ("the boundary a host calls over", "-p instant-ffi --tests"),
    "rest": (
        "every other crate, and the examples",
        "--workspace --exclude instant-core --exclude instant-client --exclude instant-ffi --tests",
    ),
}

# All that a build and a test get of the machine's surroundings. The network settings are for the build alone: a
# test on the loopback must not go through a proxy.
KEPT = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR")
NETWORK = ("HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "SSL_CERT_FILE", "SSL_CERT_DIR", "CARGO_HTTP_CAINFO")

RESULT = re.compile(r"^test result: \w+\. (\d+) passed; (\d+) failed; (\d+) ignored", re.M)
FAILED = re.compile(r"^test (.+?) \.\.\. FAILED$", re.M)
PLANT = re.compile(r"^plant (\S+) ([\d ]+?) -- (.+)$", re.M)


class Stop(Exception):
    """It cannot go on: what is missing, and the exit code that says so."""

    def __init__(self, says, code=69):
        super().__init__(says)
        self.code = code


def main(argv):
    try:
        return go(arguments(argv))
    except Stop as stop:
        print(f"test_on_linux: {stop}", file=sys.stderr)
        return stop.code


def arguments(argv):
    asked = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    asked.add_argument("suites", nargs="*", metavar="suite", help="of: " + ", ".join(SUITES) + ". None: all of them")
    asked.add_argument("--clone", metavar="URL", help="where to clone from")
    asked.add_argument("--at", metavar="COMMIT", help="a branch, a tag or a whole commit id")
    asked.add_argument("--with", dest="bundle", metavar="BUNDLE", help="commits that are on no server")
    asked.add_argument("--work", type=Path, default=Path("/tmp/instant-rust-tests"), help="where to work: %(default)s")
    asked.add_argument("--limit", type=float, default=60, metavar="MINUTES", help="for one step: %(default)s")
    asked.add_argument("--jobs", type=int, help="compilers at a time. Without it, cargo takes every processor")
    asked.add_argument(
        "--plant",
        metavar="PATCH",
        help="faults put in on purpose, that a test has to find. Lines before the patch say which: "
        "`plant NAME 1 2 3 -- CARGO'S WORDS`; the code asks the variable PLANTED for the number",
    )
    asked.add_argument(
        "--red",
        action="append",
        default=[],
        metavar="'COMMIT CARGO'S WORDS'",
        help="tests that have to fail at the commit before their cure",
    )
    asked.add_argument("--plan", action="store_true", help="say what would run, and run nothing")
    asked.add_argument("--inside", action="store_true", help=argparse.SUPPRESS)  # root has cloned, and handed over
    ask = asked.parse_args(argv)
    unknown = [name for name in ask.suites if name not in SUITES]
    if unknown:
        raise Stop(f"no suite {', '.join(unknown)}. There are: {', '.join(SUITES)}", 2)
    ask.suites = ask.suites or list(SUITES)
    return ask


def go(ask):
    if ask.plan:
        steps = [(f"{name}: {SUITES[name][0]}", SUITES[name][1]) for name in ask.suites]
        steps += [(f"every test fails at {red.split()[0][:9]}:", red.split(None, 1)[1]) for red in ask.red]
        plants = plants_of(ask.plant) if ask.plant else []
        steps += [(f"{name}, each of the faults {numbers} found:", words) for name, numbers, words in plants]
        for says, words in steps:
            print(f"{says}\n    {' '.join(cargo_test(words))}")
        return 0
    if platform.system() != "Linux":
        raise Stop(f"this is a {platform.system()} machine. --plan says what would run on a Linux one")
    work, tree = ask.work, ask.work / "tree"
    if not ask.inside:
        a_folder_of_our_own(work)
        missing_programs()
        say(f"at {clone(ask.clone or around() or FORK, ask.at, ask.bundle, tree)[:12]}")
        if os.geteuid() == 0:
            hand_over(work, handed_on(ask))
    commit = git(tree, "rev-parse", "HEAD")
    compiler(work)
    test = Tests(work, ask.jobs, ask.limit * 60)
    rows = [test.suite(name, SUITES[name][1]) for name in ask.suites]
    proofs = [proof for text in ask.red for proof in test.red(tree, text, commit)]
    if ask.plant:
        proofs += test.plant(tree, Path(ask.plant).resolve())
    return report(work, commit, rows, proofs)


def say(words):
    print(f"[{time.strftime('%H:%M:%S')}] {words}", flush=True)


# The machine ------------------------------------------------------------------------------------------------------


def a_folder_of_our_own(work):
    """The clone in it is thrown away and made anew, what was compiled stays: so it has to be ours."""
    if work.exists() and any(work.iterdir()) and not (work / MADE).exists():
        raise Stop(f"{work} was not made by this script. Name another folder with --work", 73)
    work.mkdir(parents=True, exist_ok=True)
    (work / MADE).touch()


def missing_programs():
    needs = {"git": shutil.which("git"), "build-essential": shutil.which("cc"), "procps": Path("/bin/kill").exists()}
    needs["ca-certificates"] = Path("/etc/ssl/certs/ca-certificates.crt").exists() or not shutil.which("apt-get")
    missing = [package for package, there in needs.items() if not there]
    if not missing:
        return
    if os.geteuid() != 0 or not shutil.which("apt-get"):
        raise Stop(f"this machine lacks {', '.join(missing)} (as Debian names them)")
    say(f"fetching {', '.join(missing)}")
    quiet = {**os.environ, "DEBIAN_FRONTEND": "noninteractive"}
    for words in (["update", "-qq"], ["install", "-y", "-qq", "--no-install-recommends", *missing]):
        subprocess.run(["apt-get", *words], env=quiet, stdout=subprocess.DEVNULL, check=True)


def hand_over(work, words):
    """Go on as a user of our own. Does not come back."""
    if subprocess.run(["id", "-u", USER], capture_output=True).returncode:
        subprocess.run(["useradd", "--create-home", USER], check=True)
    subprocess.run(["chown", "-R", USER, str(work)], check=True)
    say(f"going on as the user {USER}")
    script = str(work / Path(__file__).name)
    os.execvp("runuser", ["runuser", "-u", USER, "--", "env", f"HOME=/home/{USER}", sys.executable, script, *words])


def handed_on(ask):
    """The words for the user root hands over to, with the files it is to read where that user can read them."""
    shutil.copy(__file__, ask.work / Path(__file__).name)
    words = [*ask.suites, "--inside", "--work", str(ask.work), "--limit", str(ask.limit)]
    words += ["--jobs", str(ask.jobs)] if ask.jobs else []
    words += [word for red in ask.red for word in ("--red", red)]
    if ask.plant:
        words += ["--plant", shutil.copy(ask.plant, ask.work / "plant.patch").__str__()]
    return words


def compiler(work):
    """Rust at its pinned version, in the work folder: nothing the machine has is used or changed."""
    if (work / "cargo/bin/cargo").exists():
        return
    say(f"fetching Rust {RUST}")
    kind = {"x86_64": "x86_64", "aarch64": "aarch64", "arm64": "aarch64"}.get(platform.machine())
    if not kind:
        raise Stop(f"no Rust is named here for a {platform.machine()} processor")
    source = f"https://static.rust-lang.org/rustup/dist/{kind}-unknown-linux-gnu/rustup-init"
    program, its_sum = (urllib.request.urlopen(url, timeout=120).read() for url in (source, source + ".sha256"))
    if hashlib.sha256(program).hexdigest() != its_sum.split()[0].decode():
        raise Stop(f"{source} did not come whole")
    installer = work / "rustup-init"
    installer.write_bytes(program)
    installer.chmod(0o755)
    words = ["-y", "--no-modify-path", "--profile", "minimal", "--default-toolchain", RUST]
    env = {**surroundings(work, network=True), "RUSTUP_INIT_SKIP_PATH_CHECK": "yes"}
    subprocess.run([str(installer), *words], env=env, stdout=subprocess.DEVNULL, check=True)


def surroundings(work, network):
    """All a build or a test gets to see. No key of the machine's reaches a test or a log, and no setting of it
    turns on a test that asks a real server or a real store."""
    names = KEPT + (NETWORK + tuple(name.lower() for name in NETWORK[:3]) if network else ())
    env = {name: os.environ[name] for name in names if name in os.environ}
    env["PATH"] = f"{work / 'cargo/bin'}:{env.get('PATH', '/usr/bin:/bin')}"
    env.update(CARGO_HOME=str(work / "cargo"), RUSTUP_HOME=str(work / "rustup"), CARGO_TARGET_DIR=str(work / "target"))
    # A failing test still names its line, and the folder stays a fraction of its size.
    env.update(CARGO_PROFILE_DEV_DEBUG="line-tables-only", CARGO_INCREMENTAL="0", CARGO_TERM_COLOR="never")
    return env


# The code ---------------------------------------------------------------------------------------------------------


def git(at, *words):
    done = subprocess.run(["git", *words], cwd=at, capture_output=True, text=True)
    if done.returncode:
        raise Stop(f"git {' '.join(words[:3])}: {done.stderr.strip()}")
    return done.stdout.strip()


def around():
    """The checkout this file lies in, if it lies in one."""
    found = subprocess.run(
        ["git", "rev-parse", "--show-toplevel"], cwd=Path(__file__).resolve().parent, capture_output=True, text=True
    )
    top = found.stdout.strip()
    return top if found.returncode == 0 and (Path(top) / "rust/Cargo.toml").exists() else None


def clone(source, at, bundle, tree):
    """What the tests read, one commit deep: whole, the repository is some twenty times that. -> the commit"""
    if tree.exists():
        shutil.rmtree(tree)
    tree.mkdir(parents=True)
    git(tree, "init", "-q")
    git(tree, "remote", "add", "origin", source)
    git(tree, "sparse-checkout", "set", "--cone", *READ)
    if bundle:
        bundle = Path(bundle).resolve()
        for base in bundle_stands_on(bundle):
            check_out(tree, base)
        git(tree, "fetch", "-q", str(bundle), "+refs/heads/*:refs/remotes/bundle/*")
        tips = git(tree, "for-each-ref", "--format=%(objectname)", "refs/remotes/bundle").split()
        if not at and len(tips) != 1:
            raise Stop(f"{bundle.name} holds {len(tips)} branches: say which commit with --at", 2)
        git(tree, "checkout", "-q", "--detach", at or tips[0])
    else:
        check_out(tree, at or "HEAD")
    return git(tree, "rev-parse", "HEAD")


def check_out(tree, commit):
    git(tree, "fetch", "-q", "--depth=1", "--filter=blob:none", "origin", commit)
    git(tree, "checkout", "-q", "--detach", "FETCH_HEAD")


def bundle_stands_on(bundle):
    """The commits a bundle is made on top of: a line `-<id> ...` for each, before its first empty line."""
    with open(bundle, "rb") as lines:
        head = [line.decode().strip() for line in iter(lines.readline, b"\n")]
    return [line[1:].split()[0] for line in head if line.startswith("-")]


# The tests --------------------------------------------------------------------------------------------------------


def cargo_test(words, *more):
    return ["cargo", "test", "--locked", "--no-fail-fast", *more, *shlex.split(words)]


def plants_of(patch):
    """The lines before a patch that say which faults are in it, and which tests are to find them."""
    plants = PLANT.findall(Path(patch).read_text().split("\ndiff --git ")[0])
    if not plants:
        raise Stop(f"{patch} has no line `plant NAME NUMBERS -- CARGO'S WORDS`", 2)
    return plants


class Tests:
    def __init__(self, work, jobs, limit):
        self.work, self.jobs, self.limit = work, jobs, limit
        self.out = work / "out"
        shutil.rmtree(self.out, ignore_errors=True)
        self.out.mkdir()

    def suite(self, name, words):
        """Built, and then run: a table's row."""
        say(f"{name}: building")
        built = self.cargo(f"{name}-build", words.split(" -- ")[0], "--no-run")
        if built["code"]:
            end = "OVER THE LIMIT" if built["code"] == "limit" else "DOES NOT BUILD"
            return {**built, **counts(""), "name": name, "end": end, "build": built["seconds"], "seconds": 0}
        say(f"{name}: running")
        ran = self.cargo(name, words)
        row = {**ran, **counts(ran["said"]), "name": name, "build": built["seconds"]}
        row["memory"] = max(built["memory"], ran["memory"])
        row["processor"] = built["processor"] + ran["processor"]
        row["end"] = (
            "OVER THE LIMIT"
            if ran["code"] == "limit"
            else "FAILED" if ran["code"] or row["failed"] else "ok" if row["passed"] else "NO TEST RAN"
        )
        return row

    def cargo(self, name, words, *more, planted=None):
        """One cargo to its end, its words in a file of their own."""
        argv = cargo_test(words, *more)
        env = surroundings(self.work, network="--no-run" in more)
        if self.jobs:
            env["CARGO_BUILD_JOBS"] = str(self.jobs)
        if planted is not None:
            env["PLANTED"] = str(planted)
        log = self.out / f"{name}.txt"
        most = 0
        began, had = time.monotonic(), os.times()
        with open(log, "wb") as file:
            running = subprocess.Popen(
                argv,
                executable=str(self.work / "cargo/bin/cargo"),
                cwd=self.work / "tree/rust",
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=file,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            code = None
            while code is None:
                try:
                    code = running.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    most = max(most, held_by(running.pid))
                    if time.monotonic() - began > self.limit:
                        os.killpg(running.pid, signal.SIGKILL)
                        running.wait()
                        code = "limit"
        now = os.times()
        return {
            "code": code,
            "said": log.read_text(errors="replace"),
            "seconds": time.monotonic() - began,
            "processor": now.children_user + now.children_system - had.children_user - had.children_system,
            "memory": most,
        }

    def red(self, tree, text, back_to):
        """Tests that have to fail, every one of them, at the commit before their cure."""
        commit, words = text.split(None, 1)
        say(f"before the cure, at {commit[:9]}")
        check_out(tree, commit)
        ran = self.cargo(f"red-{commit[:9]}", words)
        git(tree, "checkout", "-q", "--detach", back_to)
        found = counts(ran["said"])
        of = found["passed"] + found["failed"]
        good = of > 0 and found["passed"] == 0
        word = "good" if good else "NOT ALL FAIL" if of else "NO TEST RAN"
        yield good, f"before the cure, {commit[:9]}: {found['failed']} of {of} fail: {word}", errors(ran["said"])

    def plant(self, tree, patch):
        """Each fault put in on purpose has to make a test fail; without one, none may."""
        plants = plants_of(patch)
        git(tree, "apply", str(patch))
        try:
            for name, numbers, words in plants:
                for number in ["0", *numbers.split()]:
                    say(f"{name}: fault {number}")
                    ran = self.cargo(f"plant-{name}-{number}", words, planted=number)
                    failing = failing_tests(ran["said"])
                    if number == "0":
                        good = not failing and counts(ran["said"])["passed"] > 0
                        yield good, f"{name} with no fault: {'good' if good else 'NOT GOOD'}", errors(ran["said"])
                    else:
                        found = f"FOUND by {len(failing)} tests: {', '.join(failing[:3])}" if failing else "NOT FOUND"
                        yield bool(failing), f"{name} fault {number}: {found}", []
        finally:
            git(tree, "apply", "-R", str(patch))


def held_by(session, proc=Path("/proc")):
    """Bytes the processes of a session hold for themselves. Files they read are not in it: the system keeps those for
    as long as nobody needs the room. 0 where the system does not say."""
    held = 0
    for status in proc.glob("[0-9]*/status"):
        try:
            # pid (name) state parent group session ...: a name can hold anything.
            its_session = status.with_name("stat").read_text().rpartition(")")[2].split()[3]
            lines = status.read_text().splitlines() if its_session == str(session) else []
        except OSError:
            continue  # ended just now
        held += sum(int(line.split()[1]) for line in lines if line.startswith(("RssAnon:", "RssShmem:")))
    return held * 1024


def counts(said):
    """Added up over every test program of the run."""
    found = [[int(number) for number in line] for line in RESULT.findall(said)]
    return dict(zip(("passed", "failed", "ignored"), map(sum, zip(*found)) if found else (0, 0, 0)))


def failing_tests(said):
    return list(dict.fromkeys(FAILED.findall(said)))


def reason_of(said, test):
    """What a failing test said before it ended, its first lines."""
    name = re.escape(test.removesuffix(" - should panic"))
    block = re.search(rf"^---- {name} stdout ----\n(.*?)(?=^---- |^failures:$|\Z)", said, re.M | re.S)
    return [line for line in block[1].splitlines() if line.strip()][:12] if block else []


def errors(said):
    """The compiler's errors, each with its place."""
    lines = said.splitlines()
    first = [at for at, line in enumerate(lines) if re.match(r"error(\[E\d+\])?:", line)]
    return [line for at in first[:20] for line in lines[at : at + 2]]


# What came of it --------------------------------------------------------------------------------------------------


def report(work, commit, rows, proofs):
    proofs = list(proofs)
    size = lambda count: f"{count / 2**30:.1f} GB" if count else "-"
    # As many processors as the run was given: a machine may have more.
    given = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    machine = {"kind": platform.machine(), "processors": given, "memory": whole_memory()}
    print(f"\ncommit {commit}\nmachine {machine['kind']}, {given} processors, {size(machine['memory'])}")
    line = "{:<8} {:<15} {:>7} {:>7} {:>8} {:>8} {:>7} {:>10} {:>8}"
    print(line.format("suite", "end", "passed", "failed", "ignored", "build s", "run s", "processor", "memory"))
    for row in rows:
        cells = (row["name"], row["end"], row["passed"], row["failed"], row["ignored"])
        times = (f"{row['build']:.0f}", f"{row['seconds']:.0f}", f"{row['processor']:.0f}", size(row["memory"]))
        print(line.format(*cells, *times))
    print(f"compiled files: {size(size_of(work / 'target'))}")
    for good, words, _ in proofs:
        print(words)
    for row in rows:
        names = failing_tests(row["said"])
        for name in names:
            print("\n    ".join([f"{row['name']}: {name}", *reason_of(row["said"], name)]))
        if row["end"] not in ("ok", "FAILED") or (row["end"] == "FAILED" and not names):
            last = errors(row["said"]) or row["said"].splitlines()[-20:]
            print("\n".join([f"{row['name']}, its last words:", *last]))
    for good, words, why in proofs:
        if not good and why:
            print("\n".join([f"{words}:", *why]))
    kept = [{key: value for key, value in row.items() if key != "said"} for row in rows]
    result = {
        "commit": commit,
        "rust": RUST,
        "machine": machine,
        "suites": kept,
        "proofs": [{"good": good, "says": words} for good, words, _ in proofs],
    }
    (work / "out/result.json").write_text(json.dumps(result, indent=1))
    print(f"every word of it: {work / 'out'}")
    return 0 if all(row["end"] == "ok" for row in rows) and all(good for good, _, _ in proofs) else 1


def whole_memory():
    try:
        return os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    except (ValueError, OSError):
        return 0


def size_of(folder):
    return sum(path.lstat().st_blocks * 512 for path in folder.rglob("*")) if folder.exists() else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
