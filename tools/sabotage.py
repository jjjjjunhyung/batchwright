#!/usr/bin/env python3
"""Breaks the rules of docs/rules.md one after another, and checks that a test notices each time.

The files in tools/sabotage have the changes, one file for each area of the code. Each change is made in a
copy of the repository, where the test it names then has to fail. The text in `find` has to be in the file
exactly once. All those tests have to pass without a change, and every rule needs at least one change.

Usage:
    python3 tools/sabotage.py [--jobs N] [R12 R16 ...]
    python3 tools/sabotage.py --fits

With rules, only their changes are tried. Changes that need a database are left out unless the variable
with its address is set (BATCHWRIGHT_PG, BATCHWRIGHT_MYSQL, BATCHWRIGHT_MARIADB or BATCHWRIGHT_MONGODB),
and listed at the end.

All of this takes long. `--fits` tries nothing, and only checks that the texts to change and the tests are
still there.
"""

import argparse
import concurrent.futures
import contextlib
import os
import pathlib
import queue
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent
# The variable with the address of each database, and the feature for it.
DATABASES = {
    "postgres": ("BATCHWRIGHT_PG", "postgres"),
    "mysql": ("BATCHWRIGHT_MYSQL", "mysql"),
    "mariadb": ("BATCHWRIGHT_MARIADB", "mysql"),
    "mongodb": ("BATCHWRIGHT_MONGODB", "mongodb"),
}
# The files with tests that need a database, by their crates. It is this one, unless the name of a test has another one in it, as in
# `on_mariadb::r16_..`.
NEEDS = {
    "batchwright": {
        "postgres": "postgres",
        "rows": "postgres",
        "cli": "postgres",
        "crashes": "postgres",
        "ends": "postgres",
        "mysql": "mysql",
        "mysql_rows": "mysql",
        "mongodb": "mongodb",
        "documents": "mongodb",
    },
    "batchwright-guide": {
        "programs": "postgres",
        "on_postgres": "postgres",
        "on_mysql": "mysql",
        "on_mongodb": "mongodb",
    },
}
# The tests that are beside the code, and not in a file of their own.
BESIDE = {"lib": ["--lib"], "bins": ["--bins"]}
# Longer than any test takes. A change that makes one hang is noticed, too.
LIMIT = 180


def run(command, place):
    """Runs a command, and ends whatever it has started. Returns its code, or `None` if it took too long, and the output."""
    out = {"stdout": subprocess.PIPE, "stderr": subprocess.STDOUT, "text": True}
    with subprocess.Popen(command, cwd=place, start_new_session=True, **out) as child:
        try:
            output, _ = child.communicate(timeout=LIMIT)
            return child.returncode, output
        except subprocess.TimeoutExpired:
            return None, f"still running after {LIMIT} s"
        finally:
            # A test that hangs is a child of cargo, and would stay behind.
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.killpg(child.pid, signal.SIGKILL)


def features(place, crate, target, names):
    """Only what these tests need, if the crate says that of their file. Everything is built again for each change, and then
    the other databases are left out."""
    manifest = tomllib.loads((place / "crates" / crate / "Cargo.toml").read_text())
    needed = [file["required-features"] for file in manifest.get("test", []) if file["name"] == target]
    if not needed:
        return ["--all-features"]
    databases = filter(None, [database(f"{crate}::{target}::{name}") for name in names])
    return ["--features", ",".join(dict.fromkeys(needed[0] + [DATABASES[one][1] for one in databases]))]


def test(place, crate, target, names):
    """Runs these tests in a copy. Returns whether they passed, or `None` if they cannot be run, and the output."""
    which = BESIDE.get(target, ["--test", target])
    command = ["cargo", "test", "--quiet", "-p", crate, *features(place, crate, target, names), *which]
    # The build has no time limit.
    build = subprocess.run([*command, "--no-run"], cwd=place, capture_output=True, text=True)
    if build.returncode:
        return None, build.stderr
    code, output = run([*command, "--", "--exact", *names], place)
    if code is None:
        return False, output
    if not re.search(rf"^running {len(names)} tests?$", output, re.M):
        return None, f"not all of these tests are there: {', '.join(names)}\n{output}"
    return code == 0, output


def database(test):
    """The database that a test needs, if it needs one."""
    crate, target, name = test.split("::", 2)
    usual = NEEDS.get(crate, {}).get(target)
    named = usual and re.search("|".join(DATABASES), name)
    return named[0] if named else usual


def need(change):
    """The variable with the address of the database that the test needs, if it needs one."""
    needed = database(change["test"])
    return needed and DATABASES[needed][0]


def read_changes():
    """All the changes, each with the name of its area."""
    areas = sorted((ROOT / "tools/sabotage").glob("*.toml"))
    return [{**change, "area": path.stem} for path in areas for change in tomllib.loads(path.read_text())["change"]]


def misfits(changes):
    """What is wrong with the changes that do not go together with the code any more."""
    code = [path.read_text() for path in ROOT.glob("crates/*/**/*.rs")]
    functions = set(re.findall(r"\bfn (\w+)", "\n".join(code)))
    for change in changes:
        name = f"{change['area']}.toml  {change['rule']}  {change['what']}"
        path = ROOT / change["file"]
        if not path.is_file():
            yield f"{name}: there is no file {change['file']}"
            continue
        count = path.read_text().count(change["find"])
        if count != 1:
            yield f"{name}: the text to change is there {count} times"
        if change["test"].split("::")[-1] not in functions:
            yield f"{name}: there is no test {change['test']}"


def without_change(place, changes):
    """All the tests have to pass, or one that never does would look like a good one."""
    tests = {}
    for change in changes:
        crate, target, name = change["test"].split("::", 2)
        tests.setdefault((crate, target), set()).add(name)
    for (crate, target), names in tests.items():
        passed, output = test(place, crate, target, sorted(names))
        if not passed:
            sys.exit(f"the tests in {crate}::{target} do not pass without a change:\n{output[-3000:]}")


def sabotage(place, change):
    """Makes a change, runs its test and takes the change back. Returns what is wrong, if anything."""
    path = place / change["file"]
    before = path.read_text()
    if before.count(change["find"]) != 1:
        return f"the text to change is there {before.count(change['find'])} times"
    path.write_text(before.replace(change["find"], change["replace"]))
    try:
        crate, target, name = change["test"].split("::", 2)
        passed, output = test(place, crate, target, [name])
    finally:
        path.write_text(before)
    if passed is None:
        return f"cannot be tried:\n{output[-3000:]}"
    return "no test noticed" if passed else None


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("rules", nargs="*")
    parser.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 1) // 3))
    parser.add_argument("--fits", action="store_true")
    options = parser.parse_args()

    changes = read_changes()
    rules = re.findall(r"^\*\*(R\d+)\.", (ROOT / "docs/rules.md").read_text(), re.M)
    if missing := [rule for rule in rules if not any(change["rule"] == rule for change in changes)]:
        sys.exit(f"no change breaks {', '.join(missing)}")
    if unknown := ({change["rule"] for change in changes} | set(options.rules)) - set(rules):
        sys.exit(f"docs/rules.md does not have {', '.join(sorted(unknown))}")
    changes.sort(key=lambda change: rules.index(change["rule"]))
    if wrong := list(misfits(changes)):
        sys.exit("\n".join(wrong))
    if options.fits:
        print(f"all {len(changes)} changes fit")
        return
    if options.rules:
        changes = [change for change in changes if change["rule"] in options.rules]
    left_out = [change for change in changes if (name := need(change)) and name not in os.environ]
    changes = [change for change in changes if change not in left_out]

    # Each copy has a build of its own.
    os.environ.pop("CARGO_TARGET_DIR", None)
    with tempfile.TemporaryDirectory(prefix="batchwright-sabotage-") as copies:
        first = pathlib.Path(copies, "0")
        shutil.copytree(ROOT, first, ignore=shutil.ignore_patterns("target", ".git"))
        without_change(first, changes)
        places = queue.Queue()
        places.put(first)
        for number in range(1, min(options.jobs, len(changes))):
            place = pathlib.Path(copies, str(number))
            shutil.copytree(first, place)
            places.put(place)

        def try_one(change):
            place = places.get()
            try:
                return sabotage(place, change)
            finally:
                places.put(place)

        wrong = 0
        with concurrent.futures.ThreadPoolExecutor(options.jobs) as pool:
            for change, problem in zip(changes, pool.map(try_one, changes)):
                print(f"{'WRONG' if problem else 'ok   '} {change['rule']:>3}  {change['what']}  [{change['test']}]", flush=True)
                if problem:
                    wrong += 1
                    print("      " + problem.replace("\n", "\n      "), flush=True)
    for change in left_out:
        print(f"left out, needs a database: {change['rule']}  {change['what']}")
    print(f"{len(changes) - wrong} of {len(changes)} changes were noticed")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
