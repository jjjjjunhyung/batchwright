#!/usr/bin/env python3
"""Compares the public functions of the crate with those of the last published version, through cargo-semver-checks.

Usage:
    python3 tools/public_functions.py

What may have changed follows from the two versions, the published one and the one in Cargo.toml:
- Until 1.0.0 is out everything may change. So this only shows what does.
- After that a program goes on to compile with every later 1.x. If something public is missing or has become another one,
  this fails, whatever the version in Cargo.toml is going to be. Only 2.0.0 may do that.
- A version with a new third number, such as 1.1.1 after 1.1.0, does not even have something new.

If a version is published already, Cargo.toml still has it until the next one is made ready. Then something new may come.

cargo-semver-checks does not see everything. It passes over a trait whose functions return a type with a name of its
own, such as `Fut`, if one of them is new and has no body.
"""

import json
import pathlib
import re
import subprocess
import sys
import tomllib
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
# The crates that are published, one line for each version.
INDEX = "https://index.crates.io/ba/tc/batchwright"
# What cargo-semver-checks ends with if something does not go together with the kind of release.
TOO_MUCH = 100


def numbers(version):
    """The three numbers of a version. A candidate such as 1.1.0-rc.1 counts as the version it is for."""
    return tuple(int(number) for number in re.split(r"[-+]", version)[0].split("."))


def last_before(ours, published):
    """The highest published version that is not above ours, without candidates."""
    before = [version for version in published if "-" not in version and numbers(version) <= numbers(ours)]
    return max(before, key=numbers, default=None)


def allowed(last, ours):
    """What may change from one version to the other, in the words of cargo-semver-checks."""
    last, ours = numbers(last), numbers(ours)
    if last[0] == 0 or ours[0] > last[0]:
        return "major"
    return "patch" if ours[:2] == last[:2] and ours > last else "minor"


def published():
    """All versions on crates.io that were not taken back."""
    request = urllib.request.Request(INDEX, headers={"User-Agent": "cargo-index/1.0"})
    with urllib.request.urlopen(request, timeout=60) as answer:
        versions = [json.loads(line) for line in answer.read().decode().splitlines()]
    return [version["vers"] for version in versions if not version["yanked"]]


def main():
    ours = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["package"]["version"]
    last = last_before(ours, published())
    if last is None:
        sys.exit(f"no version up to {ours} is published")
    kind = allowed(last, ours)
    says = {
        "major": "everything may change, and this only shows what does",
        "minor": "something new may come, and nothing else may change",
        "patch": "nothing public may change",
    }
    print(f"From {last}, which is published, to {ours} in Cargo.toml: {says[kind]}", flush=True)
    # Asked for a `major` release it would look at nothing.
    wanted = ["--baseline-version", last, "--release-type", "minor" if kind == "major" else kind]
    code = subprocess.run(["cargo", "semver-checks", "-p", "batchwright", *wanted], cwd=ROOT).returncode
    if kind == "major" and code == TOO_MUCH:
        print(f"From {last} to {ours} everything may change, so this is no mistake. The changelog has to say it")
        code = 0
    sys.exit(code)


if __name__ == "__main__":
    main()
