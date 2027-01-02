#!/usr/bin/env python3
"""Compares everything public in the crate with the last published version.

Usage:
    python3 tools/public_functions.py

What may have changed follows from the two versions, the published one and the one in Cargo.toml:
- Until 1.0.0 is out everything may change. So this only shows what does.
- After that a program goes on to compile with every later 1.x. If something public is missing or has become another one,
  this fails, whatever the version in Cargo.toml is going to be. Only 2.0.0 may do that.
- A version with a new third number, such as 1.1.1 after 1.1.0, does not even have something new.

If a version is published already, Cargo.toml still has it until the next one is made ready. Then something new may come.

Two comparisons are made:
1. cargo-semver-checks knows more than 200 ways to break a program: a function, a feature or a trait that is gone, one more
   variant where a program has named all of them. But it does not look at types. It says nothing if a function takes a
   `u64` in place of a `Duration`.
2. So rustdoc writes down both versions, and the types of each function, field and constant have to be the same, and every
   trait has to be there that was. What only has another name, such as a parameter, counts as the same.

What the documentation does not show is not compared, and neither is the guide (docs/stability.md).

A change that the second one finds can be a good one, such as `impl Into<String>` in place of `&str`. Then say so in
tools/public_functions.toml, with the reason why every program goes on to compile:

    "batchwright::Job::lease" = "it also takes what turns into a Duration"

These lines go away when the next version is out.
"""

import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import tomllib
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
# The crates that are published, one line for each version.
INDEX = "https://index.crates.io/ba/tc/batchwright"
# What cargo-semver-checks ends with if something does not go together with the kind of release.
TOO_MUCH = 100
# The guide is only there for rustdoc, and not with this (crates/batchwright/src/lib.rs).
WITHOUT_GUIDE = "--cfg without_guide"
# The form in which rustdoc writes down what it knows, which is not stable. This is that of Rust 1.100, as in ci.yml. With another Rust
# run tools/test_public_functions.py with its number here, and look whether it still passes.
FORM = 61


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
    """All versions on crates.io that were not taken back, with the names of their features."""
    request = urllib.request.Request(INDEX, headers={"User-Agent": "cargo-index/1.0"})
    with urllib.request.urlopen(request, timeout=60) as answer:
        versions = [json.loads(line) for line in answer.read().decode().splitlines()]
    return {
        version["vers"]: sorted({*version["features"], *(version.get("features2") or {})})
        for version in versions
        if not version["yanked"]
    }


def documentation(folder, *features):
    """What rustdoc says about the crate, as it is known to the package in this folder."""
    metadata = ["cargo", "metadata", "--no-deps", "--format-version=1"]
    target = json.loads(subprocess.run(metadata, cwd=ROOT, stdout=subprocess.PIPE, check=True).stdout)["target_directory"]
    # With the same flags cargo would do nothing the next time, and the file would still be that of the other version.
    flags = f"{WITHOUT_GUIDE} --cfg asked_{time.time_ns()} -Z unstable-options --output-format json --cap-lints allow"
    # This is not stable, and the compiler only does it if somebody knows that.
    env = {**os.environ, "RUSTDOCFLAGS": flags, "RUSTC_BOOTSTRAP": "1", "CARGO_TARGET_DIR": target}
    command = ["cargo", "doc", "--quiet", "--no-deps", "--lib", "--package=batchwright", *features]
    subprocess.run(command, cwd=folder, env=env, check=True)
    written = json.loads(pathlib.Path(target, "doc/batchwright.json").read_text(encoding="utf-8"))
    if written["format_version"] != FORM:
        sys.exit(f"this Rust writes the form {written['format_version']}, and {FORM} is known. See FORM in this file")
    return written


def documentation_of(version, features):
    """The same for a published version, through a package that does nothing but need it."""
    folder = ROOT / "target/public-functions"
    (folder / "src").mkdir(parents=True, exist_ok=True)
    (folder / "src/lib.rs").write_text("", encoding="utf-8")
    needs = f'batchwright = {{ version = "={version}", features = {json.dumps(features)} }}'
    package = '[package]\nname = "needs-it"\nversion = "0.0.0"\nedition = "2024"\n\n[workspace]\n\n[dependencies]\n'
    (folder / "Cargo.toml").write_text(f"{package}{needs}\n", encoding="utf-8")
    # With the same versions of everything else, as far as that is possible.
    shutil.copy(ROOT / "Cargo.lock", folder)
    return documentation(folder)


def plain(value, paths):
    """A piece of what rustdoc writes about types, without what says nothing to a program: the numbers of items, the names of
    parameters, and in which module a type stands."""
    if isinstance(value, list):
        return [plain(one, paths) for one in value]
    if not isinstance(value, dict):
        return value
    value = dict(value)
    if "path" in value and "id" in value:
        known = paths.get(str(value.pop("id")), {}).get("path") or ["", *value["path"].split("::")]
        value["path"] = f"{known[0]}::{known[-1]}"
    if "inputs" in value and "is_c_variadic" in value:
        value["inputs"] = [[name if name == "self" else "", kind] for name, kind in value["inputs"]]
    return {key: plain(one, paths) for key, one in value.items()}


def shown(documentation):
    """All that the documentation shows: pairs of a path and of what a program has to know of it, and where each stands."""
    index, paths = documentation["index"], documentation["paths"]
    found = {}

    def note(path, item, *what):
        found[path, json.dumps(plain(list(what), paths), sort_keys=True)] = item["span"]

    def each(ids):
        """Those of these items that are shown."""
        return [index[str(one)] for one in ids if str(one) in index]

    def types(items):
        return [[item["name"], item["inner"]["struct_field"]] for item in items]

    def add(path, item, *around):
        """`around` is what goes for an item together with others, such as the `impl` in which a function stands."""
        [(kind, its)] = item["inner"].items()
        if kind == "module":
            for one in each(its["items"]):
                add(f"{path}::{one['name']}", one)
        elif kind == "use":
            path = f"{path.rpartition('::')[0]}::{its['name']}"
            note(path, item, its["source"]) if str(its["id"]) not in index else add(path, index[str(its["id"])])
        elif kind == "function":
            note(path, item, its["sig"], its["generics"], its["header"], *around)
        elif kind == "struct":
            note(path, item, kind, its["generics"])
            fields = its["kind"].get("plain", {}).get("fields", []) if isinstance(its["kind"], dict) else []
            for one in each(fields):
                note(f"{path}.{one['name']}", one, one["inner"])
            look_into(path, its["impls"])
        elif kind == "enum":
            note(path, item, kind, its["generics"])
            for one in each(its["variants"]):
                its_kind = one["inner"]["variant"]["kind"]
                inside = its_kind if isinstance(its_kind, str) else next(iter(its_kind.values()))
                fields = inside["fields"] if isinstance(inside, dict) else [] if isinstance(inside, str) else inside
                note(f"{path}::{one['name']}", one, types(each(fields)))
            look_into(path, its["impls"])
        elif kind == "trait":
            parts = each(its["items"])
            # Whoever has a type with this trait has to write these, so another one breaks that.
            needed = sorted(one["name"] for one in parts if needs_a_body(one))
            note(path, item, kind, its["generics"], its["bounds"], needed)
            for one in parts:
                add(f"{path}::{one['name']}", one)
        else:
            # A constant, or another name for a type.
            note(path, item, kind, {key: one for key, one in its.items() if key in ("type", "generics")})

    def needs_a_body(item):
        [(kind, its)] = item["inner"].items()
        return not (its["has_body"] if kind == "function" else its.get("type") or its.get("default"))

    def look_into(path, impls):
        for item in each(impls):
            its = item["inner"]["impl"]
            # What rustc finds out by itself belongs to cargo-semver-checks, and the last one comes with `PartialEq`.
            comes_along = its["trait"] and its["trait"]["path"].endswith("StructuralPartialEq")
            if its["is_synthetic"] or its["blanket_impl"] or comes_along:
                continue
            for one in each(its["items"]):
                if its["trait"] is None:
                    add(f"{path}::{one['name']}", one, its["for"], its["generics"])
            if its["trait"]:
                name = its["trait"]["path"].split("::")[-1]
                given = [[one["name"], one["inner"]] for one in each(its["items"]) if "assoc_type" in one["inner"]]
                note(f"{path}: {name}", item, its["trait"], its["for"], its["generics"], given)

    root = index[str(documentation["root"])]
    add(root["name"], root)
    return found


def source(span):
    """The line of the code, without its body."""
    path = ROOT / span["filename"]
    if not path.is_file():
        return f"{span['filename']}:{span['begin'][0]}"
    lines = path.read_text(encoding="utf-8").splitlines()[span["begin"][0] - 1 : span["end"][0]]
    return re.split(r" \{$| \{ |;$", " ".join(line.strip() for line in lines[:12]), maxsplit=1)[0]


def differences(before, now, something_new_may_come=True):
    """What is not as it was, by its path, in words."""
    paths_before, paths_now = {path for path, _ in before}, {path for path, _ in now}
    found = {}
    for path in sorted({path for path, _ in before.keys() - now.keys()}):
        if path not in paths_now:
            # All that a type had went away with it.
            if not any(path.startswith((f"{one}::", f"{one}.", f"{one}: ")) for one in paths_before - paths_now):
                found[path] = "\n      it is gone"
            continue
        was = [source(span) for (name, text), span in before.items() if name == path and (name, text) not in now]
        new = [source(span) for (name, text), span in now.items() if name == path and (name, text) not in before]
        found[path] = "".join(f"\n      it was {one}" for one in was) + "".join(f"\n      it is  {one}" for one in new)
        if was == new:
            found[path] += "\n      a type behind one of these names is another one, or a trait needs other functions"
    if not something_new_may_come:
        found |= dict.fromkeys(sorted(paths_now - paths_before), "\n      it is new")
    return found


def main():
    ours = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]["package"]["version"]
    versions = published()
    last = last_before(ours, versions)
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
    env = {**os.environ, "RUSTDOCFLAGS": WITHOUT_GUIDE}
    code = subprocess.run(["cargo", "semver-checks", "-p", "batchwright", *wanted], cwd=ROOT, env=env).returncode
    if code not in (0, TOO_MUCH):
        sys.exit(code)

    before, now = shown(documentation_of(last, versions[last])), shown(documentation(ROOT, "--all-features"))
    others = differences(before, now, kind != "patch")
    path = ROOT / "tools/public_functions.toml"
    good = tomllib.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}
    for name, why in others.items():
        print(f"{'good ' if name in good else 'OTHER'} {name}{why}")
        if name in good:
            print(f"      but {good[name]}")
    for name in good.keys() - others.keys():
        print(f"tools/public_functions.toml has {name}, which is as it was in {last}. That line can go away")
    print(f"{len(before)} public items of {last} were compared, and {len(others)} are not as they were")
    if code or others.keys() - good.keys() or good.keys() - others.keys():
        if kind != "major":
            sys.exit("A program that works with the published version may not compile any more. See the top of this file")
        print(f"From {last} to {ours} everything may change, so this is no mistake. The changelog has to say it")


if __name__ == "__main__":
    main()
