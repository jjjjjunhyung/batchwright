#!/usr/bin/env python3
"""Prints the notes for a release of the version in Cargo.toml: its section in CHANGELOG.md.

.github/workflows/release.yml makes it the text of the GitHub release. GitHub shows every line break of such
a text, so each paragraph is put on one line.

Usage:
    python3 tools/release_notes.py [tag]

It fails if the changelog has no dated section for the version, if the README does not show the version as the
dependency, if a lock file still has another version, and if changes/ has something that tools/changelog.py cannot make a
part of the next section. Given the tag of a release, it also fails if that is not the tag of the version, and if there
are changes that this section does not have, in the changelog or in changes/.

A version with a hyphen, such as 1.1.0-rc.1, is a candidate for those who want to try it. It has no section: the files in
changes/ are for 1.1.0, and its notes are all that they say. And the README goes on showing the version that everybody
else uses, which is the newest one in the changelog.
"""

import pathlib
import re
import sys
import tomllib

import changelog

ROOT = pathlib.Path(__file__).resolve().parent.parent


def with_targets(text, links):
    """The text, and the links of the versions that it names as [0.0.2]."""
    targets = [
        line for name, line in links.items() if re.search(rf"\[\s*{re.escape(name)}\s*\]", text, re.IGNORECASE)
    ]
    return "\n".join([text, "", *targets]).strip()


def shown_in(readme):
    """The versions of the crate that the `toml` blocks of the README depend on."""
    versions = set()
    for block in re.findall(r"^```toml *\n(.*?)^```", readme, re.MULTILINE | re.DOTALL):
        used = tomllib.loads(block).get("dependencies", {}).get("batchwright")
        if used:
            versions.add(used if isinstance(used, str) else used.get("version", "no version"))
    return versions


def locked(root):
    """The version of the crate in the lock file of each workspace. cargo only looks at the one of the workspace it works in."""
    for path in [*root.glob("Cargo.lock"), *root.glob("*/Cargo.lock"), *root.glob("crates/*/Cargo.lock")]:
        for package in tomllib.loads(path.read_text(encoding="utf-8"))["package"]:
            # One with a source is published, and crates/batchwright-upgrade has both.
            if package["name"] == "batchwright" and "source" not in package:
                yield path.relative_to(root), package["version"]


def main(argv, root=ROOT):
    manifest = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    version = manifest["workspace"]["package"]["version"]
    texts, links = changelog.read((root / "CHANGELOG.md").read_text(encoding="utf-8"))
    changes = changelog.together(root)
    is_candidate = "-" in version
    wanted = changelog.newest(texts) if is_candidate else version
    shown = shown_in((root / "README.md").read_text(encoding="utf-8"))
    if shown != {wanted}:
        shown = " and ".join(sorted(shown)) or "nothing"
        why = "the newest version in CHANGELOG.md" if is_candidate else "the version in Cargo.toml"
        raise SystemExit(f"README.md shows {shown} as the dependency, and {why} is {wanted}")
    for path, other in locked(root):
        if other != version:
            why = f"{path} has {other}, and Cargo.toml {version}"
            raise SystemExit(f"{why}. `cargo update --workspace` in the folder of that file repairs it")
    text = changelog.on_one_line(changes, "changes/") if is_candidate else texts.get(version, "")
    # Headings alone say nothing.
    if not re.search(r"^\s*[^#\s]", text, re.MULTILINE):
        raise SystemExit(f"{'changes/' if is_candidate else 'CHANGELOG.md'} says nothing about {version}")
    if len(argv) > 1:
        if argv[1] != f"v{version}":
            raise SystemExit(f"the tag is {argv[1]}, and the version in Cargo.toml {version}")
        if texts.get("Unreleased"):
            raise SystemExit("CHANGELOG.md still lists unreleased changes")
        if changes and not is_candidate:
            how = "tools/changelog.py makes a section of it. If there is one already, write it in there and remove the file"
            raise SystemExit(f"CHANGELOG.md does not have what changes/ says. {how}")
    print(with_targets(text, links))


if __name__ == "__main__":
    main(sys.argv)
