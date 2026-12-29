#!/usr/bin/env python3
"""Prints what CHANGELOG.md says about the version in Cargo.toml.

.github/workflows/release.yml makes it the text of the GitHub release. GitHub shows every line break of such
a text, so each paragraph is put on one line.

Usage:
    python3 tools/release_notes.py [tag]

It fails if the changelog has no dated section for the version, or if the README does not show the version as the
dependency. Given the tag of a release, it also fails if that is not the tag of the version, and if the changelog
still lists unreleased changes.

And it fails at a line of any kind but these, such as one of a code block or a table, since putting such lines
together could change what they mean:

    ## [Unreleased]
    ## [0.0.2] - 2026-12-31
    ### Added
    - An item, which goes on
      two spaces in.
    Other text.
    [0.0.2]: https://...      for each section, at the end of the file
"""

import datetime
import pathlib
import re
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent
SECTION = re.compile(r"## \[(?:(Unreleased)\]|(\d[^\]\s]*)\] - (\d{4}-\d\d-\d\d))")
LINK = re.compile(r"\[([^\]\s]+)\]: https://\S+")
# How text begins that is nothing else to Markdown: not with "1. ", "```" or "|".
TEXT = r"(?:[A-Za-z(\"']|[^\x00-\x7f\s]|`(?!``)|\*\*[\w`]|\[[^\]\\]+\](?!:)|\d+(?!\d|[.)](?:\s|$)))"
# Spaces or a backslash at the end would ask for a line break.
LINE = re.compile(rf"(# |### |- |  |){TEXT}.*(?<![\s\\])")


def read(changelog):
    """The text about each version, with each paragraph on one line, and the links."""
    sections = {}
    links = {}
    lines = []
    # What the next line starts with if it goes on with the paragraph.
    goes_on = None
    for number, line in enumerate(changelog.split("\n"), 1):
        link = LINK.fullmatch(line)
        # Nothing but links comes after the first one.
        section = not links and SECTION.fullmatch(line)
        name = section and (section[1] or section[2])
        plain = not links and LINE.fullmatch(line)
        start = plain and plain[1]
        if not line.strip(" \t"):
            lines.append("")
            goes_on = None
        elif link and link[1] in sections.keys() - links.keys() and goes_on is None:
            links[link[1]] = line
        elif section and name not in sections:
            if section[3]:
                # Fails if there is no such day.
                datetime.date.fromisoformat(section[3])
            lines = sections[name] = []
            goes_on = None
        elif plain and start == goes_on:
            lines[-1] += " " + line[len(start) :]
        elif plain and (goes_on is None or start not in ("", "  ")):
            lines.append(line)
            goes_on = {"- ": "  ", "  ": "  ", "": ""}.get(start)
        else:
            raise SystemExit(f"CHANGELOG.md:{number}: tools/release_notes.py takes no such line here: {line!r}")
    for name in sections:
        if name not in links:
            raise SystemExit(f"CHANGELOG.md has no link for [{name}] at its end")
    return {name: "\n".join(lines).strip() for name, lines in sections.items()}, links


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


def main(argv):
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    version = manifest["workspace"]["package"]["version"]
    shown = shown_in((ROOT / "README.md").read_text(encoding="utf-8"))
    if shown != {version}:
        shown = " and ".join(sorted(shown)) or "nothing"
        raise SystemExit(f"README.md shows {shown} as the dependency, and the version in Cargo.toml is {version}")
    texts, links = read((ROOT / "CHANGELOG.md").read_text(encoding="utf-8"))
    text = texts.get(version, "")
    # Headings alone say nothing.
    if not re.search(r"^\s*[^#\s]", text, re.MULTILINE):
        raise SystemExit(f"CHANGELOG.md says nothing about {version}")
    if len(argv) > 1:
        if argv[1] != f"v{version}":
            raise SystemExit(f"the tag is {argv[1]}, and the version in Cargo.toml {version}")
        if texts.get("Unreleased"):
            raise SystemExit("CHANGELOG.md still lists unreleased changes")
    print(with_targets(text, links))


if __name__ == "__main__":
    main(sys.argv)
