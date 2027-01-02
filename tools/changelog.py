#!/usr/bin/env python3
"""Puts the texts of the folder changes/ together, and makes them a section of CHANGELOG.md.

Whoever changes something that a user notices says so in a file of this folder, so that no two of them have to touch the
same lines. A file has a list below one or more of these headings, and nothing else:

    ### Added
    ### Changed
    ### Fixed

Only `beginning.md` is no list. What it says stands in front of all of them, for a release with more in it than anybody reads: what
is new in a few lines, and what to do about it.

Usage:
    python3 tools/changelog.py                 prints all of it, as it will be in the changelog
    python3 tools/changelog.py 1.1.0 [date]    makes it the section of this version, and removes the files

What belongs to the same heading stands together, in the order of the names of the files. The texts stay as they are, to
the letter. It fails if there is anything in the folder that would be left out.

A candidate such as 1.1.0-rc.1 gets no section. The files stay where they are for 1.1.0, and tools/release_notes.py makes
the text of its release from them.

It also fails at a line of any kind but these, such as one of a code block or a table. The text of a release has each
paragraph on one line, and putting such lines together could change what they mean:

    ## [Unreleased]
    ## [0.0.2] - 2026-12-31
    ### Added
    - An item, which goes on
      two spaces in.
      - One below it, which goes on
        four spaces in.
    Other text.
    [0.0.2]: https://...      for each section, at the end of the file
"""

import datetime
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
KINDS = ["Added", "Changed", "Fixed"]
BEGINNING = "beginning.md"
SECTION = re.compile(r"## \[(?:(Unreleased)\]|(\d[^\]\s]*)\] - (\d{4}-\d\d-\d\d))")
LINK = re.compile(r"\[([^\]\s]+)\]: https://\S+")
# How text begins that is nothing else to Markdown: not with "1. ", "```" or "|".
TEXT = r"(?:[A-Za-z(\"']|[^\x00-\x7f\s]|`(?!``)|\*\*[\w`]|\[[^\]\\]+\](?!:)|\d+(?!\d|[.)](?:\s|$)))"
# Spaces or a backslash at the end would ask for a line break.
LINE = re.compile(rf"(# |### |- |  - |    |  |){TEXT}.*(?<![\s\\])")
# What the next line starts with if it goes on with the paragraph of one that starts like this.
GOES_ON = {"- ": "  ", "  - ": "    ", "    ": "    ", "  ": "  ", "": ""}
# What goes on in front of a new paragraph that starts like this. An item further in needs one above it. Four spaces never
# begin a paragraph, because that would be code.
AFTER = {"": [None], "  ": [None], "  - ": ["  ", "    "], "    ": []}


def read(changelog, name="CHANGELOG.md"):
    """The text about each version, with each paragraph on one line, and the links."""
    sections = {}
    links = {}
    lines = []
    goes_on = None
    for number, line in enumerate(changelog.split("\n"), 1):
        link = LINK.fullmatch(line)
        # Nothing but links comes after the first one.
        section = not links and SECTION.fullmatch(line)
        version = section and (section[1] or section[2])
        plain = not links and LINE.fullmatch(line)
        start = plain and plain[1]
        if not line.strip(" \t"):
            lines.append("")
            goes_on = None
        elif link and link[1] in sections.keys() - links.keys() and goes_on is None:
            links[link[1]] = line
        elif section and version not in sections:
            if section[3]:
                # Fails if there is no such day.
                datetime.date.fromisoformat(section[3])
            lines = sections[version] = []
            goes_on = None
        elif plain and start == goes_on:
            lines[-1] += " " + line[len(start) :]
        elif plain and goes_on in AFTER.get(start, [goes_on]):
            lines.append(line)
            goes_on = GOES_ON.get(start)
        else:
            raise SystemExit(f"{name}:{number}: tools/changelog.py takes no such line here: {line!r}")
    for version in sections:
        if version not in links:
            raise SystemExit(f"{name} has no link for [{version}] at its end")
    return {version: "\n".join(lines).strip() for version, lines in sections.items()}, links


def on_one_line(text, name):
    """A text without a section, such as one from changes/, with each paragraph on one line."""
    return read(f"## [Unreleased]\n{text}\n\n[Unreleased]: https://none", name)[0]["Unreleased"]


def newest(versions):
    """The highest of them that is no candidate."""
    numbers = [[int(number) for number in version.split(".")] for version in versions if re.fullmatch(r"[\d.]+", version)]
    return ".".join(map(str, max(numbers))) if numbers else None


def files(root=ROOT):
    """Everything in the folder, which is not there if nothing has changed."""
    folder = root / "changes"
    return sorted(folder.iterdir()) if folder.is_dir() else []


def lists_in(path):
    """The list below each heading of a file, as it stands there."""
    name = f"changes/{path.name}"
    if path.suffix != ".md":
        raise SystemExit(f"{name} is no file of changes, and would be left out")
    lists = {}
    lines = None
    for number, line in enumerate(path.read_text(encoding="utf-8").split("\n"), 1):
        if line.startswith("#"):
            kind = line.removeprefix("### ")
            if kind not in KINDS or kind in lists:
                raise SystemExit(f"{name}:{number}: the headings are ### {', ### '.join(KINDS)}, each of them once")
            lines = lists[kind] = []
        elif lines is not None:
            lines.append(line)
        elif line.strip():
            raise SystemExit(f"{name}:{number}: this stands below none of the headings ### {', ### '.join(KINDS)}")
    lists = {kind: "\n".join(lines).strip("\n") for kind, lines in lists.items()}
    for kind, text in lists.items():
        if not text.startswith("- "):
            raise SystemExit(f"{name} has no list below ### {kind}")
    if not lists:
        raise SystemExit(f"{name} is empty")
    return lists


def beginning(path):
    """The text that comes before the lists. It can have headings of its own, but not those of the lists."""
    name = f"changes/{path.name}"
    text = path.read_text(encoding="utf-8").strip("\n")
    if not text.strip():
        raise SystemExit(f"{name} is empty")
    for number, line in enumerate(text.split("\n"), 1):
        if line.startswith("#") and line.strip("# ") in KINDS:
            raise SystemExit(f"{name}:{number}: a list below {line} belongs into a file of its own")
    return text


def together(root=ROOT):
    """The beginning, and all the texts below their headings. Nothing if nothing has changed."""
    paths = {path.name: path for path in files(root)}
    first = paths.pop(BEGINNING, None)
    all_lists = [lists_in(path) for path in paths.values()]
    parts = [beginning(first)] if first else []
    for kind in KINDS:
        if texts := [lists[kind] for lists in all_lists if kind in lists]:
            parts += [f"### {kind}", "\n".join(texts)]
    text = "\n\n".join(parts)
    # It fails if the changelog cannot take all of it.
    on_one_line(text, "changes/, put together,")
    return text


def with_section(changelog, version, date, text):
    """The changelog with this text as its newest section, and with a link to what has changed."""
    sections, links = read(changelog)
    if version in sections:
        raise SystemExit(f"CHANGELOG.md has a section for {version} already")
    if sections.get("Unreleased"):
        raise SystemExit("CHANGELOG.md has changes below Unreleased. They belong into a file in changes/")
    link = re.fullmatch(r"(\[Unreleased\]: \S+/compare/)(v\S+)\.\.\.HEAD", links.get("Unreleased", ""))
    if not link:
        raise SystemExit("CHANGELOG.md has no link at its end that compares the last version with HEAD")
    compare, last = link.groups()
    changelog = changelog.replace("## [Unreleased]\n", f"## [Unreleased]\n\n## [{version}] - {date}\n\n{text}\n", 1)
    section_link = compare.replace("Unreleased", version) + f"{last}...v{version}"
    changelog = changelog.replace(link[0], f"{compare}v{version}...HEAD\n{section_link}")
    # It fails if a release could not use it.
    read(changelog)
    return changelog


def main(argv, root=ROOT):
    text = together(root)
    if len(argv) < 2:
        print(text)
        return
    version, date = argv[1], argv[2] if len(argv) > 2 else datetime.date.today().isoformat()
    if not re.fullmatch(r"\d+\.\d+\.\d+", version):
        raise SystemExit(f"{version} gets no section, only a version such as 1.1.0 does")
    if not text:
        raise SystemExit("there is nothing in changes/")
    path = root / "CHANGELOG.md"
    path.write_text(with_section(path.read_text(encoding="utf-8"), version, date, text), encoding="utf-8")
    for file in files(root):
        file.unlink()
    print(f"CHANGELOG.md has a section for {version} now, and the files in changes/ are gone")


if __name__ == "__main__":
    main(sys.argv)
