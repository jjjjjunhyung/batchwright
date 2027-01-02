"""The changelog and the notes of a release, in a small repository of their own.

Usage: python3 -m unittest discover tools
"""

import contextlib
import io
import pathlib
import tempfile
import unittest

import changelog
import release_notes

CHANGELOG = """\
# Changelog

Everything that changes.

## [Unreleased]

## [1.0.0] - 2027-02-01

### Added

- The first thing,
  which is a good one. It was not there in [0.1.0].

## [0.1.0] - 2027-01-01

- Something.

[Unreleased]: https://example.org/compare/v1.0.0...HEAD
[1.0.0]: https://example.org/compare/v0.1.0...v1.0.0
[0.1.0]: https://example.org/releases/tag/v0.1.0
"""
FILES = """\
### Changed

- `csv` is faster:
  - with large files, by half
    of the time;
  - with small ones.

### Added

- `lines(path)` reads a file
  line by line.
"""
STORES = """\
### Fixed

- Nothing gets lost.

### Added

- `find`.
"""


class Changelog(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = pathlib.Path(folder.name)
        self.write("CHANGELOG.md", CHANGELOG)
        self.version("1.0.0", "1.0.0")

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def version(self, ours, shown):
        """Puts a version into Cargo.toml, and one into the README."""
        self.write("Cargo.toml", f'[workspace.package]\nversion = "{ours}"\n')
        self.write("README.md", f'Use it:\n\n```toml\n[dependencies]\nbatchwright = "{shown}"\n```\n')

    def lock(self, name, ours):
        """A lock file as that of crates/batchwright-upgrade, which also has a version that is published."""
        ours = f'[[package]]\nname = "batchwright"\nversion = "{ours}"\n'
        source = 'source = "registry+https://github.com/rust-lang/crates.io-index"'
        self.write(name, f'{ours}\n[[package]]\nname = "batchwright"\nversion = "0.1.0"\n{source}\n')

    def says(self, tool, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            tool.main(["", *args], self.root)
        return out.getvalue().strip()

    def refuses(self, words, tool, *args):
        with self.assertRaises(SystemExit) as refused:
            self.says(tool, *args)
        self.assertIn(words, str(refused.exception))

    def test_the_kinds_stand_in_their_order_and_the_texts_as_they_are(self):
        self.write("changes/files.md", FILES)
        self.write("changes/stores.md", STORES)
        want = """\
### Added

- `lines(path)` reads a file
  line by line.
- `find`.

### Changed

- `csv` is faster:
  - with large files, by half
    of the time;
  - with small ones.

### Fixed

- Nothing gets lost."""
        self.assertEqual(self.says(changelog), want)

        self.says(changelog, "1.1.0", "2027-03-01")
        text = (self.root / "CHANGELOG.md").read_text(encoding="utf-8")
        self.assertIn(f"## [Unreleased]\n\n## [1.1.0] - 2027-03-01\n\n{want}\n\n## [1.0.0] - 2027-02-01\n", text)
        links = """
[Unreleased]: https://example.org/compare/v1.1.0...HEAD
[1.1.0]: https://example.org/compare/v1.0.0...v1.1.0
[1.0.0]: https://example.org/compare/v0.1.0...v1.0.0
"""
        self.assertIn(links, text)
        self.assertEqual(changelog.files(self.root), [])
        # Nothing else has changed.
        new_link = "[1.1.0]: https://example.org/compare/v1.0.0...v1.1.0\n"
        rest = text.replace(f"## [1.1.0] - 2027-03-01\n\n{want}\n\n", "").replace(new_link, "")
        self.assertEqual(rest.replace("v1.1.0...HEAD", "v1.0.0...HEAD"), CHANGELOG)

        self.version("1.1.0", "1.1.0")
        notes = self.says(release_notes, "v1.1.0")
        self.assertIn("- `lines(path)` reads a file line by line.\n- `find`.", notes)
        self.assertIn("  - with large files, by half of the time;\n  - with small ones.", notes)

    def test_a_release_can_have_a_beginning(self):
        self.write("changes/stores.md", STORES)
        self.write("changes/beginning.md", "Much is new.\n\n### Coming from 1.0.0\n\n- Look at\n  your queries.\n")
        want = """\
Much is new.

### Coming from 1.0.0

- Look at
  your queries.

### Added

- `find`.

### Fixed

- Nothing gets lost."""
        self.assertEqual(self.says(changelog), want)
        self.version("1.1.0-rc.1", "1.0.0")
        self.assertIn("- Look at your queries.\n\n### Added", self.says(release_notes, "v1.1.0-rc.1"))

        for text, words in [
            ("Much is new.\n\n### Added\n\n- One.\n", "changes/beginning.md:3: a list below ### Added"),
            ("\n", "changes/beginning.md is empty"),
            ("| A | table |\n", "takes no such line here: '| A | table |'"),
        ]:
            with self.subTest(text):
                self.write("changes/beginning.md", text)
                self.refuses(words, changelog, "1.1.0", "2027-03-01")
                self.assertEqual((self.root / "CHANGELOG.md").read_text(encoding="utf-8"), CHANGELOG)

        self.write("changes/beginning.md", "Much is new.\n")
        (self.root / "changes/stores.md").unlink()
        self.says(changelog, "1.1.0", "2027-03-01")
        text = (self.root / "CHANGELOG.md").read_text(encoding="utf-8")
        self.assertIn("## [1.1.0] - 2027-03-01\n\nMuch is new.\n\n## [1.0.0]", text)
        self.assertEqual(changelog.files(self.root), [])

    def test_nothing_is_left_out(self):
        self.write("changes/files.md", FILES)
        self.refuses("does not have what changes/ says", release_notes, "v1.0.0")
        # A pull request is no release.
        self.assertIn("The first thing, which is", self.says(release_notes))

        self.write("changes/notes.txt", "- Something else.\n")
        self.refuses("changes/notes.txt is no file of changes", changelog, "1.1.0")
        (self.root / "changes/notes.txt").unlink()
        for text, words in [
            ("- Without a heading.\n", "changes/stores.md:1: this stands below none"),
            ("### Added\n\n- One.\n\n### Removed\n\n- Two.\n", "changes/stores.md:5: the headings are"),
            ("### Added\n\n- One.\n\n### Added\n\n- Two.\n", "changes/stores.md:5: the headings are"),
            ("### Added\n\n- One.\n\n### Fixed\n", "has no list below ### Fixed"),
            ("### Added\n\nNo list.\n", "has no list below ### Added"),
            ("", "changes/stores.md is empty"),
            ("### Added\n\n- One:\n\n      code\n", "takes no such line here: '      code'"),
            ("### Added\n\n- One:\n\n    code\n", "takes no such line here: '    code'"),
            ("### Added\n\n- One:\n\n  - and far below it\n", "takes no such line here: '  - and far"),
            ("### Added\n\n- One:\n  - two\n  three\n", "takes no such line here: '  three'"),
        ]:
            with self.subTest(text):
                self.write("changes/stores.md", text)
                # Also in a pull request, so that it does not wait for the release.
                for tool in [changelog, release_notes]:
                    self.refuses(words, tool)
                self.assertEqual((self.root / "CHANGELOG.md").read_text(encoding="utf-8"), CHANGELOG)

    def test_a_section_is_made_once(self):
        self.refuses("there is nothing in changes/", changelog, "1.1.0")
        self.write("changes/files.md", FILES)
        self.refuses("a section for 1.0.0 already", changelog, "1.0.0")
        self.refuses("1.1.0-rc.1 gets no section", changelog, "1.1.0-rc.1")
        self.write("CHANGELOG.md", CHANGELOG.replace("## [Unreleased]\n", "## [Unreleased]\n\n- Something.\n"))
        self.refuses("has changes below Unreleased", changelog, "1.1.0")
        self.assertEqual(len(changelog.files(self.root)), 1)

    def test_a_candidate_says_what_has_changed_and_the_readme_shows_the_version_before(self):
        self.write("changes/files.md", FILES)
        self.version("1.1.0-rc.1", "1.0.0")
        notes = self.says(release_notes, "v1.1.0-rc.1")
        self.assertTrue(notes.startswith("### Added\n\n- `lines(path)` reads a file line by line."), notes)
        self.version("1.1.0-rc.1", "1.1.0-rc.1")
        self.refuses("the newest version in CHANGELOG.md is 1.0.0", release_notes, "v1.1.0-rc.1")
        self.version("1.1.0-rc.1", "1.0.0")
        (self.root / "changes/files.md").unlink()
        self.refuses("changes/ says nothing about 1.1.0-rc.1", release_notes, "v1.1.0-rc.1")

    def test_the_highest_version_is_the_newest(self):
        self.assertEqual(changelog.newest(["Unreleased", "1.9.3", "1.10.0", "2.0.0-rc.1", "0.1.0"]), "1.10.0")

    def test_a_release_has_its_own_tag_and_is_shown(self):
        self.assertIn("It was not there in [0.1.0].\n\n[0.1.0]: https://", self.says(release_notes, "v1.0.0"))
        self.refuses("the tag is v1.0.1", release_notes, "v1.0.1")
        self.version("1.0.0", "0.1.0")
        self.refuses("README.md shows 0.1.0 as the dependency, and the version in Cargo.toml is 1.0.0", release_notes)
        self.version("1.0.1", "1.0.1")
        self.refuses("CHANGELOG.md says nothing about 1.0.1", release_notes)


    def test_every_lock_file_has_the_version(self):
        names = ["Cargo.lock", "examples/Cargo.lock", "crates/batchwright-upgrade/Cargo.lock"]
        for name in names:
            self.lock(name, "1.0.0")
        self.says(release_notes, "v1.0.0")
        for name in names:
            with self.subTest(name):
                self.lock(name, "0.9.0")
                # Also in a pull request, because that is where the version changes.
                self.refuses(f"{name} has 0.9.0, and Cargo.toml 1.0.0. `cargo update --workspace`", release_notes)
                self.lock(name, "1.0.0")


if __name__ == "__main__":
    unittest.main()
