"""Whether what the documents say about the repository is so: the links, the numbers and the versions.

What the engine does is in tests of the engine, and the examples are run by crates/batchwright-guide. This is about everything that a
document says in passing, and that nobody thinks of who changes something else.
"""

import pathlib
import re
import tomllib
import unittest

import sabotage

ROOT = pathlib.Path(__file__).resolve().parent.parent
CRATE = ROOT / "crates/batchwright"
GUIDE = CRATE / "src/guide"
OURS = "https://github.com/jjjjjunhyung/batchwright"
# What readers see of the guide on docs.rs.
ON_DOCS_RS = "https://docs.rs/batchwright/latest/batchwright/guide/"


def read(path):
    return path.read_text(encoding="utf-8")


def pages():
    """Every page that somebody reads on GitHub, and the documentation in the code."""
    folders = [ROOT, ROOT / "docs", ROOT / "changes", ROOT / "examples", GUIDE, CRATE / "src/testing"]
    texts = {path: read(path) for folder in folders if folder.is_dir() for path in sorted(folder.glob("*.md"))}
    for path in sorted((CRATE / "src").rglob("*.rs")):
        lines = re.findall(r"^\s*//[/!] ?(.*)$", read(path), re.MULTILINE)
        texts[path] = "\n".join(lines)
    return texts


def without_code(text):
    return re.sub(r"^ *```.*?^ *```", "", text, flags=re.MULTILINE | re.DOTALL)


def anchors(text):
    """What a link can lead to behind a `#`: each heading, as GitHub and rustdoc write it."""
    headings = re.findall(r"^#+ (.+)$", without_code(text), re.MULTILINE)
    return {re.sub(r"[^\w\- ]", "", heading.lower()).strip().replace(" ", "-") for heading in headings}


def one(pattern, text):
    """The only thing that this stands for, however often it is there."""
    found = set(re.findall(pattern, text))
    assert len(found) == 1, f"{pattern}: {found}"
    return found.pop()


class Documents(unittest.TestCase):
    def setUp(self):
        self.pages = pages()

    def test_every_link_leads_somewhere(self):
        for path, text in self.pages.items():
            text = without_code(text)
            links = re.findall(r"\]\(([^)\s]+)\)", text) + re.findall(r"^\[[^\]]+\]: (\S+)", text, re.MULTILINE)
            links += re.findall(r"<(https://[^>\s]+)>", text)
            for link in links:
                with self.subTest(page=str(path.relative_to(ROOT)), link=link):
                    self.follow(path, link)

    def follow(self, path, link):
        link, _, anchor = link.partition("#")
        file = None
        if link.startswith(ON_DOCS_RS):
            chapter = link.removeprefix(ON_DOCS_RS).removesuffix("/index.html").strip("/")
            file = GUIDE / f"{chapter}.md" if chapter else CRATE / "src/guide.rs"
        elif link.startswith(OURS):
            there = re.fullmatch(r"/(?:blob|tree)/main/(.+)", link.removeprefix(OURS))
            # Everything else is a page of GitHub itself, such as the one for a new issue.
            if not there:
                return
            file = ROOT / there[1]
        elif chapter := re.fullmatch(r"(?:crate::)?guide::(\w+)", link):
            file = GUIDE / f"{chapter[1]}.md"
        elif not link:
            file = path
        elif "::" in link or "://" in link or path.suffix == ".rs" or path.parent == GUIDE:
            # rustdoc looks at the names of functions, and nobody can look at the pages of others here.
            return
        else:
            file = (path.parent / link).resolve()
        self.assertTrue(file.exists(), f"there is no {file}")
        if anchor and file.suffix == ".md":
            self.assertIn(anchor, anchors(read(file)))

    def test_every_rule_that_is_named_is_there(self):
        rules = re.findall(r"^\*\*R(\d+)\.", read(ROOT / "docs/rules.md"), re.MULTILINE)
        numbers = sorted(map(int, rules))
        self.assertEqual(numbers, list(range(1, len(numbers) + 1)), "a number is missing or there twice")
        for path, text in self.pages.items():
            for rule in re.findall(r"\bR(\d+)\b", without_code(text)):
                self.assertIn(int(rule), numbers, path)
        readme = read(ROOT / "README.md")
        self.assertEqual(int(one(r"in (\d+) rules", readme)), len(numbers))

    def test_both_front_pages_show_the_same_program(self):
        """That of GitHub and crates.io, and that of docs.rs."""
        readme = one(r"```rust,no_run\n((?s:.+?))```", read(ROOT / "README.md"))
        # The features decide what comes in front of it, so it only ends with a fence here.
        code = self.pages[CRATE / "src/lib.rs"].split("\n```\n")[0]
        self.assertEqual(code[code.index("use batchwright") :].strip(), readme.strip())

    def test_the_readme_says_how_many_changes_break_the_rules(self):
        said = int(one(r"more than ([\d,]+) changes", read(ROOT / "README.md")).replace(",", ""))
        there = len(sabotage.read_changes())
        self.assertLess(said, there)
        self.assertLess(there - said, 300, "the README can say more by now")

    def test_the_versions_are_those_that_are_tested(self):
        """What the README names is what the workflows start, from the oldest version to the newest."""
        images = {"PostgreSQL": "postgres", "MongoDB": "mongo", "MySQL": "mysql", "MariaDB": "mariadb"}
        servers = read(ROOT / "tools/databases.sh")
        tested = {name: {one(rf"\b{image}:\$\{{\d:-([\d.]+)\}}", servers)} for name, image in images.items()}
        for path in (ROOT / ".github/workflows").glob("*.yml"):
            workflow = read(path)
            for name, word in [("PostgreSQL", "postgres"), ("MongoDB", "mongodb")]:
                tested[name] |= set(re.findall(rf'(?:\b{word}: "|start: {word} )([\d.]+)', workflow))
            for mysql, mariadb in re.findall(r"start: mysql ([\d.]+) ([\d.]+)", workflow):
                tested["MySQL"].add(mysql)
                tested["MariaDB"].add(mariadb)
        ends = {}
        for name, versions in tested.items():
            in_order = sorted(versions, key=lambda version: [int(number) for number in version.split(".")])
            ends[name] = (in_order[0], in_order[-1])
        for path, text in self.pages.items():
            for name in ["PostgreSQL", "MongoDB"]:
                for said in re.findall(rf"{name} ([\d.]*\d) to ([\d.]*\d)", text):
                    self.assertEqual(said, ends[name], path)
            for name in ["MySQL", "MariaDB"]:
                for version in re.findall(rf"\b{name} (\d+\.\d+)", text):
                    self.assertIn(version, tested[name], path)
        kubernetes = one(r"rancher/k3s:v(\d+\.\d+)", read(ROOT / "examples/cronjob/k8s/try.sh"))
        for path in [ROOT / "docs/production.md", ROOT / "examples/README.md"]:
            self.assertEqual(one(r"Kubernetes (\d+\.\d+)", read(path)), kubernetes, path)
        for page in [ROOT / "README.md", CRATE / "src/lib.rs"]:
            row = one(r"(?m)^\| `mysql` \|(.*?)through", self.pages[page])
            self.assertEqual(set(re.findall(r"\d+\.\d+", row)), tested["MySQL"] | tested["MariaDB"], page)

    def test_rust_is_as_old_as_the_readme_says(self):
        ci = read(ROOT / ".github/workflows/ci.yml")
        tested = dict(re.findall(r'\{ features: (\w+), rust: "([\d.]+)" \}', ci))
        manifest = tomllib.loads(read(CRATE / "Cargo.toml"))
        self.assertEqual(manifest["package"]["rust-version"], tested["csv"])
        for page in [ROOT / "README.md", CRATE / "src/lib.rs"]:
            rows = [line for line in self.pages[page].splitlines() if line.startswith("|") and "Rust 1." in line]
            said = {}
            for row in rows:
                feature = re.match(r"\| `(\w+)`", row)
                said[feature[1] if feature else "none"] = re.search(r"Rust (1\.[\d.]*\d)", row)[1]
            for feature in ["postgres", "mysql", "mongodb"]:
                self.assertEqual(said[feature], tested[feature], page)
            self.assertEqual(said.get("none", tested["csv"]), tested["csv"], page)
        first_job = read(GUIDE / "first_job.md")
        self.assertEqual(one(r"You need Rust ([\d.]+\d) or newer", first_job), tested["postgres"])

    def test_the_drivers_are_those_of_the_manifest(self):
        needed = tomllib.loads(read(CRATE / "Cargo.toml"))["dependencies"]
        sqlx, mongodb = ([int(number) for number in needed[name]["version"].split(".")] for name in ["sqlx", "mongodb"])
        for path, text in self.pages.items():
            # In words, and in a manifest to copy.
            for said in re.findall(r"\bsqlx\)? 0\.(\d+)", text) + re.findall(r'^sqlx = \{ version = "0\.(\d+)', text, re.MULTILINE):
                self.assertEqual(int(said), sqlx[1], path)
            for said in re.findall(r"official driver\S* (\d+)\b", text):
                self.assertEqual(int(said), mongodb[0], path)

    def test_the_tables_have_the_version_on_their_page(self):
        version, additions = re.search(r"^Version (\d+), with (\d+) addition", read(ROOT / "docs/tables.md"), re.MULTILINE).groups()
        for store in ["postgres", "mysql", "mongodb"]:
            code = read(CRATE / f"src/{store}.rs")
            self.assertEqual(one(r"const VERSION: i\d+ = (\d+);", code), version, store)
        self.assertEqual(one(r"const ADDITIONS: i32 = (\d+);", read(CRATE / "src/mongodb.rs")), additions)
        folder = CRATE / "src/postgres"
        self.assertEqual(len(list(folder.glob("addition-*.sql"))), int(additions))

    def test_the_guide_has_the_usual_values_of_the_settings(self):
        job, shared = read(CRATE / "src/job.rs"), read(CRATE / "src/shared.rs")
        seconds = {name: int(one(rf"\b{name}: Duration::from_secs\((\d+)\),", job)) for name in ["lease", "patience", "stall_limit"]}
        pauses = one(r"first: Duration::from_millis\((\d+)\),\n\s*longest: Duration::from_secs\((\d+)\),", shared)
        _, table = read(GUIDE / "settings.md").split("# What the settings are unless you set them\n")
        said = dict(re.findall(r"^\| `(\w+)` \| ([^|]+?) \|", table.split("\n# ")[0], re.MULTILINE))
        units = {"second": 1, "seconds": 1, "minutes": 60, "hour": 3600, "hours": 3600}
        for name, value in seconds.items():
            number, unit = said[name].split()
            self.assertEqual(int(number) * units[unit], value, name)
        first, longest = int(pauses[0]) / 1000, int(pauses[1])
        each = [round(first * 4**n, 1) for n in range(4)]
        self.assertEqual(said["pauses"], "{}, {}, {} and {} seconds, and then {}".format(*each, longest))


if __name__ == "__main__":
    unittest.main()
