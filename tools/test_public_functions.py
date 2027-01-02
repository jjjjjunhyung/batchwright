"""Which changes of the public functions are allowed, and which are noticed."""

import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

from public_functions import FORM, allowed, differences, last_before, shown

PUBLISHED = ["0.0.1", "0.1.0", "1.0.0-rc.1", "1.0.0", "1.9.0", "1.10.0", "1.10.1", "2.0.0-rc.1"]
# A crate with one of everything that the comparison looks at.
CRATE = """
mod job {
    use std::time::Duration;

    #[derive(Clone)]
    pub struct Job<T: Send> {
        pub name: String,
        limit: Duration,
        what: Option<T>,
    }

    impl<T: Send> Job<T> {
        pub fn limit(mut self, limit: Duration) -> Self { self.limit = limit; self }
        pub fn key(self, key: impl Into<String>) -> String { key.into() }
        pub async fn run(&self, again: bool) -> Result<(), String> { Ok(()) }
        #[doc(hidden)]
        pub fn inside(&self) {}
    }

    impl<T: Send> From<T> for Job<T> {
        fn from(what: T) -> Self { Job { name: String::new(), limit: Duration::ZERO, what: Some(what) } }
    }
}
pub use job::Job;

#[non_exhaustive]
pub enum Doubt { Resend, Record(u8) }

pub trait Source {
    type Item;
    fn next(&mut self) -> Option<Self::Item>;
    fn describe(&self) -> String { String::new() }
}

pub const MOST: u32 = 10;
pub type Answer = Result<u8, String>;
pub fn passing(error: &str) -> String { error.into() }
"""


class PublicFunctions(unittest.TestCase):
    def test_everything_may_change_until_1_0_0_is_out(self):
        for ours in ["0.1.0", "0.1.1", "0.2.0", "1.0.0-rc.1", "1.0.0"]:
            self.assertEqual(allowed("0.1.0", ours), "major", ours)

    def test_after_that_nothing_goes_away(self):
        # The same version stays in Cargo.toml until the next one is made ready.
        for ours in ["1.0.0", "1.1.0-rc.1", "1.1.0", "1.12.3"]:
            self.assertEqual(allowed("1.0.0", ours), "minor", ours)
        for ours in ["1.0.1", "1.0.2", "1.0.1-rc.1"]:
            self.assertEqual(allowed("1.0.0", ours), "patch", ours)
        for ours in ["2.0.0-rc.1", "2.0.0"]:
            self.assertEqual(allowed("1.10.1", ours), "major", ours)

    def test_it_is_compared_with_the_version_before(self):
        for ours, last in [
            ("0.1.0", "0.1.0"),
            ("1.0.0", "1.0.0"),
            ("1.0.1", "1.0.0"),
            # A repair of an older version, when a newer one is out.
            ("1.9.1", "1.9.0"),
            ("1.11.0-rc.1", "1.10.1"),
            ("2.0.0", "1.10.1"),
            ("0.0.0", None),
        ]:
            self.assertEqual(last_before(ours, PUBLISHED), last, ours)


@unittest.skipUnless(shutil.which("rustdoc"), "rustdoc is not there")
class Types(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.before = cls.shown(CRATE)

    @staticmethod
    def shown(code):
        """What the real rustdoc says about a crate with this code."""
        with tempfile.TemporaryDirectory() as folder:
            path = pathlib.Path(folder, "small.rs")
            path.write_text(code, encoding="utf-8")
            flags = ["--edition=2024", "--crate-name=small", "-Zunstable-options", "--output-format=json", f"--out-dir={folder}"]
            env = {**os.environ, "RUSTC_BOOTSTRAP": "1"}
            subprocess.run(["rustdoc", *flags, "--cap-lints=allow", str(path)], env=env, check=True)
            written = json.loads(pathlib.Path(folder, "small.json").read_text(encoding="utf-8"))
            if written["format_version"] != FORM:
                raise unittest.SkipTest(f"this Rust writes the form {written['format_version']}, and not {FORM}")
            return shown(written)

    def changed(self, was, now, **how):
        self.assertEqual(CRATE.count(was), 1, was)
        return list(differences(self.before, self.shown(CRATE.replace(was, now)), **how))

    def test_everything_public_is_looked_at(self):
        paths = {path for path, _ in self.before}
        for path in [
            "small::Job",
            "small::Job.name",
            "small::Job::limit",
            "small::Job::run",
            "small::Job: Clone",
            "small::Job: From",
            "small::Doubt::Record",
            "small::Source::next",
            "small::MOST",
            "small::Answer",
            "small::passing",
        ]:
            self.assertIn(path, paths)
        # What the documentation does not show is not promised.
        self.assertFalse({path for path in paths if "inside" in path or path == "small::Job.limit"})

    def test_what_breaks_a_program_is_noticed(self):
        for was, now, path in [
            # These two say nothing to cargo-semver-checks.
            ("limit(mut self, limit: Duration)", "limit(mut self, limit: u64)", "small::Job::limit"),
            ("-> Result<(), String>", "-> Result<(), u8>", "small::Job::run"),
            ("run(&self, again: bool)", "run(&self, again: bool, more: bool)", "small::Job::run"),
            ("pub async fn run", "pub fn run", "small::Job::run"),
            ("pub fn key", "pub fn keys", "small::Job::key"),
            ("key: impl Into<String>", "key: impl Into<String> + Copy", "small::Job::key"),
            ("pub name: String", "pub name: Option<String>", "small::Job.name"),
            ("#[derive(Clone)]", "", "small::Job: Clone"),
            ("impl<T: Send> From<T> for Job<T>", "impl<T: Send + Copy> From<T> for Job<T>", "small::Job: From"),
            ("Record(u8)", "Record(u16)", "small::Doubt::Record"),
            ("fn next(&mut self) -> Option<Self::Item>;", "fn next(&mut self) -> Self::Item;", "small::Source::next"),
            # Everybody who has a source of his own would have to write this one.
            ("type Item;", "type Item;\n    fn more(&self);", "small::Source"),
            ("fn describe(&self) -> String { String::new() }", "fn describe(&self) -> String;", "small::Source"),
            ("MOST: u32", "MOST: u64", "small::MOST"),
            ("type Answer = Result<u8, String>", "type Answer = Result<u16, String>", "small::Answer"),
            ("error: &str", "error: &mut str", "small::passing"),
            ("pub use job::Job;", "", "small::Job"),
        ]:
            with self.subTest(now):
                self.assertEqual(self.changed(was, now)[:1], [path])

    def test_a_type_that_asks_for_more_is_noticed(self):
        found = differences(self.before, self.shown(CRATE.replace("T: Send", "T: Send + Sync")))
        self.assertLessEqual({"small::Job", "small::Job: Clone", "small::Job::limit"}, set(found))

    def test_what_breaks_none_is_no_difference(self):
        for was, now in [
            ("limit: Duration) -> Self", "most: Duration) -> Self"),
            ("limit: Duration,\n        what", "what"),
            ("pub fn inside", "pub fn outside"),
            ("Resend, Record", "Resend, Ask, Record"),
            ("pub const MOST", "pub fn new() {}\npub const MOST"),
            ("fn describe(&self)", "fn name(&self) -> u8 { 0 }\n    fn describe(&self)"),
            # The same type from another place.
            ("use std::time::Duration;", "use core::time::{self, Duration};"),
            ("impl<T: Send> From<T> for Job<T>", "impl<T: Send> From<Vec<T>> for Job<T> { fn from(_: Vec<T>) -> Self { todo!() } }\n    impl<T: Send> From<T> for Job<T>"),
        ]:
            with self.subTest(now):
                self.assertEqual(self.changed(was, now), [])
        # The crate can put its types into other modules, as long as they are found under the same path.
        self.assertEqual(list(differences(self.before, self.shown(CRATE.replace("job", "inner_job")))), [])

    def test_a_repair_brings_nothing_new(self):
        new = ("pub const MOST", "pub fn new() {}\npub const MOST")
        self.assertEqual(self.changed(*new, something_new_may_come=False), ["small::new"])


if __name__ == "__main__":
    unittest.main()
