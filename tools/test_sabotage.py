"""What tools/sabotage.py has to know about the tests, so that none of them passes only because its database is not there."""

import re
import unittest

from sabotage import NEEDS, ROOT, features, need, read_changes



def asks_for_a_server(path):
    """Whether tests in this file ask for an address, perhaps through a module that several of them share."""
    code = path.read_text(encoding="utf-8")
    shared = [path.parent / name / "mod.rs" for name in re.findall(r"^mod (\w+);", code, re.M)]
    code += "".join(module.read_text(encoding="utf-8") for module in shared if module.is_file())
    return re.search(r'"BATCHWRIGHT_(PG|MYSQL|MARIADB|MONGODB)"', code) is not None


class Sabotage(unittest.TestCase):
    def test_all_files_that_need_a_database_are_known(self):
        # Those of the other crates are not among the changes.
        for crate in NEEDS:
            folder = ROOT / "crates" / crate / "tests"
            if folder.is_dir():
                files = {path.stem for path in folder.glob("*.rs") if asks_for_a_server(path)}
                self.assertEqual(files, set(NEEDS[crate]), crate)

    def test_the_name_of_a_test_goes_before_that_of_its_file(self):
        for test, variable in [
            ("batchwright::postgres::r16_one", "BATCHWRIGHT_PG"),
            ("batchwright::mysql::on_mysql::r16_one", "BATCHWRIGHT_MYSQL"),
            ("batchwright::mysql::conformance::on_mariadb::r16_one", "BATCHWRIGHT_MARIADB"),
            ("batchwright::mysql::several::r16_one_on_mariadb", "BATCHWRIGHT_MARIADB"),
            ("batchwright::ends::on_mongodb::r16_one", "BATCHWRIGHT_MONGODB"),
            ("batchwright::cli::r40_one_in_postgresql", "BATCHWRIGHT_PG"),
            ("batchwright-guide::on_mongodb::one", "BATCHWRIGHT_MONGODB"),
            ("batchwright::testing::r39_one", None),
            ("batchwright::lib::mongodb::tests::r16_one", None),
            ("batchwright-testkit::memory::r16_one", None),
        ]:
            self.assertEqual(need({"test": test}), variable, test)

    def test_only_what_a_test_needs_is_built(self):
        for crate, target, name, wanted in [
            ("batchwright", "mysql", "on_mariadb::r16_one", "mysql"),
            ("batchwright", "testing", "r39_one", "testing"),
            ("batchwright", "ends", "on_postgres::r29_one", "postgres,mongodb"),
            # This file has tests on MySQL only if that is turned on as well.
            ("batchwright", "ends", "on_mysql::r29_one", "postgres,mongodb,mysql"),
        ]:
            self.assertEqual(features(ROOT, crate, target, [name]), ["--features", wanted], name)
        for crate, target in [("batchwright", "lib"), ("batchwright-testkit", "memory")]:
            self.assertEqual(features(ROOT, crate, target, ["r16_one"]), ["--all-features"], target)

    def test_every_database_has_changes_of_its_own(self):
        needed = {need(change) for change in read_changes()}
        self.assertEqual(needed, {"BATCHWRIGHT_PG", "BATCHWRIGHT_MYSQL", "BATCHWRIGHT_MARIADB", "BATCHWRIGHT_MONGODB", None})


if __name__ == "__main__":
    unittest.main()
