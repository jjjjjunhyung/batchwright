"""Which changes of the public functions are allowed."""

import unittest

from public_functions import allowed, last_before

PUBLISHED = ["0.0.1", "0.1.0", "1.0.0-rc.1", "1.0.0", "1.9.0", "1.10.0", "1.10.1", "2.0.0-rc.1"]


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


if __name__ == "__main__":
    unittest.main()
