"""How the rules are split for several jobs."""

import unittest

from shares import shares


class Shares(unittest.TestCase):
    def test_each_share_has_about_as_many_changes(self):
        changes = ["R26"] * 9 + ["R2"] * 4 + ["R10"] * 3 + ["R1"] * 2 + ["R3"]
        # 10 and 9.
        self.assertEqual(shares(2, changes), [["R3", "R26"], ["R1", "R2", "R10"]])
        # Every rule is in one of them, however many there are.
        for number in range(1, 9):
            split = shares(number, changes)
            self.assertEqual(sorted(sum(split, [])), sorted(set(changes)))
            self.assertEqual(len(split), min(number, 5))


if __name__ == "__main__":
    unittest.main()
