#!/usr/bin/env python3
"""Splits the rules into shares that take about the same time to break, for jobs that do it beside each other.

Usage:
    python3 tools/shares.py <shares> [R12 R16 ...]

It prints them as a list in JSON, each with its rules in one text, as tools/sabotage.py takes them. With rules, only these
are split, and there are no more shares than rules.

Nearly all of the time goes to the build after each change, and that is about the same whichever test comes after it. So a
share gets as many changes as the others, and not as many rules. All changes of a rule stay together.
"""

import collections
import json
import sys

import sabotage


def shares(number, rules_of_changes):
    """The rules of each share. Those with the most changes go first, each to the share that has the fewest so far."""
    changes = collections.Counter(rules_of_changes)
    all_shares = [[0, []] for _ in range(min(number, len(changes)))]
    for rule, count in changes.most_common():
        least = min(all_shares, key=lambda share: share[0])
        least[0] += count
        least[1].append(rule)
    return [sorted(rules, key=lambda rule: int(rule[1:])) for _, rules in all_shares]


def main(argv):
    if len(argv) < 2 or not argv[1].isdigit() or not int(argv[1]):
        sys.exit(__doc__)
    only = argv[2:]
    rules = [change["rule"] for change in sabotage.read_changes()]
    if unknown := set(only) - set(rules):
        sys.exit(f"no change breaks {', '.join(sorted(unknown))}")
    rules = [rule for rule in rules if not only or rule in only]
    print(json.dumps([" ".join(share) for share in shares(int(argv[1]), rules)]))


if __name__ == "__main__":
    main(sys.argv)
