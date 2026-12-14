#!/usr/bin/env python3
"""List the production files changed most often in the last 90 days, with their size, as /pick-issue asks.

A file both large and often changed is where defects gather and where restructuring pays most (Tornhill, "Your Code
as a Crime Scene"). This is a measure for judgement, not a gate: it never fails. Counts commits on HEAD that touch
each file under src/main, and skips files no longer in the tree.
"""
import collections, os, subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DAYS, TOP = 90, 5


def hotspots(root, days, top):
    log = subprocess.run(
        ['git', '-C', root, 'log', f'--since={days} days ago', '--name-only', '--format=', 'HEAD', '--', 'src/main'],
        check=True, capture_output=True, text=True).stdout
    counts = collections.Counter(line for line in log.splitlines() if line)
    rows = []
    for path, commits in counts.items():
        full = os.path.join(root, path)
        if os.path.isfile(full):
            with open(full, encoding='utf-8') as f:
                rows.append((commits, sum(1 for _ in f), path))
    rows.sort(key=lambda r: (-r[0], -r[1], r[2]))
    return rows[:top]


if __name__ == '__main__':
    print(f'Commits in the last {DAYS} days, and lines now:')
    for commits, lines, path in hotspots(ROOT, DAYS, TOP):
        print(f'{commits:4d} commits {lines:6d} lines  {path}')
