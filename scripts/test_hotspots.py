#!/usr/bin/env python3
"""Tests for hotspots.py, each against a throwaway git repository."""
import os, subprocess, tempfile, unittest

import hotspots


class TestHotspots(unittest.TestCase):

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name
        self.git('init', '-q')

    def git(self, *args):
        subprocess.run(['git', '-C', self.root, '-c', 'user.name=t', '-c', 'user.email=t@t', *args], check=True,
                       capture_output=True)

    def commit(self, path, text):
        full = os.path.join(self.root, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, 'w') as f:
            f.write(text)
        self.git('add', '-A')
        self.git('commit', '-q', '-m', path)

    def test_ranks_by_commits_then_lines(self):
        self.commit('src/main/A.scala', 'a\n')
        self.commit('src/main/A.scala', 'a\nb\n')
        self.commit('src/main/B.scala', 'a\nb\nc\n')
        self.commit('src/main/C.scala', 'a\n')
        self.assertEqual(hotspots.hotspots(self.root, 90, 10),
                         [(2, 2, 'src/main/A.scala'), (1, 3, 'src/main/B.scala'), (1, 1, 'src/main/C.scala')])

    def test_counts_only_production_files_still_in_the_tree(self):
        self.commit('src/main/Gone.scala', 'a\n')
        self.git('rm', '-q', 'src/main/Gone.scala')
        self.git('commit', '-q', '-m', 'rm')
        self.commit('src/test/T.scala', 'a\n')
        self.commit('src/main/Kept.scala', 'a\n')
        self.assertEqual(hotspots.hotspots(self.root, 90, 10), [(1, 1, 'src/main/Kept.scala')])

    def test_keeps_only_the_top_rows(self):
        for name in 'ABC':
            self.commit(f'src/main/{name}.scala', 'a\n')
        self.assertEqual(len(hotspots.hotspots(self.root, 90, 2)), 2)


if __name__ == '__main__':
    unittest.main()
