#!/usr/bin/env python3
"""Check that the staged launchers pass every word on to the program, as no test in the suite runs them (#564).

    sbt stage && python3 scripts/check-launcher.py

A stub stands in for `java` and prints what it is given, so nothing is started and no server is reached.
"""
import os, subprocess, sys, tempfile
from pathlib import Path

BIN = Path(__file__).resolve().parent.parent / 'target/universal/stage/bin'

STUB = '''#!/usr/bin/env bash
if [ "$1" = "-version" ]; then echo 'openjdk version "25"' >&2; exit 0; fi
while [ "$1" != "-cp" ]; do shift; done
shift 2
printf '%s\\n' "$@"
'''

CLI, SERVER = 'ccas.cli.Main', 'ccas.server.CcasServer'

# The launcher, the words typed after it, and what java should be asked to run.
CASES = [
    ('ccas', [], [CLI]),
    ('ccas', ['use-club', '--', '-team-'], [CLI, 'use-club', '--', '-team-']),
    ('ccas', ['server', 'up', '-d'], [CLI, 'server', 'up', '-d']),
    ('ccas', ['membership', '--all', '-h'], [CLI, 'membership', '--all', '-h']),
    ('ccas', ['config', 'set', 'DB_PASSWORD', '-Dsecret'], [CLI, 'config', 'set', 'DB_PASSWORD', '-Dsecret']),
    ('ccas-server', [], [SERVER]),
]


def main():
    failed = 0
    with tempfile.TemporaryDirectory() as home:
        java = Path(home) / 'bin' / 'java'
        java.parent.mkdir()
        java.write_text(STUB)
        java.chmod(0o755)
        env = {**os.environ, 'JAVA_HOME': home}
        for launcher, words, expected in CASES:
            if not (BIN / launcher).exists():
                sys.exit(f'{BIN / launcher} is missing: run `sbt stage` first')
            run = subprocess.run([BIN / launcher, *words], env=env, capture_output=True, text=True, timeout=60)
            got = run.stdout.splitlines()
            if got != expected:
                failed += 1
                # The end only: with `-d` taken as its own, the launcher prints the whole classpath first.
                print(f'{launcher} {" ".join(words)}\n  expected   {expected}\n  got, at the end {got[-len(expected):]}')
    print(f'Launchers: {failed} of {len(CASES)} cases failed' if failed else 'Launchers: OK')
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
