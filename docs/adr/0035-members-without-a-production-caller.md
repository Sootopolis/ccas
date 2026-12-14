# A public member with no caller in production code fails `lint`

**Status:** Accepted, 2026-12-09 (#586). Amended by #601 (baseline emptied and removed).

## Context

`-Wunused` reports private and local definitions, never a public member, so a change that deletes a member's last caller leaves the member behind with the build still green. Review missed that twice. `JobFollower.handleSingle` outlived its last caller by nearly four months (#159 to #392); it kept a test, so it never looked dead. `ClubResolution.resolveRunnable` lost its last caller in #585, and only a second review caught it. `/review-change` already asked for the check in prose. A rule that escapes review twice needs a check that doesn't depend on someone noticing an absence ([0025](0025-conventions-checked-by-scalafix.md) is the same argument for scalafix).

When the check arrived, 87 public members had no caller in `src/main`: 31 table methods only tests call, 23 fields decoded from Chess.com that nothing reads, 15 default argument values only tests use, and 18 others, some of them dead and some test seams kept on purpose, such as `Settings.from` (#509).

## Decision

**`sbt lint` runs `findUnused`** (`project/FindUnused.scala`), so `pre-push`, CI's `lint` job and `/review-change` run it too. It runs [find-unused](https://github.com/mblink/find-unused)'s `explicits` on the compiled classes and fails on any finding.

- **find-unused reads TASTy**, so it matches calls to the definitions they actually reach, not just names. xuwei-k's unused-code, a scalafix rule on Maven Central, matches names in the source: on this tree it reported 33 cases of Chess.com enums, which are only ever decoded by name, and `cli.Main`, while common names such as `insert` hid one another. A home-grown pass over SemanticDB would mean writing the reference graph ourselves, and would turn SemanticDB on for every build, which 0025 declined.
- **Only production callers count.** The task passes find-unused `Compile / fullClasspath` alone. With both escapes put back on the tree, that run reported both, while a run over the test classes as well missed `handleSingle`, whose test still called it. A member that only tests call is either dead or a test seam, and a seam is kept on purpose, with a reason.
- **A member kept on purpose is marked `@unused` at its definition**, with a `//` reason beside it, which find-unused skips (checked on `Settings.from`). The reason sits where a reader of the code meets the member, rather than in a file under `project/`. A stale `@unused`, on a member that has since gained a caller, goes unreported, which hides nothing.
- **No baseline.** The 87 members already there when the check arrived were held to a baseline file until #601 triaged them: 46 deleted, 4 deleted with the only test that called them, 24 replaced in tests by the production code they stood in for, and 13 marked `@unused`. The file and its handling went with them, so no list remains to excuse a new finding.
- **Only definitions called by name.** find-unused can also report givens, but it doesn't see a given that a macro or an `inline` method summons: a run over givens reported the `DeriveConfig` instances zio-config's derivation uses. Its compiler plugin records inlined givens, at the cost of a plugin in every build, the trade 0025 declined for SemanticDB; whether it would see zio-config's derivation is untested.
- **The jar is the release's, pinned by digest.** find-unused isn't on Maven Central, and on 2026-12-09 its own Maven repository answered 403 for the sbt plugin under both names. A dependency fetched from the release's URL resolves only in the project's own `update`, which would download the jar for every build, test runs included; resolved on its own, lm-coursier ignores the URL. So the task downloads the jar into `target/` the first time it runs, and runs it only once it matches the sha256 in `project/Versions.scala`. It runs forked, with [0018](0018-every-jvm-carries-the-same-two-flags.md)'s flags, and reads only class files; CI's `lint` job holds no secrets.

## Consequences

- **A member whose last production caller a change removes fails `lint`**, at its `path:line`: delete it, or mark it `@unused` with a reason.
- **A version bump needs the new jar's digest** beside it in `project/Versions.scala`. find-unused 0.7.0 supports Scala 3.8 to 3.10, by its README; a later Scala needs a find-unused that supports it before `lint` passes.
- **CI's `lint` job now compiles `src/main`**, which took 39 s in the test job of a run on 2026-12-09, and downloads the jar (24 MB at 0.7.0) on each run; a machine keeps it in `target/` until `sbt clean`.
- **The tool sees Scala members only.** A setting, a column or a JSON field the change leaves unread is still found by searching, as `/review-change` says.
- **Overloads share a symbol in its report**, so read a finding's `path:line` to tell which overload it means.
- **A member that only dead code calls isn't reported** until that code goes, and neither is a type nothing uses: #601's deletions surfaced six more members, and `IntCompanion` and `DoubleCompanion`, which nothing extended, turned up only through them.
- **The task has no unit tests**, as with 0025's rules. Each case was checked by fault injection on 2026-12-09, against #586's version with its baseline: `resolveRunnable` and `handleSingle` put back (both reported, the second with its test in place), a baseline line removed (reported as new), a line for a member that doesn't exist (reported as stale), `Settings.from` marked `@unused` and its line removed (passed), and one character of the digest changed (the jar refused before it ran). A run with every finding excluded showed the empty case the task reads: exit 0 and `No unused explicits found`. The report for exactly one finding, `Found 1 unused explicit` in the singular, was not among those cases and went unread until #636; one member planted in `Dispatcher` showed it on 2026-12-14.
