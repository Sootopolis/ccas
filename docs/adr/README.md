# Architecture decision records

Why a thing is the way it is, in the [Nygard lightweight format](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions): title, status, context, decision, consequences. One decision per file, numbered in the order they were taken.

**An ADR is reversed by a new one, and amended in place.** The test is whether its title still holds. When it no longer does, the decision is not edited — it gets a new ADR, and the old one's status becomes `Superseded by NNNN`. When it still does, a later change to a consequence or a detail edits the ADR, so it states the decision as it now stands, and names the change on the status line (`Amended by #NNN`), from which git finds the text before it. That is what makes an ADR safe to link to from a comment: the decision a pointer names cannot quietly change out from under it.

Write one when the decision is hard to reverse, involves a real trade-off, or has been argued twice. Not for routine changes — git and the commit message already hold those. Date the status from git (`git log -S<symbol> --reverse`), never from memory. See [`../documentation-standard.md`](../documentation-standard.md) for how ADRs relate to comments, scaladoc and the README.

| # | Decision | Status |
| --- | --- | --- |
| [0001](0001-adaptive-rate-limiting.md) | Adaptive rate limiting for `ChessComClient` | **Superseded by 0012**, 2026-04-01 |
| [0002](0002-dependency-decisions-2026-08.md) | Dependency decisions, 2026-08 | Accepted, 2026-08-25 |
| [0003](0003-defer-sbt-2.md) | Stay on sbt 1.x; defer sbt 2 | Deferred, 2026-08-25 |
| [0004](0004-api-fan-out-concurrency-cap.md) | Cap API fan-out at the DB pool, not just the gate | Accepted, 2026-06-23 |
| [0005](0005-own-the-http-client-layer.md) | Own the zio-http client layer | Accepted, 2026-04-16 |
| [0006](0006-pacing-ema-measures-the-http-exchange-only.md) | The pacing EMA measures the HTTP exchange only | **Superseded by 0043**, 2026-12-30 |
| [0007](0007-response-caching-in-postgres.md) | Cache API responses in Postgres, keyed by URL | Accepted, 2026-04-16 |
| [0008](0008-body-store-outside-postgres.md) | Keep response bodies out of Postgres | Accepted, 2026-08-07 |
| [0009](0009-bound-every-body-store-operation.md) | Bound every `BodyStore` operation in time | Accepted, 2026-08-14 |
| [0010](0010-rename-recovery-for-usernames-and-club-slugs.md) | Username / club-slug rename recovery | Accepted, 2026-05-07; **tombstones superseded in part by 0016**, 2026-09-21 (clubs) and 2026-09-26 (players) |
| [0011](0011-cli-locality-and-the-current-club-pointer.md) | CLI locality, `current_club`, config files | Accepted, 2026-06-25 |
| [0012](0012-gate-based-adaptive-throttle.md) | Gate-based adaptive throttle for `ChessComClient` | **Superseded by 0043**, 2026-12-30 |
| [0013](0013-job-log-sink-survives-write-failures.md) | A job's log sink degrades and retries rather than switching off | Accepted, 2026-06-26 |
| [0014](0014-accept-both-database-url-forms.md) | Accept both database URL forms, lift credentials out of either | Accepted, 2026-08-13 |
| [0015](0015-server-read-idle-reaper.md) | One global read-idle timeout; live follows are reaped by it | Accepted, 2026-07-10 |
| [0016](0016-identity-is-the-id-names-are-observations.md) | Identity is the id; a name is an observation over time | Accepted, 2026-09-06 |
| [0017](0017-what-earns-a-history-table.md) | What earns a history table | Accepted, 2026-09-06 |
| [0018](0018-every-jvm-carries-the-same-two-flags.md) | Every JVM this project starts carries the same two flags | Accepted, 2026-09-07 |
| [0019](0019-a-reported-404-is-an-answer.md) | A reported 404 is an answer, not a failure | Accepted, 2026-09-09 |
| [0020](0020-claims-on-one-name-queue.md) | Claims on one name queue; they are not refused | Accepted, 2026-10-01 |
| [0021](0021-membership-ends-are-windows.md) | A membership's ends are windows, taken from when the roster was seen | Accepted, 2026-10-10 |
| [0022](0022-a-closure-hides-a-membership.md) | A closure hides a membership, and the account's club list settles it | Accepted, 2026-10-14 |
| [0023](0023-inferred-memberships-are-computed-not-stored.md) | A membership only matches show is inferred when asked for, not stored | Accepted, 2026-10-17 |
| [0024](0024-one-directory-per-machine.md) | Job logs live in one directory per machine | Accepted, 2026-10-23 |
| [0025](0025-conventions-checked-by-scalafix.md) | Coding conventions are checked by scalafix local rules | Accepted, 2026-10-24 |
| [0026](0026-a-join-the-rows-cannot-place-changes-no-row.md) | A join a member's rows cannot place changes no row, and is reported | Accepted, 2026-11-01 |
| [0027](0027-a-verdict-the-rows-cannot-hold-is-refused.md) | A verdict a player's rows cannot hold is refused before the save, and reported | Accepted, 2026-11-01 |
| [0028](0028-the-scheduler-reads-only-when-a-schedule-can-be-due.md) | The scheduler reads its schedules only when one can be due | Accepted, 2026-11-10 |
| [0029](0029-an-interval-schedule-fires-at-the-tick-nearest-its-time.md) | An interval schedule fires at the tick nearest its time | Accepted, 2026-11-10 |
| [0030](0030-a-cron-schedule-fires-each-wall-clock-time-once.md) | A cron schedule fires each wall-clock time once | Accepted, 2026-11-11 |
| [0031](0031-stay-with-magnum.md) | Stay with Magnum for SQL access | Accepted, 2026-03-14 |
| [0032](0032-a-streak-of-server-errors-is-an-outage.md) | A streak of server errors across URLs is an outage; one failing URL is not | Accepted, 2026-12-07 |
| [0033](0033-a-job-records-its-outcome-until-it-lands.md) | A job records its outcome until it lands; a cancel stops only the work | Accepted, 2026-12-08 |
| [0034](0034-an-outage-stops-a-run-outside-the-error-channel.md) | An outage stops a run outside the error channel | Accepted, 2026-12-08 |
| [0035](0035-members-without-a-production-caller.md) | A public member with no caller in production code fails `lint` | Accepted, 2026-12-09 |
| [0036](0036-a-member-we-cannot-check-stays-a-member.md) | A member we cannot check stays a member, and their row holds when they were last listed | Accepted, 2026-12-10 |
| [0037](0037-a-transaction-limits-its-own-idle-time.md) | A transaction limits its own idle time, to half the socket timeout | Accepted, 2026-12-15 |
| [0038](0038-a-membership-start-is-a-window.md) | A membership's start is a window too, and Chess.com's join is kept as listed | Accepted, 2026-12-17 |
| [0039](0039-a-body-is-uploaded-once.md) | A body is uploaded once, and its object lives as long as a pointer names it | Accepted, 2026-12-20 |
| [0040](0040-refusals-lengthen-the-request-spacing.md) | Refusals lengthen the time between requests | **Superseded by 0043**, 2026-12-30 |
| [0041](0041-candidates-are-drawn-to-suit-the-criteria.md) | A run draws its candidates to suit its criteria | Accepted, 2026-12-23 |
| [0042](0042-a-database-records-its-schema-version.md) | A database records its schema version, and a boot refuses any other | Accepted, 2026-12-28 |
| [0043](0043-a-refusal-measures-the-limit.md) | A refusal measures Chess.com's limit, and sets the pace | Accepted, 2026-12-30 |

## By area

- **`ChessComClient` and its HTTP layer:** 0043 (pacing, pauses, stats; supersedes 0006, 0012 and 0040), 0004 (fan-out cap), 0005 (gzip, timeouts, pool), 0019 (a reported 404), 0032 (server errors, outages), 0034 (an outage as a defect).
- **Response cache and body store:** 0007 (caching, conditional GETs, retention), 0008 (bodies outside Postgres), 0009 (deadlines, the S3 budget), 0039 (upload once, the object sweep, the store's owner), 0043 (no body for a 429).
- **Names, renames and identity:** 0010 (rename recovery; its tombstones superseded by 0016), 0016, 0017 (what earns a history table), 0020 (name claims, advisory locks).
- **Club membership:** 0017 (a relationship's two ends), 0021 (the ends as windows, roster coverage), 0022 (closed accounts, their club lists), 0023 (memberships inferred from matches), 0026 (a join the rows cannot place), 0027 (a verdict the rows cannot hold), 0036 (a member we cannot check), 0038 (the start as a window, a join listed late).
- **Recruitment:** 0041 (where candidates come from, whom a run passes over).
- **CLI:** 0011 (locality, `current_club`, config files).
- **Server and jobs:** 0013 (the job-log sink), 0015 (the read-idle reaper), 0024 (where job logs live), 0028 (when the scheduler reads its schedules), 0029 (when an interval schedule is due), 0030 (a cron across a clock change), 0033 (a job's outcome, cancellation), 0042 (the schema a boot accepts).
- **Build, runtime and configuration:** 0002 (dependencies), 0003 (sbt 2), 0014 (both `DATABASE_URL` forms), 0018 (the two JVM flags), 0025 (conventions scalafix checks), 0031 (Magnum over zio-protoquill), 0034 (the rule for defect handlers), 0035 (members without a production caller), 0037 (a transaction's idle limit).
