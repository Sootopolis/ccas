# A membership's ends are windows, taken from when the roster was seen

**Status:** Accepted, 2026-10-10 (#302). Builds on [0017](0017-what-earns-a-history-table.md), which gave `club_member` its two ends and asked for overlap between them to be excluded. Amended by [0022](0022-a-closure-hides-a-membership.md) (#311): a row a closed account hides has a `last_seen` and no `until`, so `club_member_window` asks only that `until` come with `last_seen`, and a closed account's row no longer ends at its last visit. Amended by [0023](0023-inferred-memberships-are-computed-not-stored.md) (#302): History no longer guesses memberships, so no observed row replaces one. Amended by #440: Membership's report names any roster move a dependency recorded, not only a join. Amended by #506: the reconcile a date-range report starts with is a dependency too, and that report names a sitting member's rename. Amended by #573: Membership's report names a dependency's renames too, measured from a mark of their own. Amended by [0036](0036-a-member-we-cannot-check-stays-a-member.md) (#606): an open row a run could not check holds the last roster that listed it, in `last_listed`. Amended by [0038](0038-a-membership-start-is-a-window.md) (#658): a row's start is a window too, and counts, the constraints and a rejoin's close date it from there.

## Context

A member row's `until` recorded when a reconcile noticed the player gone, and nothing recorded when they were last known to be in. Membership sees a roster only when it runs, so a leave happens somewhere between two runs, and the row kept only the later one. A count of members on a past date, or a report over a range, could not tell "had left" from "not yet noticed".

The missing half was knowable: the previous run had listed the player. But runs live in `membership_run`, an operational log that did not even record the reconciles History and Recruitment start with, and membership facts read back out of a log change whenever the log does.

## Decision

**Each end of a membership is a window.** `last_seen` is the last time the player was known to be a member, `until` the first time they were known not to be; both are empty while the membership is current. `club_member_window` keeps them together and in order (`since ≤ last_seen ≤ until`), and `club_member_no_overlap` excludes overlap between one player's rows in one club, using `btree_gist` as the name tables do ([0016](0016-identity-is-the-id-names-are-observations.md)).

**When a roster was seen has a home of its own.** `club_roster_coverage` holds, per club, the first and last time Membership fetched the full roster. It is bookkeeping in 0017's sense, what we did rather than what the club did, but the windows are defined by it, so Membership writes it in the transaction that writes the rows the roster implied, and never moves either bound inward. A roster is built for each request, so the moment it arrived is the moment it describes ([chess-com-api.md](../chess-com-api.md), "A member list is built for each request").

**A row's ends are copied onto it when it closes.** `until` is the roster that no longer listed the player, or, for a rejoin, the new join date. `last_seen` is the club's previous roster, which listed every open roster row, held within the row; a guessed row was never on a roster, so it was known in only at its start. Nothing reads the runs afterwards to reinterpret a row, so `membership_run` stays an operational log: pruning it would change no membership.

**Every reconcile is a run.** History's and Recruitment's are recorded with trigger `Dependency`, so the stale check counts them. Membership's report still measures from its own previous run, so a roster move a dependency recorded shows up there, and the report names it from the player's rows and status history. A move a dependency undid before the report moves nothing and goes unnamed.

**A rename is measured from when the last report read names.** It moves nobody, so the report reads it from `player_name`, for everyone on the active roster at either end, whether or not they were in the club when it was recorded, as the date-range report does. Those windows are dated by the database's clock once the save is under way ([0020](0020-claims-on-one-name-queue.md)), and `completed_at` is our clock's, read before it: measured from that, a report would repeat the renames the last one found itself. So each save also records `names_read_at`, the database's clock once its own names are written, and a report names the renames after the last report's mark, up to its own. One this run found for itself is named once, though another job may have saved it first.

**A report on a range of dates is not the last report.** `ccas membership --since` reconciles first unless a completed run covers the range, and records that reconcile as a `Dependency`. Its range can leave out what the reconcile found, such as a join before it, and as a reported run it would become the next report's baseline and hide that join for good. The date-range report covers everyone who was a member during the range, not only those whose membership began or ended in it, so it names a sitting member's rename. A rename is dated when a reconcile notices it, so one first noticed after the range's end is left to the next plain report, or a later range.

**A rejoin closes the old row at the new join date, before the new row opens.** The player had left by then, and the new row would otherwise overlap the old one while it was still open.

**An observed row replaces a guessed one.** History still guesses memberships from matches. A roster row that overlaps one of those guesses deletes it rather than failing on the constraint.

## Alternatives rejected

- **Write `last_seen` on every current row at every run.** One write per member per run, for a fact the coverage table records once per club.
- **Work `last_seen` out from `membership_run` when it is read.** Membership facts would depend on an operational log, and pruning or re-triggering runs would rewrite them.
- **Measure renames from `completed_at`, moved to the later of the two clocks or with a margin.** Joins and leaves are measured from it by our clock, so moving it could lose one of those, and a margin loses any rename that falls inside it (#573).
- **Keep every roster.** Every member at every run; the rows and the coverage table are its run-length encoding, provided each roster is applied whole and in one transaction.

## Consequences

- A count of members on a past date still uses `until`: a player counts until known to be out, which is also when the report dates their leave, so counts and events agree.
- A run recorded before `names_read_at` existed, or by an older binary, has no mark, so the report after it names no rename another job recorded. `ccas membership --since` still shows them.
- A rename another job is saving as a report reads names can be dated before the mark and not yet be visible. The report finds that one itself if its roster already gives the new name. If the roster was fetched before the rename, no plain report names it, and `ccas membership --since` does. Waiting for such writers would mean taking every name's lock at once while holding some of them, which can deadlock.
- Coverage for existing clubs is filled from their runs' completion times, a few seconds after each roster arrived.
- Older binaries write ended rows without `last_seen` and cannot decode `Dependency`: rolling back means dropping `club_member_window` and re-labelling those runs.
- A closed account's row still ends at its last visit, though closing an account does not end its memberships ([chess-com-api.md](../chess-com-api.md), "Closing an account does not end its club memberships"). #302 corrects that separately.
- History's guess for an active player who no longer lists the club still ends at the match it saw them in, which they were still in, so both its ends are that match. A report gives an end like that only as when the player was last seen; #302 replaces the guesses with memberships computed from matches.
