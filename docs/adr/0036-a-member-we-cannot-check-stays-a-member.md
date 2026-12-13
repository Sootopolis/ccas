# A member we cannot check stays a member, and their row holds when they were last listed

**Status:** Accepted, 2026-12-10 (#606). Amends [0021](0021-membership-ends-are-windows.md): an open row can hold the last roster that listed it. Amends [0010](0010-rename-recovery-for-usernames-and-club-slugs.md): in Membership, a rename resolution that cannot tell leaves the member unchecked rather than failing the run. Amended by #609: a new name on the roster whose profile cannot be read is left out of the save, rather than failing the run. Amended by #627: a name we hold for a listed member, listed at a join other than their membership's start, is read like a new one, and while it stands unread, that member is held without a second read.

## Context

When a member drops off a club's roster, Membership reads their profile under the name we hold, to tell a leave from a closed account ([0022](0022-a-closure-hides-a-membership.md)). Every failure of that read went to rename recovery, which, for a member still holding their name, answers "no rename". So a 500, a 429 after retries, an unreadable body or a 404 Chess.com did not report ended the membership as unresolved. That was wrong for a closed account, whose membership should be hidden, and mislabelled a leave. Since #593, a rename resolution that cannot tell failed instead, and with it the club's whole run, History's and Recruitment's reconciles included. A 500 can stick to one URL for weeks ([chess-com-api.md](../chess-com-api.md#a-502-passes-in-seconds-a-500-stays-on-one-url)), so one member's profile could stall the club for that long.

Skipping the member is not enough. The save moves `club_roster_coverage.last_observed_at` to this roster, and the run that can finally tell would date the leave from it, a roster that did not list them (0021). The row's existing way of holding a date, `last_seen` without `until`, already means a closure hid it (0022).

In the 30 days `api_fetch_failure` kept on 2026-12-10, no profile read failed other than by a reported 404, and none of the 7 rows ended in that time was a wrong close. The gap was found in review (#608), not in the data.

## Decision

**Only an answer moves a membership.** A reported 404, or the name answering for another player, still asks for a rename, and a rename not found is still unresolvable. Any other failure of the profile read, and a rename resolution that cannot tell, leaves the member **unchecked**: still a member, reported under `[NOT CHECKED]` with when they were last seen and the reason, and checked again by the next run. An open row stays counted. An outage is a defect and still stops the run ([0034](0034-an-outage-stops-a-run-outside-the-error-channel.md)).

**An open row holds the last roster that listed it.** `club_member.last_listed` is set when a run leaves an open row unchecked, to when the player was last known in (the last roster that listed them, or else the row's start), and only on an open row (`club_member_last_listed`). A later unchecked run keeps the first date. A run that ends or hides the row dates that from it, and clears it. A roster listing the player again clears it with no event, since the membership never stopped, even for a player whose verdict is refused ([0027](0027-a-verdict-the-rows-cannot-hold-is-refused.md)): the roster lists them all the same. A hidden row the roster should list, a reopened account's, already holds its date in `last_seen`, so an unchecked run leaves it as it is.

**A name the run cannot read is left out.** A roster name is read to find whose it is, unless we hold it for a listed member and it is listed at the start of their membership, which lists no one else: any other join may be whoever took the name. If that read or its rename recovery fails, including a reported 404 with no rename found, which says only that nobody holds the name now, nothing is stored for the entry. It is reported under `[NOT CHECKED]`, and the next run, finding the name still unknown, reads it again. Its join, once read, is the roster's own `joined`, so the coverage this run records does not date it. While such a name stands, a member the roster dropped whose rename is not found is unchecked rather than unresolvable, since the name may be theirs; so is a member we hold the name for, without a second read, which could not tell them from whoever took it; and a closed account with a row in the club that holds the unread name is not settled from a kept club list ([0022](0022-a-closure-hides-a-membership.md)): the roster lists it. A member the rename search then finds listed under that name lets go of a held date, as any member the roster lists does, and the name is no longer reported.

## Alternatives rejected

- **Write `last_seen` on the open row.** That is the hidden shape: member counts would drop the player at that date, the date-range report would read a closure, and a return would be reported as an account reopening.
- **A table of unchecked members.** One row's window would live in two tables, and every reading of when a member was last known in would join them.
- **Fail the club's run on any such failure.** No wrong row, but one profile answering 500 for weeks stalls Membership, History and Recruitment for that club.

## Consequences

- An unchecked member is reported on every run until one can tell, which shows how long a failure has lasted.
- A name the roster keeps listing that no run can read holds, for as long as it stands, every leaver whose rename is not found, and the member we hold that name for, if any. Each run reports the name, so a hold that lasts shows.
- A date-range report a completed run covers misses a join that run could not read, until a later run records it. Recruitment skips the roster's names as it fetches them, not our rows, so it does not invite such a member. History picks its players from the rows, so it leaves such a member's matches out until a run records them.
- Rolling back means dropping `last_listed` before an older binary runs: it would end an unchecked row without clearing it, which the constraint refuses. The held dates are lost, and those leaves are dated from the club's latest roster, as before.
