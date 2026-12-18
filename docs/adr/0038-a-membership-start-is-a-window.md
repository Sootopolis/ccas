# A membership's start is a window too, and Chess.com's join is kept as listed

**Status:** Accepted, 2026-12-17 (#658). Amends [0021](0021-membership-ends-are-windows.md): a row's start is bounded by the rosters around it, as its end is. Amends [0022](0022-a-closure-hides-a-membership.md): a row a club list opens starts no later than the list's read. Amends [0026](0026-a-join-the-rows-cannot-place-changes-no-row.md), [0027](0027-a-verdict-the-rows-cannot-hold-is-refused.md) and [0036](0036-a-member-we-cannot-check-stays-a-member.md) where they date a row from its start.

## Context

A member list gives a recent join a `joined` 8 hours after it happened, so up to 8 hours after the response that carries it, and the value is never corrected ([chess-com-api.md](../chess-com-api.md#a-recent-joined-can-lie-in-the-future)). It seems to apply to every join since about 2026-11-01. Chess.com says the API is not being updated.

Every reader assumed a `joined` no later than the read that listed it. A row opened at a `joined` still to come:
- was left out of that reconcile's roster summary, which counts the rows current when it completes
- was named again by the first reconcile after that time, with the gain the first one had missed

This happened for two joins in December. A member who left within those 8 hours could not be recorded at all. Their row's start came after the roster that saw them gone, so [0027](0027-a-verdict-the-rows-cannot-hold-is-refused.md) refused the close until the listed time had passed, and the close then dated their last sighting from it.

The roster that lists a player shows they were in by then, whatever `joined` says, and the club's roster before it, which did not list them, shows they joined after it. 0021 already records a membership's end as such a pair of reads.

## Decision

**A new row keeps the reads around its start.**
- `first_seen` is the roster that first listed the membership.
- `last_absent` is the club's roster before it, the one that did not list the player.

Neither is changed afterwards. `last_absent` is left empty when there was no earlier roster, or when that roster is not earlier than `first_seen` by the clocks that dated them. Rows recorded before this change have neither.

**A closed account's club list bounds a row it opens the same way.** The list gives the same late `joined` as a roster, and the account has left every roster, so the row's `first_seen` is the list's read and its `last_absent` is empty. Its last sighting, the later of its start and the account's last visit ([0022](0022-a-closure-hides-a-membership.md)), dates from that start too.

**`since` stays what Chess.com lists.** It is the value a roster's `joined` is matched against: the key, the same membership seen again (0022, [0026](0026-a-join-the-rows-cannot-place-changes-no-row.md)) and a closed account's club list.

**When a membership began is one function, `ClubMember.start`:** the earlier of `since` and `first_seen`.
- A membership never begins after we saw it.
- When Chess.com is right, `since` comes first and nothing changes.
- Counts, reports, a rejoin's close, a leave's last sighting and the memberships inferred from matches all date from it.
- Counts are taken in Scala over the club's rows, not in SQL, so that the rule has no second copy to fall out of step.

**The constraints hold the same rule.**
- `club_member_window`, `club_member_last_listed` and `club_member_no_overlap` read `LEAST(since, first_seen)`, which Postgres takes as `since` when `first_seen` is empty.
- `club_member_start_window` keeps `last_absent` before `first_seen`.

The rule moves no start later than `since`, and it is restated in SQL only because it is a fact about the reads, not a guess. The property that compares `MemberRows.conflict` with the database keeps the two in step.

**A rejoin closes the old row at the new row's start,** not at the listed `joined`, which can lie after the roster that ended it.

**A report shows both times when they differ:** `bob — by <first_seen>, listed as joined at <since>`. "By" is how a report dates any change it saw without a time of its own, and the listed value is the evidence of the shift.

## Alternatives rejected

- **Wait until the listed time has passed before recording the join.** No schema change, but the player would be listed and counted by no row for up to 8 hours, and every reader would need to know about the pending join.
- **Keep a log of roster changes and rebuild `club_member` from it.** This is 0021's "keep every roster", stored as changes. It costs a second store of membership for a fix the rows can hold.
- **Store `since` less 8 hours.** That writes a guess into stored data. Once the shift changes or ends, nothing could tell which rows hold the guess.
- **A generated `start` column,** read by the constraints and the counts. It is one definition in SQL, but any change to the rule is a migration, and the rule is expected to grow (below).
- **Keep only `first_seen`.** It is all the rule needs today. Without `last_absent`, no later rule could be checked against what the rosters showed.

## Consequences

- The rule could be made sharper: `since` less 8 hours, where that falls between `last_absent` and `first_seen`. That would be a decision of its own, taken on what the stored windows show. Such a rule would move starts earlier than `first_seen`, so it would also have to date a rejoin's close, and it would need a way to tell a `joined` Chess.com has since corrected from one still shifted.
- `last_absent` is a lower bound only if that roster's read of the player was recorded. A run that left the entry unread (0036), refused its verdict (0027) or found its join unsettled (0026) did list the player, so their row's `last_absent` is too late. A check of the sharper rule against the windows would show such a row as a contradiction rather than move it.
- Only the two December joins the reports recorded were given windows when this change was applied: the run that first listed each gave `first_seen` (its completion) and `last_absent` (the start of the run before). Every other existing row starts at its listed `joined`, as before.
- A row recorded before this change, whose listed `joined` came after its first roster, still starts at the listed value. A leave or a rejoin seen before then is still refused, as 0027 records, until that time has passed. The migration names any such row; production had none on 2026-12-17.
- Rolling back means reverting the code and leaving the schema: an older binary never writes `first_seen`, and with it empty the constraints read as they did. But that binary's own row rules read the start from `since`, so a row this change closed before its listed `joined` would have every later verdict for its player refused (0027) until the row is corrected by hand. Restoring the old constraints would refuse such a row outright.
