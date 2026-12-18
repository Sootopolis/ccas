# A verdict a player's rows cannot hold is refused before the save, and reported

**Status:** Accepted, 2026-11-01 (#403). Builds on [0026](0026-a-join-the-rows-cannot-place-changes-no-row.md), which fixed the joins known to break a save; this limits the damage from the next one nobody knows about. Amended by #438: a reopened row is named as an account reopening or a return to the roster. Amended by #445: a refusal names the events it takes out of the report. Amended by #610: a dropped member's leave after a refusal is dated from their row's start. Amended by [0038](0038-a-membership-start-is-a-window.md) (#658): a row's start is the earlier of its listed join and the roster that first listed it, so only a row recorded before then can be dropped by a roster before its start.

## Context

A reconcile saves a whole club in one transaction, so one player's rows breaking a `club_member` constraint fails every reconcile of the club, History's and Recruitment's included, until the roster changes or someone corrects the rows by hand. That has happened twice (#314, #401). Each time the fix covered the shape found, and classification went on assuming its output was valid until the save said otherwise.

## Decision

**Each changed player's verdict is checked before the save.** Their stored rows, with the changes applied, are tested against `club_member_window`, `club_member_no_overlap` and `club_member_pkey`. The key is included because two empty rows with one start pass the other two and still collide. The check and the save read one list of changes, so they cannot disagree about what is written.

**A verdict that fails is refused, not saved.** That player's rows stay as recorded and the rest of the club saves. Their renames, status changes and account closures still save, since none depends on their rows. The events that would report those rows changing leave their sections, and the refusal's line names them instead: a join, a leave, a rejoin, a reopening or an unresolvable name, and what a closed account's club list showed. A reopening the account turning active already names is not named twice. They stay resolved, so nothing later reads them as gone.

**A roster entry is read once per player.** A refused player's other writes still save, and two writes of one player with different names would leave them without a current one, since the row keeps the first and the name history the last. So of several entries reaching one player, the one under the name their profile gives is read, or else the one under the name we hold, which keeps the choice from flipping once a rename is saved.

**It is reported whichever job reconciles,** as 0026 does for a join: Membership's report counts it and lists it under `[MEMBERSHIP NOT RECORDED]`, and any other reconcile logs a warning.

**`StoredRoster.close` no longer corrects an end before the start.** It used to move the end to the start, leaving an empty row while the report gave the earlier date. Now the row fails the check and the player is reported, and the first roster after the join closes it.

## Alternatives rejected

- **A `SAVEPOINT` per player, letting Postgres decide.** It restates no rules and covers every constraint, but it adds round trips while the club's version lock is held, and it cannot be tested without a database. The rows are already in memory. A test compares the Scala rules with Postgres, so the restatement cannot drift unnoticed.
- **Keep moving the end, and report the move.** That still records an end nothing observed, at a date Chess.com may have got wrong.

## Consequences

- The check covers `club_member` only. Player and snapshot writes are `ON CONFLICT DO NOTHING`, so a repeat of those cannot fail the save.
- A refusal repeats on every reconcile until the roster changes or the operator corrects the rows.
- A run with a refusal still completes, so the stale check counts it. A date-range report whose end that run covers reconciles nothing, so it shows neither the refusal nor a warning, as 0026 records for a join.
- A member the roster dropped is refused only when the roster came before their row's start, which since [0038](0038-a-membership-start-is-a-window.md) only a row recorded before it can be: nothing else their verdict writes can break a rule. The refused run's coverage then precedes the start, so the next run's close takes the start as `last_seen`, not that roster ([0021](0021-membership-ends-are-windows.md)). A refusal of another shape would leave that run to date the leave from a roster that did not list the player; holding `last_listed` on the row, as [0036](0036-a-member-we-cannot-check-stays-a-member.md) does for an unchecked member, would mend that (#610).
- With an empty row after a hidden one, a list's join at or after the empty row used to count as overlapping a membership, and was reported only in the run that fetched the list. It now reaches this check and is refused on every run. Neither changes a row.
- A reopened row is named in a reconcile's report only: under `[ACCOUNT REOPENED]` if it was hidden, else `[BACK ON ROSTER]`, unless the run also saw the account turn active, which says so already. The date-range report reads the rows, and a reopened row keeps no trace of having been reopened.
- A rejoin known only from matches stays `[JOINED]` in a reconcile's report, because a reconcile reads no boards.
- Nothing stored changes, so rolling back means reverting the code.
