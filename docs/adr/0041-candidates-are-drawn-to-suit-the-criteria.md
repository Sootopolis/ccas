# A run draws its candidates to suit its criteria

**Status:** Accepted, 2026-12-23 (#709). Amended by #719: a candidate our own rows list is looked up by player id.

## Context

A Recruitment run finds candidates among the opponents of players active in team matches. Until #709 it took 20 such players at random, once, then every opponent the club had met in a finished match, in no order. With a rating band of 1500 to 1900 that worked badly:

- Six runs that met their target evaluated 395 players each on average (204 to 491), for 30 finds. Over all thirteen runs with that band, 7.0% of the players evaluated passed.
- Two ended at 1 and 3 finds of 30 because every source had been drawn. The operator restarted until the target was met, which worked only because each start drew 20 new players.

Much of the work was avoidable. 37% of evaluations ended in a rejection for the rating, though the game an opponent came from states their rating. 28% ended in one our own rows could have given, as with a player invited last month. A full evaluation makes about 8 requests, and the rating is judged late, after the profile, matches and clubs.

## Decision

**An opponent rated outside the criteria's limits is not a candidate.** The rating is the one in their latest game of standard chess among the team-match games read together: those of one set of starting players, or of one player checked. One met only at chess960 is judged by that rating, though [it is a different one](../chess-com-api.md#a-games-rating-is-the-one-for-its-own-rules). The limits have no margin.

**Starting players come from the band, then from nearest to it.** Players mostly meet others of about their own strength. The order is random at each distance, so runs differ.

**Starting players are drawn 20 at a time, for as long as the run needs more.** A `SourceStrategy` returns the source it found and, if it can go on, how to draw again. Two sets in a row that lead to no find end the drawing: finds are then too rare to be worth their requests.

**Whoever our rows rule out is dropped when a source is activated, before any request.** That covers players invited or rejected too recently, blacklisted, admins of a sizable club, or former members. The log gives one line per source with the counts. No row is stored, because a stored rejection would restart the player's `daysSinceRejected`.

- The filter chain still makes the same checks, since a name can have passed to another player since we stored it. Only `daysSinceRejected` has no check there.
- Candidates held over from an earlier run are evaluated all the same, as the chain has to write the row that settles them. Those rejected too recently are the exception: they stay held over until the wait has passed.
- The names met by the players checked are taken from their list as it is read. Left in it, a name that every source drops would be offered on every round, and the run would never end.

**A candidate our own rows list is looked up by player id.** Those held over and the finished-match opponents come under the last name we stored for them, which a rename leaves behind and another player can take. If that name is reported missing, or answers for someone else, the run searches for their new one ([0010](0010-rename-recovery-for-usernames-and-club-slugs.md)). If none is found, they are rejected as `NameNotFound`: that settles someone held over, whom every later run would otherwise ask for by the same dead name (#719). It never counts as a recent rejection, because nobody was checked: our rows still give them the name, so it would pass over whoever Chess.com now lists under it. The price is that each run that reaches a finished-match opponent whom no name leads to searches again. Whether they are a member already, or ruled out on record, also goes by their id.

**Finished-match opponents come most recent first**, less those outside the limits in the last game against the club to record a rating.

**Each candidate's row names its source**, in `recruitment_candidate.source`, and the log and `ccas recruit --report` count evaluated and passed by source.

## Evidence

Measured on 2026-12-23 for one club and one band, on a copy of production's rows with live requests.

| Opponents in the band and not ruled out, per 25 starting players | |
|---|---|
| Starting players at random | 22 |
| In the band, by the age of their stored figures | 37 to 78 |

| Share who passed | |
|---|---|
| Runs before the change | 7.0% |
| The same, without the players our rows rule out | 9.7% |
| Finished-match opponents in random order | 0 of 221 |
| The same, in the band and most recent first | 8 of 40 |

A rating from a past game holds well enough: of 59 players in the band by a game up to 90 days old, 52 still were. A margin of 50 points would have added 21 players to gain 6.

It holds less well with age, and most of the club's finished-match opponents in the band, 10,367 of 10,643, were last met over a year ago. Among players whose stored rating is over a year newer than the game, 199 of 316 met inside the band were still in it, and 52 of 506 met outside it had moved in. So the most recent come first, and the limits still favour those worth a request.

The run below still evaluated every opponent met only at chess960: 30 players, of whom 18 had a chess960 rating outside the band. None of the 18 passed, against 4 of the 12 inside it.

One full run on that copy then met its target of 30 with 184 players evaluated (16%), in 4m 21s and about 1,800 requests. It drew three sets of starting players, where a run used to draw one. A single run says little about the average, given how far the earlier ones ranged.

## Alternatives

- **Judge the rating first in the filter chain.** It still costs a request for each player, where the game costs none.
- **Draw a fixed number of sets.** Too few leaves a run short, as one set did, and too many spends requests on a club that has run out of players to find.
- **Start from known players whose stored figures fit.** All 308 who were not ruled out had been invited over 180 days before. Of 291 repeat invites in two months, 1 led to a join within 30 days, against 15 of 489 first invites.
- **Store a row for each player ruled out.** The report would count them, at the price of restarting their wait.

## Consequences

- A player whose rating has moved into the band since the game is missed until they are met again.
- A player listed by name alone, whose name our rows still give to someone ruled out, is passed over too, until a job records that the other has changed name, which may be never. Checking them first would cost a request for each player ruled out, to save one in a rare case.
- The search for a new name cannot tell a match board that shows none from one it could not read, or could not make out because the opponent has renamed too. So a renamed candidate held over can be rejected because of one failed request. If another source lists them by their new name, even in the same run, they are evaluated all the same.
- A player met only at chess960 is missed if that rating is outside the band and their standard one inside.
- We don't store a match's rules, so a finished-match opponent last met in a chess960 match is judged by that rating, even if an earlier match gave a standard one.
- "Evaluated" counts are lower than before for the same work, as players ruled out on record no longer appear in them. Across the change, compare requests or minutes per find, not pass rates.
- The archives of starting players are no longer kept in the response cache: of 3,688 players checked by 14 runs, only 104 were met by more than one. A much narrower band could change that.
