# Chess.com's public API: how it behaves

Chess.com documents its [published-data API](https://www.chess.com/news/view/published-data-api) as a list of endpoints and fields, not as a contract, so what it actually does has been learned by running against it. This page records what is easy to get wrong. Each entry gives the behaviour, what code must not assume because of it, and where and when it was learned, so a reader can judge whether it still holds.

Unlike an ADR, this page describes a system we do not control: edit an entry in place when Chess.com changes or an observation proves wrong. A decision taken because of an entry belongs in an ADR that links here, and code that relies on an entry cites this page and the entry's heading.

## Accounts

### Closing an account does not end its club memberships

A closed account's `status` becomes `closed`, `closed:fair_play_violations` or `closed:abuse`, and it drops out of every club's member list, which shows only active accounts. It is still a member: its own club list keeps showing the clubs it belonged to at closure, and if the account is reopened it reappears in their member lists with its original `joined`. Its profile is still served under its username, with the new `status` and its `last_online`, which precedes the closure, until the account is [renamed](#closed-and-dormant-accounts-are-renamed).

Never read a closed account's absence from a roster as leaving.

*Operator's account, 2026-10-09 ([#302](https://github.com/Sootopolis/ccas/issues/302)); closed profiles served by name since Membership first recorded closures, 2026-03-11. On 2026-10-14, 211 of 215 closed accounts Membership had ended a row for still listed the club with that row's `joined`, 3 no longer listed it, and 1 no longer answered ([#311](https://github.com/Sootopolis/ccas/issues/311)).*

### Closed and dormant accounts are renamed

Some closed accounts are later renamed to `x-` and ten digits. In the two cases watched closely, that happened about ten days after the last visit, which matches the waiting period of Chess.com's [account deletion](https://support.chess.com/en/articles/9829268-how-can-i-delete-my-account). Fair-play closures, and accounts unused for years, have been given an `-inactive` suffix, and the freed name can go to another account. The old name then 404s or answers for someone else.

Never infer an account's status or history from its name: these patterns are observed, not documented, and an ordinary name can follow them. Fetch what a closed account still shows soon after it closes, under a name its profile has just answered to.

*Five renames recorded in `player_name` since 2026-03; one freed name re-registered within hours, 2026-09-07 ([#311](https://github.com/Sootopolis/ccas/issues/311)).*

### Usernames change, and a freed one can be taken

After a rename the old username 404s, and may later answer for whoever registers it. The API has no lookup by player id, so a renamed account is found again only through a page that shows its new name, such as a match board or a tournament ([0010](adr/0010-rename-recovery-for-usernames-and-club-slugs.md), superseded in part). Identify a player by `player_id`, never by username ([0016](adr/0016-identity-is-the-id-names-are-observations.md)).

Asking again under a name that 404'd has not found the account again: what found it was a page showing its new name, such as a club's admin list. Wait for a new name before asking again.

*2026-05-07 ([#23](https://github.com/Sootopolis/ccas/issues/23)). On 2026-12-05, 93 player names that had 404'd in MatchRef within the previous 11 days were asked again: 85 still 404'd, 7 had been given new names by other jobs (6 through ClubData's admin lists, 1 through Recruitment), and 1 answered under the old name with no matches, possibly for another account ([#577](https://github.com/Sootopolis/ccas/issues/577)).*

A player can rename back to a name they held before, so a former name is not a dead one: it may answer for them again. By 2026-12-13 production's name history held 48 renames back to a former name. For the 12 checked that day, the name held answered for the same player and each earlier name fetched 404'd. One player changed names 5 times in 12 minutes.

*2026-12-13 ([#629](https://github.com/Sootopolis/ccas/issues/629)).*

A club's admin list can go on naming an admin's old name after the rename, in one case for 1.7 hours or more, while the name itself 404s. So an admin-list name that 404s is most often an admin we know under their new name, but nothing in the response says which; store it as theirs only where something else ties them to that club ([0010](adr/0010-rename-recovery-for-usernames-and-club-slugs.md), superseded in part).

*Inferred, not reproduced, 2026-12-14 ([#634](https://github.com/Sootopolis/ccas/issues/634)): from 2026-11-14 to 12-11, 10 player names 404'd while ClubData read admin lists, each 2 minutes to 1.7 hours after another source had shown its holder's new name; all 10 holders were admins, of 2 to 38 clubs each.*

## Clubs

### A member list shows each active member's current membership

`/pub/club/{slug}/members` lists active accounts only (see [closed accounts](#closing-an-account-does-not-end-its-club-memberships)), each with the `joined` of its current membership. A member who leaves and comes back gets a new `joined`; a reopened account keeps its original one. The same `joined` seen again is therefore the same membership.

Never let a save depend on this ([0026](adr/0026-a-join-the-rows-cannot-place-changes-no-row.md)).

*Operator's account, 2026-10-09 ([#302](https://github.com/Sootopolis/ccas/issues/302)).*

### A recent `joined` can lie in the future

A club join is stamped 8 hours late: a member list gives a recent member a `joined` up to 8 hours after the response that carries it, and the player's own club list gives the same value as both `joined` and `last_activity`. The value is not corrected once its time passes, so a `joined` that is not ahead is late in the same way, with nothing to tell. For a club that takes applications, an uninvited player is listed once an admin approves their request, possibly long after they made it, and which of the two `joined` gives has not been observed. So never take `joined` as earlier than when the list was read, nor a membership whose `joined` has not yet come as current: a row keeps the rosters around its start, and dates it from the first that listed it ([0038](adr/0038-a-membership-start-is-a-window.md)).

Other timestamps checked show no such shift: games' `end_time` in archives and on match boards, current daily games' `last_activity`, a profile's `last_online`, and a daily match's `start_time` and `end_time`.

*Observed 2026-12-16: `the-great-british-empire` listed `gametelerna` at 2026-12-17T00:42:49Z when read at 16:55Z, and the club's reconcile at 13:42Z had not listed them. At 17:21Z `chess-com-developer-community`'s list held 9 such joins, the furthest 7.76 hours ahead; at 21:04Z each still had the same `joined`, three of them now past, and every join added since was ahead too. None of `team-england`, `team-usa-live` or `team-romania` held one at 17:21Z. A reconcile on 2026-12-09 at 11:16Z read `syleja`'s rejoin as 15:53:00Z, and the list still gave that a week later. Of the joins Neon held with an invite from Recruitment before them, 29 of 91 up to 2026-10-31 came less than 8 hours after the invite, as soon as 0.39 hours; none of the 11 since 2026-11-01 did. That fits a shift beginning around then, but rests on few joins ([#658](https://github.com/Sootopolis/ccas/issues/658)).*

*2026-12-17: in the Chess.com developer community, another user joined a club at 17:12 and read back a `joined` with the same minutes and an hour 8 ahead of UTC; Chess.com staff replied that the current API is not getting updates. The operator reports that clubs taking applications admit uninvited players on an admin's approval. Read at 09:38Z, 3,023 December archive games, 47 current daily games and 13 profiles held values from the previous 8 hours and none ahead; matches scheduled for 11:00 and 13:45 the day before started at 11:04:06 and 13:49:06. CCAS's stored fetches since 2026-11-01 hold 24 matches and 32 board games that ended in the 8 hours before the fetch, none after it. A profile's `joined`, a club's `created`, and live match and tournament times had no recent values to test. The operator joined an open club, `hikaru-nakamura-fan-club`, seconds before a read at 22:20:03Z: both its member list and the operator's own club list gave a `joined` of 06:19:44Z the next day, 8 hours after a time 19 seconds before the read, and the club list gave the same value as `last_activity`.*

*2026-12-18: joins of invited players up to 2026-10-31T17:17Z were listed 0.39 to 5.9 hours after the invite (15 under 6 hours), so the shift was then at most 0.39 hours; of the 11 since, the closest was 8.83 hours. It began between that join and 2026-11-10, a window holding the end of US daylight saving on 2026-11-01, so its size may change when it returns on 2027-03-14 (#662).*

### A member list is built for each request

`/pub/club/{slug}/members` comes back with `cache-control: max-age=5`, a `last-modified` equal to the response time, and a Cloudflare cache miss: the roster is current when it arrives. A reconcile can therefore date what it saw by when the response arrived.

*Measured 2026-10-09 ([#302](https://github.com/Sootopolis/ccas/issues/302)).*

### Slugs change, and a response can answer under another one

A renamed club's old slug 404s, and may later answer for another club ([0016](adr/0016-identity-is-the-id-names-are-observations.md)). Chess.com can also answer a request under a slug it has normalised away, so take a club's current slug from the `@id` in the response, never from the slug requested.

A match page names its teams by the slugs they hold now, not those they played under, so a stored match finds a renamed club again. Two clubs can swap slugs, leaving neither old one to 404.

*Renames 2026-05-07 ([#23](https://github.com/Sootopolis/ccas/issues/23)); normalisation 2026-09-16 ([#254](https://github.com/Sootopolis/ccas/issues/254)). Read 2026-12-25 ([#727](https://github.com/Sootopolis/ccas/issues/727)): match 1895227, played in January 2026 as "C.A. Nueva Chicago vs C.A Los Andes", gave its first team as `dartford-fc-2`, the slug that club had held since it swapped with another by 2026-09-27.*

### A player's club list names clubs by slug only

`/pub/player/{username}/clubs` gives each club's `name`, `url`, `joined` and `last_activity`, but no id, and no id of the player either. Match it against every slug a club has held, and resolve an unfamiliar slug before concluding that a club is not on the list ([0016](adr/0016-identity-is-the-id-names-are-observations.md)). Ask for it under a name the player's profile has just answered to, since a name can [pass to another account](#closed-and-dormant-accounts-are-renamed).

*2026-10-09 ([#302](https://github.com/Sootopolis/ccas/issues/302)).*

### `last_activity` is not a club's last activity

Active clubs have reported timestamps more than twelve years old. Use the latest match stored for the club instead.

*2026-04-11.*

### A club can be reported missing for months

`/pub/club/{slug}` and `/pub/club/{slug}/matches` can both answer `Club "…" not found.` for months with rename recovery finding nothing, while the admins we hold for the club are still recorded as active. A renamed club answers the same way, so this does not prove the club closed. Count it apart from failures, and keep asking: [a 404 is not permanent](#a-404-is-not-permanent).

*2026-11-02 ([#236](https://github.com/Sootopolis/ccas/issues/236)): four clubs, last fully refreshed between 2026-05-30 and 2026-07-31 or never, on nearly every sweep since at least 2026-10-12.*

### A club's match list can fail while its profile answers

`/pub/club/{slug}/matches` can return 500 for weeks while the club's profile works, so one failing endpoint says nothing about the other. Do not expect a JSON body: on 2026-11-02 the 500 carried an HTML page from Cloudflare headed `421 Misdirected Request`.

A player's `/pub/player/{username}/matches` can fail the same way. Their monthly game archives then still show which matches they played: each match game carries the match's URL in `match`, and its name in the PGN's `Event`. They don't say which club the player was on the side of.

*`botvinnik-chess-school`, on nearly every sweep since at least 2026-10-12 ([#236](https://github.com/Sootopolis/ccas/issues/236)). One player's list, on every run from at least 2026-11-23 to 2026-12-23, while their profile, stats, clubs, tournaments and 100 archives answered; they had played 16,442 matches ([#684](https://github.com/Sootopolis/ccas/issues/684)).*

## Club matches

### Registration follows membership

A player can register for a club match only as a member of exactly one of its two clubs. Leaving that club before the match starts removes them from it; once it has started they stay on their side whatever they do, including joining the other club. So a player on a club's side of a started match was its member when the match started, and a player on the other side was not.

*Operator's account, 2026-10-09 ([#302](https://github.com/Sootopolis/ccas/issues/302)).*

### The match endpoint lags the game archives

For a match's games and results, prefer the players' game archives. How long the lag lasts is not known; `StatsApp.SettleHours` allows for it.

*Recorded by 2026-08-12 ([#208](https://github.com/Sootopolis/ccas/pull/208)). No lag measured on 2026-12-23 ([#646](https://github.com/Sootopolis/ccas/issues/646)): the pages of 182 running matches showed all 713 of their games found in 185 players' December archives, 8 of them ended less than 12 hours before. That is one moment, and it can't show a lag the archives share.*

### A cancelled match reports itself finished

A cancelled match that still answers has `status: finished`, so `finished` does not mean the match was played. What marks one is that nobody did: no player on either side has a `board` or a game result, and both teams score 0. Either of those alone is too little to act on, since reading a played match as cancelled deletes its boards. A club's match list shows neither: there a cancelled match has its planned `start_time` and `result: draw`, like a drawn one. Many cancelled matches 404 instead, and a high count of those is expected noise, not an outage.

*Shape 2026-03-24; 404s recorded by 2026-08-12 ([#208](https://github.com/Sootopolis/ccas/pull/208)). Marker measured 2026-11-03 ([#416](https://github.com/Sootopolis/ccas/issues/416)): all 172 finished daily matches stored without boards answered this way, one with no players at all, and none of 100 random matches stored with boards did. List entries read 2026-12-25 ([#691](https://github.com/Sootopolis/ccas/issues/691)): eight cancelled matches, all alike.*

### A club's match list holds only its latest 500 finished daily matches

`/pub/club/{slug}/matches` lists every match in progress or registering, but under `finished` only the 500 most recent daily matches, plus its live ones. For a club playing a few dozen matches a year that reaches back to its founding; for one playing hundreds it reaches back a year or so. Players' own match lists reach years further, so a busy club's older matches are found only through them.

*Observed 2026-10-17: devon-chess's 500 reached 2009, the-great-british-empire's only January 2025, against 11,021 of its matches found through players' lists back to its founding in 2013.*

### An empty match list means the club has never played

`/pub/club/{slug}/matches` gives a club that has never had a match, started or in registration, an empty list: `{"finished":[],"in_progress":[],"registered":[]}`. Take that as an answer, unlike a [404](#a-club-can-be-reported-missing-for-months) or a [500](#a-clubs-match-list-can-fail-while-its-profile-answers), which say nothing about the club's matches.

*Observed 2026-12-30 ([#728](https://github.com/Sootopolis/ccas/issues/728)): 5,689 clubs had this list, and we held no match, match date or match ref for any of them.*

### A match can stay in registration for years

A match that never starts can stay under `registered` in its clubs' match lists, with `status: registration` on its own page, long after a club it is listed for stopped playing. The list and the page may give it no start time, or a planned one long past. So never take a registration as a sign that a club is active, nor its planned start as a start.

*Observed 2026-12-24 ([#691](https://github.com/Sootopolis/ccas/issues/691)): of 53 clubs with a match in registration, among those ClubData had left undated, 31 had last started a match over a year before. `teens-of-chess` last started one in October 2011 and still listed match 7268; `team-ivano-frankivsk` listed live matches planned for April 2020.*

### A player's match list has no dates

`/pub/player/{username}/matches` gives each match's `name`, `url`, `@id`, `club` and `board`, and the player's `results`, but no start or end time. It cannot say what happened in a period; the player's game archives can.

*Seen in the one response at `data/test/api/playerMatches.json`, 2026-11-03 ([#414](https://github.com/Sootopolis/ccas/issues/414)).*

### A player's match list and archives differ at the edges

The list includes finished matches where the player was on the team but got no board, with `results` and `board` null; the archives can't show those. The archives can show a match the list leaves out: one whose page reads `"status": "closed"`, which `ClubMatchStatus` does not decode.

*Observed 2026-12-23, five players with working lists: 511 of the 512 matches in their archives were on their lists, the other being closed match 427610, played in 2014. 34 of 478 finished matches listed had no board.*

### A board names a running game's players by URL

`/pub/match/{id}/{board}` gives a finished game's `white` and `black` as objects with a username, rating and result, but a running game's as bare profile URLs, with no `end_time`. A board can hold one of each, in either order. Read a side's name from either form, as `ApiMatchBoard.gameBetween` does: code that looks only at the object takes the running game for the other one.

*Observed 2026-12-22 on match 1964096, board 4 ([#681](https://github.com/Sootopolis/ccas/issues/681)): its first game, still running, was listed before its finished second. Of 93 stored boards with only the second game finished, 32 held it with no end date, as that mistake leaves it.*

### A match page can fail while its boards answer

`/pub/match/{id}` can answer with an [internal-error 404](#a-404-can-mean-absent-or-broken) for days while `/pub/match/{id}/{board}` answers for every board, so a failing page is no reason to leave the match's results unread. Past the last board, the board endpoint answers 404 with `Match "5008482" doesn't have board "15".`, which our classifier takes for a malfunction, since it looks for `not found."`.

*In the 30 days to 2026-12-22, 57 match pages failed this way, one of them 7 times between 3 and 21 December. That day all 24 boards of two failing matches, 5008482 and 5003638, answered ([#682](https://github.com/Sootopolis/ccas/issues/682)).*

### Old matches still answer, boards included

`/pub/match/{id}` and `/pub/match/{id}/{board}` still answer for matches finished many years ago, the board with each game's id, times and ratings. So a result stored without its end date can be dated later.

*Observed 2026-12-29 ([#704](https://github.com/Sootopolis/ccas/issues/704)): 80 boards of 78 matches finished from 2009 to 2026 all gave both games' end dates. For 70 of the matches the page was read too, and its clubs, scores and player names agreed with those stored in May 2026.*

### A board shows its players' current names

A finished board names its players as they are called now, not as they were when they played, a closed account's `x-` name included. That is what makes it a way to find a renamed player. Our copy can be behind: we cache a finished board for the hour its headers allow, so one that still shows the old name cannot say there is no new one.

*Observed 2026-12-25: 50 of 50 renamed players' boards led to them, and a player closed for fair play showed as `x-` and ten digits. One board still showed the old name 56 minutes after we recorded the rename, and the new one later that day ([#721](https://github.com/Sootopolis/ccas/issues/721)).*

### A board's score shows a fair-play removal

A board's `board_scores` allow for fair-play removals while its games keep their real results: a removed player scores 0 for every finished game and the opponent 1, or each scores ½ if both were removed. So a score that disagrees with the finished games means a removal. One that agrees doesn't rule a removal out, since the removal of a player who lost every game changes nothing, nor does removing both after a win each. How an [aborted game](#archives-list-aborted-games-which-are-double-forfeits) scores is unknown, so infer nothing from a board that has one.

*2026-12-22 ([#682](https://github.com/Sootopolis/ccas/issues/682)): of 120 boards read live, the scores of the 95 without a removal all agreed with their games. Of the 25 with one, 8 disagreed, each as the removal gives, and 17 agreed.*

## Tournaments

### `status` is unreliable

Do not branch on a tournament's `status`.

*Recorded by 2026-08-12 ([#208](https://github.com/Sootopolis/ccas/pull/208)).*

### A tournament's pages order its players differently

A tournament's own page and its round 1 page both have a `players` list, but in different orders, and the tournament's own can be shorter than its registered count. A position taken from one page means nothing on the other.

*Observed 2026-12-25: for 25 renamed players, the position stored from round 1's page led to them there every time, and once on the tournament's own page; one tournament's own page listed 25 of its 61 registered players ([#721](https://github.com/Sootopolis/ccas/issues/721)).*

### A round 1 page changes order while the round is played

The round 1 page lists its players group by group, and each group by points, then tie-break. So while a daily tournament's round is being played, results move players about within their group, and a stored position can come to show someone else. Every player checked was still less than a group's length away. A live tournament is a single group of any size, and none has been seen to change order.

*Observed 2026-12-27: 17 of 510 renamed players' stored positions showed someone else, 16 of them one to six places from the player and the last, who had since renamed again, one place; so did 4 of 400 players who had kept their name. All 21 tournaments are daily, and 17 were still in progress ([#732](https://github.com/Sootopolis/ccas/issues/732)).*

*Observed 2026-12-27 ([#741](https://github.com/Sootopolis/ccas/issues/741)): of 242 positions stored for daily tournaments, half of them for the newest accounts, 47 showed someone else, and all 47 players were less than their group's length away. The 43 groups read were each together on the page, in points and tie-break order. The largest group in 212 tournaments had 12 players; Chess.com's help pages give no limit.*

### A tournament's round 1 page can fail for weeks

`/pub/tournament/{slug}/1` can answer with an [internal-error 404](#a-404-can-mean-absent-or-broken) for weeks. That says nothing of who played, so never record a player as absent from a tournament on a failed page.

*In the 30 days to 2026-12-25, 9 round 1 pages failed this way, five of them Daily Chess Championships. Those of 2022, 2023, 2024 and 2026 failed in each of the four big MatchRef runs between 2 and 18 December ([#696](https://github.com/Sootopolis/ccas/issues/696)).*

### A player's tournament list names tournaments they never played in

`/pub/player/{username}/tournaments` lists under `finished` or `in_progress` tournaments the player withdrew from or only registered for, and round 1's `players` leaves them out. So being on the list does not mean being on the page.

*Observed 2026-12-25, for 40 players MatchRef could not resolve: none was on round 1's page of the smallest tournament on their list, and 39 of the 40 entries had the status `withdrew` or `registered` ([#696](https://github.com/Sootopolis/ccas/issues/696)).*

## Field values

### Enum fields are not spelt alike

`league` is capitalised (`Wood`, `Legend`) and `title` is upper case (`GM`), while `status`, `time_class`, `rules`, `result`, `turn` and `visibility` are lower case, with their own oddities: `50move`, `timevsinsufficient`, `closed:fair_play_violations`. Our decoders match exactly, so take a new value's spelling from a real response rather than from a sibling field, and expect a value we do not know to fail the whole response. Decode a field as an enum only where something reads it, so a value it gains costs nothing: `league` and `turn` stay out of our decoders, and `rules` and `visibility` are kept as plain text for later use ([#414](https://github.com/Sootopolis/ccas/issues/414)).

*Observed 2026-11-02 in 389 live responses, in `data/test/api/`, and in other projects' captured profiles up to June 2026 ([#264](https://github.com/Sootopolis/ccas/issues/264)); `50move` and the variant results carry over from the decoders before that. Not in those samples, and assumed to match their siblings: the titles `WIM`, `WCM`, `WNM` and `M`, a match's `aborted` status, `bullet` and `mod`.*

### Country codes are Chess.com's own

A profile's `country` is a URL ending in a two-letter code in capitals, and `/pub/country/{code}` 404s for any other, the same code in lower case included. The set is close to ISO 3166 but not the same, and the published list of extra codes is out of date, so check a code against `CountryCode` rather than for its form: `UK` and `EN` look right and are not codes.

- England (`XE`), Scotland (`XS`) and Wales (`XW`) are separate from the United Kingdom (`GB`), so a list meant to cover Britain needs all four.
- `EU`, `XO` (Olympic) and `XT` (Chinese Taipei, beside `TW`, Taiwan) are accepted but not documented.
- `XP` is Paralympic, where the documentation says Palestine, which is `PS`.
- Some ISO codes are refused, `AQ` and `BQ` among them.

*Observed 2026-12-26, asking `/pub/country/{code}` for all 676 pairs of letters: 244 answered and 432 were reported not valid ([#724](https://github.com/Sootopolis/ccas/issues/724)). Which of them players use was not looked at.*

### Archives list aborted games, which are double forfeits

A player's monthly archive can hold a game whose two sides both read `"result": "aborted"`. These are not games nobody started: those checked have moves, and their PGN reads `[Result "1/2-1/2"]` and `[Termination "Double forfeit"]`, so do not take the PGN's result for a draw. Neither side scored, so we count them as neither played nor finished (`ApiPlayerArchive.playedGames`), and History scores one in a club match 0–0 and warns, keeping `aborted` as the game's detail when both sides report a result, since none has been seen there; whether Chess.com's match score counts it 0–0 too is unknown. They look like live games cut off from outside: a tournament's end, mostly. Whether `timeout_percent` or the stats `record` counts them is untested; the 2026-11-13 note on `timeout_percent` guessed at an aborted daily game absent from the archive, which these live ones leave untouched.

*Observed 2026-11-26 ([#558](https://github.com/Sootopolis/ccas/issues/558)): 18 such games in 14 candidates' archives, from 2026/08 to 2026/11, failed a Recruitment run's decoding; Recruitment runs from 2026-11-15 to 2026-11-22 had decoded those months without one, so Chess.com appears to have begun listing them then, past months included. All 18 were rated live games — blitz, rapid and bullet, one chess960, 11 in tournaments — and none daily. All 18 had moves, 12 to 95 half-moves; the 11 tournament games ended on the hour or half-hour with time on both clocks.*

*Observed 2026-11-29, sampling 60 players' archives for 2026/08 to 2026/11 (33,159 games; team-match regulars and members of one club, so daily-heavy): 24 aborted games, 23 of them in live tournaments, spread over 15 days to 2026-11-27. None among 10,331 daily games, 5,222 of them in team matches. The sample held no live team-match games.*

### A game's `rating` is the one for its own rules

In a rated game of a player's monthly archive, each side's `rating` is that player's rating at the game's own `rules` and time class, once the game had ended. So a daily chess960 game (`"rules": "chess960"`) carries the `chess960_daily` rating, which can be hundreds of points from the `chess_daily` one. Read `rules` before taking a rating for a player's standard one.

*Observed 2026-12-23, 20 players with rated daily games of both kinds since September ([#709](https://github.com/Sootopolis/ccas/issues/709)): the rating in the latest rated game of each kind equalled the `last.rating` of `chess_daily` and `chess960_daily` in the player's stats, 40 times out of 40. A player's two ratings were 80 points apart at the median, and 598 at most. Unrated games were not checked.*

### `timeout_percent` counts rated standard games only, rounded down

A player's daily `timeout_percent` is, as nearly as we can reproduce it, the timeouts among their **rated** standard daily games that ended in the last 90 days, divided by those games, rounded down, leaving out games in which nobody moved, whoever won them. A thematic game's PGN starts from its set-up position (`[SetUp "1"]`, `[FEN ...]`) without the opening moves that led there, so "nobody moved" counts from that position. Team-match games count when rated, as nearly all are; a match can be unrated, and nothing in the match endpoint says so, only each game's own `rated`. Casual (unrated) games do not count, and chess960 has its own figure under `chess960_daily`.

So it can read 0 while the archives hold a recent timeout: one in an unrated game, one in a game nobody moved in, or one among more than a hundred rated games. Do not take 0 to mean no recent timeouts; count them in the archives, choosing which games count. The `record` beside it is counted differently, over every rated standard daily game, no-move games included. The website's stats page can disagree with the API's figure: for one player it showed 15.4% over the 13 games of their record, as the rule gives, while the API read 14.

*Observed 2026-11-03 in production's `player_recruitment_cache`: 56 of 13,521 rows read 0 against a team-match timeout within 90 days; one player was invited about 9 hours after the timeout, on 2026-10-27 ([#417](https://github.com/Sootopolis/ccas/issues/417)).*

*Observed 2026-11-13, comparing live stats with the same moment's archives for 20 recent candidates. Of 10 chosen for reading 0 in the cache despite a recent timeout, 5 had timed out only in unrated games and 4 had 1–3 rated timeouts among 224–610 rated games; the tenth now read 25, from 1 rated timeout in 4 rated games. All 10 chosen for a positive rate with no timeout in the cache had timed out in rated team-match games. Over 120 days, 6 of the 20 players' 1,061 daily team-match games were unrated, none of them a timeout, so whether an unrated match timeout counts is untested. Chess960 explained none of the zeros. The rate may lag by up to a day: in the cache's rows that passed every filter, 7 of 11 timeouts under a day old read 0, against 26–33% at every older age.*

*Observed 2026-11-13, adding 50 candidates with a positive rate. The rule above reproduced 67 of the 70 rates; no part of it broke a player who fitted without it, except as below. Two misses were small accounts reading as if they had one game more than their own record; an aborted rated casual game, counted by the rate but absent from the archive and the record, would explain both, but that is untested, and a minimum of 5 games, the website's threshold for showing stats, broke five other small accounts. The third fits only if one no-move team-match game its opponent resigned is counted; counting all such match games fits 68, but no other player's rate tells the two apart, while no-move tournament resignations had to be left out. No rated casual game with no moves appeared in the 70 players' last 90 days. For all 16 players with at most 24 months of archives, the `record` equalled their whole archive's rated standard daily games.*

## Errors and limits

### A 404 can mean absent or broken

A body of the form `"X \"id\" not found."` reports that the thing does not exist, and is an answer. Any other 404 body is a malfunction, except [past a match's last board](#a-match-page-can-fail-while-its-boards-answer): on 2026-09-08, 71 club slugs returned an internal-error 404 (`code: 3024`) every day ([0019](adr/0019-a-reported-404-is-an-answer.md)).

*2026-09-09 ([#234](https://github.com/Sootopolis/ccas/issues/234)).*

On player profiles, the malfunction has not been seen: all 21 profile 404s in the 30 days of `api_fetch_failure` to 2026-12-09 were reported ones, so rename recovery fails on an unreported one rather than reading it as absence ([0010](adr/0010-rename-recovery-for-usernames-and-club-slugs.md), superseded in part).

*2026-12-09 ([#593](https://github.com/Sootopolis/ccas/issues/593)).*

On club profiles it comes and goes: production recorded none in the 30 days to 2026-12-25, when every profile 404 was a reported one.

*2026-12-25 ([#727](https://github.com/Sootopolis/ccas/issues/727)).*

### A 404 is not permanent

"Not found" bodies are timeline-unstable, and a username or slug can go from 404 to 200 when someone registers it later ([0010](adr/0010-rename-recovery-for-usernames-and-club-slugs.md), superseded in part).

*2026-05-07 ([#23](https://github.com/Sootopolis/ccas/issues/23)).*

### A 502 passes in seconds; a 500 stays on one URL

Server errors come in two kinds. A 502 hits many different URLs at once and is gone seconds later. A 500 sticks to one URL for weeks while everything else answers (see [a club's match list can fail while its profile answers](#a-clubs-match-list-can-fail-while-its-profile-answers)). So retry a 502 and leave a 500 alone, and read 5xx across many URLs at once as Chess.com failing ([0032](adr/0032-a-streak-of-server-errors-is-an-outage.md)).

*2026-11-06: 17 different club profiles answered 502 within 9 s. 2026-11-09 to 2026-12-07: 36 500s on 4 URLs, never more than 2 different URLs in any 5 minutes; no 502, 503 or 504 ([#579](https://github.com/Sootopolis/ccas/issues/579)).*

### Rate limits are unpublished

Every limit measured so far is on the rate of requests, in round numbers per minute, and it changes without notice. Past it, Chess.com sometimes refuses only the excess, and sometimes everything for 60 s. Cloudflare's rate-limiting rules can do either. The page says "Too many connections" and that "your device has been frozen" in both cases. It is 1.3 MB of HTML that differs every time, so don't store it. The client measures the limit as it goes ([0043](adr/0043-a-refusal-measures-the-limit.md)).

- **April 2026:** at 8 requests in flight, sending one every 50 or 60 ms drew 429s. Every 75 ms drew none, except in one session that overlapped another.
- **2026-05-13 to 2026-12-18:** none in 4.7M requests, at up to 20 in flight, 75 ms apart (about 13 a second at most).
- **2026-12-20 to 2026-12-22:** about 500 a minute, only the excess refused.
- **2026-12-22 to 2026-12-28:** none in 226,987 requests at 120 ms apart, just under 500 a minute ([#673](https://github.com/Sootopolis/ccas/issues/673)).
- **2026-12-29:** 150 a minute, then everything refused for 59 to 60 s, about 50 times in a row ([#763](https://github.com/Sootopolis/ccas/issues/763)).
- **2026-12-30:** 300 a minute, only the excess refused, at 01:07 and from 10:06 to 11:33 UTC.

**Requests one at a time are promised no limit, and we have not tested that.** Chess.com [says](https://www.chess.com/news/view/published-data-api) that serial access is unlimited, and that parallel requests may be answered with a 429. The most we have sent one at a time is 18 in a row, unrefused. No limit on requests in flight has shown in our data.

**To measure it again:** count the `api_response_cache` rows whose `fetched_at` falls in the minute before a 429 in `api_fetch_failure`, and scale by the requests per cached answer (`attempts` over cached rows, for the same session: 2.21 for a ClubData sweep, which caches only some answers). Since #763 `client_stats.allowed_per_minute` holds the client's own count, on the rows whose `paced_at` is after their `started_at`: the rest repeat an earlier session's. A block shows as minutes with refusals and no answers.

Cloudflare sometimes answers with a challenge 403, which says nothing about the resource; other 403s are permanent.

*2026-12-30 ([#763](https://github.com/Sootopolis/ccas/issues/763)); the challenge, 2026-04-01.*

### Conditional requests are ETag-only

The origin ignores `If-Modified-Since` in any format, and sends `Last-Modified` in a form RFC 7231 does not allow ([0007](adr/0007-response-caching-in-postgres.md)).

*2026-04-17.*
