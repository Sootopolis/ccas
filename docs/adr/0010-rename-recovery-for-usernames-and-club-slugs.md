# Recover renamed usernames and club slugs instead of treating a 404 as death

**Status:** Accepted, 2026-05-07 (#23); the tombstone consequence superseded in part by [0016](0016-identity-is-the-id-names-are-observations.md) (#254) — for clubs 2026-09-21, for players 2026-09-26. Neither `club.slug` nor `player.username` carries a unique index any more, so nothing needs a `_stale_<id>` to free a slot, and the code writes none: a club or player whose name another has taken holds none in `club_name` / `player_name`. The tier design below stays live for both. Amended by #504 (Tier B's club lookup moved into `ClubSlugRenameResolver`). Amended by #593 (a resolution that cannot tell fails, rather than reading as no rename). Amended by [0036](0036-a-member-we-cannot-check-stays-a-member.md) (#606, #609): Membership leaves the member unchecked, or a new name on the roster unread, on that failure, rather than failing the run. Amended by #629: with no hint, a username's verification checks the id of the player Tier A found.

## Context

Chess.com permits handle changes. When a player or club is renamed, the old username or slug starts 404ing while the entity itself is still reachable under a new name. Treating the 404 as permanent loses the entity and its history; treating every 404 as a rename would burn requests on handles that genuinely no longer exist.

A 404 is also not stable over time: `"X not found"` bodies are timeline-unstable, and a username or club slug can flip 404 → 200 when someone later registers that handle.

## Decision

`UsernameRenameResolver` and `ClubSlugRenameResolver` (`ccas.analysis.apps`) recover the current canonical name, in tiers, cheapest first. `ZIO.collectFirst` runs each tier only when the previous one returned `None`.

- **Tier A — pure DB lookup.** `Player.selectByUsername` plus `PlayerSnapshot.selectLatestPlayerIdByUsername` for players; `Club.selectId` for clubs. Succeeds whenever our DB already learned the rename by some other path.
- **Tier B — the board-endpoint trick.** `PlayerMatchRef.findOrInfer` → `ApiMatchBoard`, eliminating the opposing side's known canonical name; or `ClubSlugRenameResolver.slugFromMatchRef` → the match's team URL.
- **Tier C — admin clubs (clubs only).** Closes the gap for a club that has never played a match, where Tier B is a no-op. Loads stored `ClubAdmin` rows for the `clubIdHint`, fetches each non-tombstoned admin's `/pub/player/{u}/clubs`, filters out slugs a known club holds now via `ClubName.selectHeldSlugs` (those would have surfaced in Tier A), and returns the first slug whose verified `ApiClub.clubId` matches the hint. Bounded by the admin count, short-circuits on first hit. `ClubDataApp.refreshClub` passes `Some(club.clubId)`, so Tier C is reachable from the typical call site.

Tier A accepts an unambiguous match only. With a `playerIdHint` it can detect a recycled handle directly — the freed username re-registered by someone else — and without one it accepts a snapshot match only when exactly one player matches.

A verification fetch confirms the `playerId` / `clubId` matches the hint before the new name is returned. With no hint, a username's verification checks the player Tier A found instead: the name our records give that player may since have passed to another account. A 404 on verification means the resolver guessed wrong — for a username, only a reported one (below) — and it returns `None` so the caller's original 404 propagates unchanged. `UsernameRenameResolver.resolveAndReconcile` additionally runs `PlayerUpdater.reconcile` against the verified `ApiPlayer`, so the `player` row carries the new username and future lookups skip the resolver entirely.

### Recovery runs only on a canonical 404 body

The entry points gate on `ReportedNotFound` — the canonical Chess.com `X "id" not found.` shape — rather than on any 404. Transient backend 404s carry `An internal error has occurred` (codes 0 / 3024 / 403) and are roughly 93% of `/club/{slug}` 404s per the #3 survey, so gating this way is what keeps Tier C's admin fan-out from firing on noise. On `/pub/player/{username}` the survey found 404s are 100% genuine, so the gate is a no-op there today; it stays for symmetry and for resilience to future maintenance-mode behaviour.

Callers wire recovery in via the `withPlayerRenameRecovery` and `withClubSlugRenameRecovery` extension methods on any 404-prone effect, or `UsernameRenameResolver.fetchOrRecover` for the common "fetch `ApiPlayer` with rename fallback" shape.

**A tier that cannot answer falls through; a resolution that cannot tell fails.** A tier whose resource fails — a Tier B board or tournament, a Tier C club list, a 5xx or an unreadable body — yields "no rename inferred", so the caller's original 404 stands: that resource will most likely fail the same way next time, and failing on it would leave the name unresolvable for good. Two failures are different, since they say nothing about the name and a caller would read "no rename" as the entity being gone, removing a club admin or closing a membership (#593). Each fails the resolution with its own error instead, so the caller takes its failure path:

- a database error, in any tier of either resolver: the database not answering is not the name's absence;
- a username's verification fetch failing other than by a reported 404, including a 404 with an internal-error body. A club's verification still fails on a 5xx or an unreadable body, but reads that 404 as a wrong guess: on `/club` it is about 93% of 404s and sticks to a slug for days, so failing on it would fail those clubs on every sweep, whereas on `/pub/player` none has been seen ([docs/chess-com-api.md](../chess-com-api.md#a-404-can-mean-absent-or-broken)).

## Consequences

- A player or club whose canonical name cannot be discovered — no match refs, no snapshot history, no admin signal — is tombstoned with a sentinel `_stale_<id>` (`PlayerUpdater.archiveAndUpdate` for recycled-handle cases, `Club.resolveStaleSlug` for fresh slug-discovery failures) so the UNIQUE constraint slot is freed.
- Tombstoned rows are skipped at iteration sites (for example `HistorySeeding.seedFromMemberMatches`) and rendered as `<unknown player #<id>>` / `<unknown club #<id>>` through `Player.displayUsername` and `Club.displayName`.
- The collision-safety of the `_stale_<id>` format is tracked in [Sootopolis/ccas#21](https://github.com/Sootopolis/ccas/issues/21).
- High 404 counts on cancelled matches remain expected noise and are not a rename signal.
- Slug-rename recovery is deliberately **not** wired into `ClubSlugRenameResolver.resolveOrFetch`. When this was decided the resolver derived its `clubIdHint` from the very current-name lookup `resolveOrFetch` had just performed and failed, so Tier A and Tier B both no-opped and the wrap could not fire. Since #254 the hint also comes from a name's former holders in `club_name`, so the wrap could now fire for a slug we have seen before; wiring it is a separate decision. A recovery primitive keyed on match id (via `unresolved_match_club.match_id`) could plug in there once it exists.
