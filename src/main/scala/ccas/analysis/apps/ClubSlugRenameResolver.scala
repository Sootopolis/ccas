package ccas.analysis.apps

import zio.{RIO, Task, ZIO}

import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.{Club, ClubAdmin, ClubMatchRef, ClubName, Player, PlayerName}
import ccas.api.club.ApiClub
import ccas.api.clubmatch.TeamMatchTeams
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubSlug, Username}
import ccas.api.player.ApiPlayerClubs
import ccas.utils.client.{onNotFound, swallowRecoveryErrors, ChessComClient, ReportedNotFound}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

/** Resolves the current canonical slug for a club whose previously-known slug 404s on Chess.com.
  *
  *  - **Tier A (DB lookup)** — never fires HTTP: the name `club_name` says the hinted club holds now, when it
  *    differs from the stale input. A caller with no hint gets the one `club_name` gives: the club that holds the
  *    stale slug, or alone held it.
  *  - **Tier B (match-ref endpoint)** — [[slugFromMatchRef]], which reads a `ClubMatchRef` board's team URL.
  *  - **Tier C (admin clubs)** — fetches each stored `ClubAdmin`'s `/pub/player/{username}/clubs` and looks for a
  *    slug whose `ApiClub.clubId` matches the hint. Bounded by the admin count, short-circuits on first hit, and
  *    closes the gap for a club that has never played a match.
  *
  * Verification fetches `ApiClub` for the candidate; on 404 the caller's original 404 propagates.
  *
  * Why the entry points gate on [[ccas.utils.client.ReportedNotFound]] rather than any 404 — it is what stops Tier
  * C's fan-out on noise: `docs/adr/0010-rename-recovery-for-usernames-and-club-slugs.md` (tombstones superseded).
  */
object ClubSlugRenameResolver {

  /** A club identified afresh from Chess.com: the canonical slug it answers to now, and the body that proved it.
    * Named rather than a pair because every rename path carries both, and a pair of them reads positionally.
    */
  final case class ResolvedClub(slug: ClubSlug, api: ApiClub)

  object ResolvedClub {
    def fromApi(apiClub: ApiClub): ResolvedClub = ResolvedClub(apiClub.canonicalSlug, apiClub)
  }

  /** Resolves the current slug for a `staleSlug` that 404s and persists it via `Club.upsert`, or `None` if no rename
    * can be inferred. The result carries the verified `ApiClub`, so callers don't have to refetch.
    */
  def resolveAndPersist(
    client: ChessComClient,
    staleSlug: ClubSlug,
    clubIdHint: Option[ClubId]
  ): RIO[PostgresClient, Option[ResolvedClub]] =
    for {
      // A candidate is verified against the hint its tiers searched with, derived or given: verified against no hint,
      // a derived candidate would accept whichever club answers to that slug now.
      effectiveHint   <- deriveHint(staleSlug, clubIdHint).swallowRecoveryErrors(s"slug hint for $staleSlug")
      candidateOption <- resolveCandidate(client, staleSlug, effectiveHint)
      resolvedOption  <- ZIO.foreach(candidateOption)(verify(client, _, effectiveHint)).map(_.flatten)
      _               <- ZIO.foreachDiscard(resolvedOption)(resolved => Club.upsert(Club.fromApi(resolved.api)))
    } yield resolvedOption

  /** Convenience: fetches `/pub/club/{slug}` and falls back to slug-rename recovery on 404. Returns the verified
    * (post-recovery) [[ResolvedClub]] — saves callers a re-fetch when they need both halves. On 404 with no rename
    * inferred, the original 404 propagates. Mirrors [[UsernameRenameResolver.fetchOrRecover]] for the club path.
    */
  private def fetchOrRecover(
    client: ChessComClient,
    slug: ClubSlug,
    clubIdHint: Option[ClubId]
  ): RIO[PostgresClient, ResolvedClub] =
    ApiClub.get(client, slug).map(ResolvedClub.fromApi).catchSome { case e: ReportedNotFound =>
      resolveAndPersist(client, slug, clubIdHint).someOrFail(e)
    }

  /** The profile of the club we hold `slug` for, under whichever name it answers to now, or `None` if none is found. Both
    * ways of losing a name land on the rename tiers, which verify their candidate against the id (ADR 0016): a slug that
    * 404s, and one that answers as another club. An answer with another id or slug than we hold is recorded under the
    * slug it shows. Where that is `slug`, now another club's, this closes our club's hold on it, which would otherwise answer
    * for the wrong club on every run.
    */
  def followClub(client: ChessComClient, clubId: ClubId, slug: ClubSlug): RIO[PostgresClient, Option[ResolvedClub]] =
    for {
      answerOption <- ApiClub.getOptional(client, slug)
      newsOption = answerOption.filter(apiClub => apiClub.clubId != clubId || apiClub.canonicalSlug != slug)
      _ <- ZIO.foreachDiscard(newsOption)(apiClub => Club.upsert(Club.fromApi(apiClub)))
      resolvedOption <- answerOption.filter(_.clubId == clubId) match {
        case Some(apiClub) => ZIO.some(ResolvedClub.fromApi(apiClub))
        case None          => resolveAndPersist(client, slug, Some(clubId))
      }
    } yield resolvedOption

  /** Chess.com answered `slug` as a different club from the one the caller resolved it to. */
  final class ClubMismatchException(slug: ClubSlug, expected: ClubId, actual: ClubId)
      extends RuntimeException(
        s"Club '$slug' now answers as club #${ClubId.unwrap(actual)} on Chess.com, not the resolved club " +
          s"#${ClubId.unwrap(expected)} — not running against a different club"
      )

  /** [[fetchOrRecover]] for a slug the caller already resolved to `expected`, failing with [[ClubMismatchException]]
    * if Chess.com answers with a different club. Without the check, a name that has moved to another club silently
    * retargets the job, and the upsert that follows takes the name from the club the caller meant (ADR 0016). `None`
    * skips the check.
    */
  def fetchExpecting(
    client: ChessComClient,
    slug: ClubSlug,
    expected: Option[ClubId]
  ): RIO[PostgresClient, ResolvedClub] =
    fetchOrRecover(client, slug, expected).tap { resolved =>
      ZIO.foreachDiscard(expected.filter(_ != resolved.api.clubId)) { id =>
        ZIO.fail(ClubMismatchException(slug = slug, expected = id, actual = resolved.api.clubId))
      }
    }

  private def tierADb(staleSlug: ClubSlug, clubIdHint: Option[ClubId]): RIO[PostgresClient, Option[ClubSlug]] =
    clubIdHint match {
      case None       => ZIO.none
      case Some(hint) => ClubName.selectCurrentName(hint).map(_.filter(_ != staleSlug))
    }

  private def tierBMatchRef(
    client: ChessComClient,
    clubIdHint: Option[ClubId],
    staleSlug: ClubSlug
  ): RIO[PostgresClient, Option[ClubSlug]] =
    ZIO
      .foreach(clubIdHint)(slugFromMatchRef(_, client))
      .map(_.flatten.filter(_ != staleSlug))
      .swallowRecoveryErrors(s"Tier B slug recovery for $staleSlug")

  /** The name the club's own match board reports for it. Reads a [[ClubMatchRef]], explicit row first and otherwise
    * inferred from `club_match` and promoted via [[ClubMatchRef.findOrInfer]], then takes the slug from that board's
    * team URL. `None` is every way this comes to nothing quietly: no ref to read, or a match Chess.com reports gone —
    * Tier B's answer to both is "try Tier C" (ADR 0019, #258). A board whose team URL names no club is a malformed
    * response rather than an absence, so it fails; #275 would have the decoder say that instead.
    */
  private[apps] def slugFromMatchRef(
    clubId: ClubId,
    client: ChessComClient
  ): ZIO[PostgresClient, Throwable, Option[ClubSlug]] =
    ClubMatchRef.findOrInfer(clubId).flatMap {
      case None      => ZIO.none
      case Some(ref) => teamsOfMatch(ref, client).flatMap(ZIO.foreach(_)(slugOfTeam(ref, _)))
    }

  private def teamsOfMatch(ref: ClubMatchRef, client: ChessComClient): Task[Option[TeamMatchTeams]] =
    RefHelpers
      .fetchTeamMatchTeamsResult(client, ref.matchId, ref.isLive)
      .flatMap(_.foldZIO(_ => ZIO.none, _.getValue.asSome, _.getValue.asSome))

  private def slugOfTeam(ref: ClubMatchRef, teams: TeamMatchTeams): Task[ClubSlug] =
    ZIO.attempt(ClubSlug.fromUrl(if (ref.isTeam1) {
      teams.team1.`@id`
    } else { teams.team2.`@id` }))

  /** Resolves a candidate fresh slug. A tier whose resource cannot answer yields `None`, so the caller's original 404
    * stands; a database error fails ([[swallowRecoveryErrors]]).
    */
  private def resolveCandidate(
    client: ChessComClient,
    staleSlug: ClubSlug,
    clubIdHint: Option[ClubId]
  ): RIO[PostgresClient, Option[ClubSlug]] =
    ZIO
      .collectFirst(
        List[RIO[PostgresClient, Option[ClubSlug]]](
          tierADb(staleSlug, clubIdHint),
          tierBMatchRef(client, clubIdHint, staleSlug),
          tierCAdminClubs(client, clubIdHint, staleSlug)
        )
      )(identity)
      .swallowRecoveryErrors(s"slug resolver for $staleSlug")

  /** Tier C: fans out across stored `ClubAdmin` rows for the hint, querying each admin's `/pub/player/{u}/clubs`
    * and looking for a slug whose verified `ApiClub.clubId` matches the hint. Slugs another known club holds
    * now are skipped; one `hint` holds is not, since a job running alongside may have recorded it after Tier A looked. A failed fetch yields `None`, to
    * preserve the caller's original 404; a database error fails ([[swallowRecoveryErrors]]).
    */
  private def tierCAdminClubs(
    client: ChessComClient,
    clubIdHint: Option[ClubId],
    staleSlug: ClubSlug
  ): RIO[PostgresClient, Option[ClubSlug]] = {
    val effect: RIO[PostgresClient, Option[ClubSlug]] = clubIdHint match {
      case None => ZIO.none
      case Some(hint) =>
        for {
          adminRows    <- ClubAdmin.selectByClub(hint)
          adminPlayers <- Player.selectByIds(adminRows.map(_.playerId))
          adminNames   <- PlayerName.selectCurrentNames(adminRows.map(_.playerId))
          // Surface DB drift (admin row references a player_id with no `player` row) so it doesn't masquerade as a
          // silently-shrunken admin set.
          _ <- ZIO.logDebug(
            s"  Tier C: ${adminRows.size - adminPlayers.size} admin row(s) for clubId=$hint had no Player row"
          ).when(adminPlayers.size != adminRows.size)
          // Skip closed/banned admins: their /clubs can't contain `hint`. Their `club_admin` row persists from a prior
          // refresh; `Player.status` was updated since via another code path (Membership/Recruitment/History). An admin
          // holding no name has nothing to be looked up under.
          usernames =
            adminPlayers.filter(_.status == PlayerStatusCategory.Active).flatMap(p => adminNames.get(p.playerId))
          result <- ZIO.collectFirst(usernames)(adminLookup(client, _, hint, staleSlug))
          _ <- ZIO.foreachDiscard(result) { fresh =>
            ZIO.logInfo(s"  Tier C slug recovery hit via admin lookup: $staleSlug → $fresh")
          }
        } yield result
    }
    effect.swallowRecoveryErrors(s"Tier C slug recovery for $staleSlug")
  }

  /** Per-admin step of Tier C: fetch the admin's clubs list, filter out slugs other clubs hold, and verify
    * candidates against `clubIdHint` via `ApiClub`. Per-admin failures (404, decode) return `None` so the outer
    * `collectFirst` advances to the next admin instead of aborting the whole tier.
    */
  private def adminLookup(
    client: ChessComClient,
    username: Username,
    hint: ClubId,
    staleSlug: ClubSlug
  ): RIO[PostgresClient, Option[ClubSlug]] = {
    val effect = for {
      apiClubs <- client.getUncached[ApiPlayerClubs](ApiPlayerClubs.getUrl(username))
      candidates = apiClubs.clubs.map(_.clubName).distinct.filter(_ != staleSlug)
      knownSlugs <- ClubName.selectSlugsHeldByOthers(candidates.toSet, hint)
      unknown = candidates.filterNot(knownSlugs.contains).toList
      result <- ZIO.collectFirst(unknown)(verifyClubIdMatch(client, _, hint))
    } yield result
    effect.swallowRecoveryErrors(s"Tier C admin lookup for $username")
  }

  /** Fetches `ApiClub` for `slug` and returns `Some(slug)` only if its `clubId` matches `hint`. 404s become `None`
    * so the iterator moves on instead of failing.
    */
  private def verifyClubIdMatch(
    client: ChessComClient,
    slug: ClubSlug,
    hint: ClubId
  ): RIO[Any, Option[ClubSlug]] =
    ApiClub.getOptional(client, slug)
      .map(_.flatMap(c => Option.when(c.clubId == hint)(slug)))
      // A candidate whose club endpoint is broken (a 404 with an internal-error body) is skipped like a wrong one:
      // one such club must not end the scan, and `collectFirst` reads a failure as the end.
      .onNotFound(_ => ZIO.none)

  /** Derives a `clubIdHint` from the stale slug when the caller didn't supply one, by resolving it locally: if the
    * slug names one club, current or former, we know which club_id this rename is about — a club holding no name
    * included, which only Tiers B and C can find a name for. Eliminates per-callsite boilerplate (callers can pass
    * `None` and let the resolver discover the hint).
    */
  private def deriveHint(
    staleSlug: ClubSlug,
    clubIdHint: Option[ClubId]
  ): RIO[PostgresClient, Option[ClubId]] =
    clubIdHint match {
      case some @ Some(_) => ZIO.succeed(some)
      case None =>
        ClubResolution.resolve(ClubQuery.BySlug(staleSlug)).map {
          case ClubResolution.RenamedNameless(clubId, _) => Some(clubId)
          case resolution                                => resolution.runnable.toOption.map(_.clubId)
        }
    }

  private def verify(
    client: ChessComClient,
    candidate: ClubSlug,
    clubIdHint: Option[ClubId]
  ): RIO[Any, Option[ResolvedClub]] =
    ApiClub.getOptional(client, candidate).map(_.flatMap { apiClub =>
      val matches = clubIdHint.forall(_ == apiClub.clubId)
      // Read the slug from `@id`'s last path segment so we get whatever Chess.com normalised to (the candidate slug
      // might differ from the canonical one returned in the response).
      Option.when(matches)(ResolvedClub.fromApi(apiClub))
    }).onNotFound(_ => ZIO.none)

  /** Resolves a club slug to its ID: `Some(clubId)` if known locally, else fetch from Chess.com and persist.
    *
    * Expected errors (404, decode, SQL) swallow to `None`, matching the `Club.resolveOrFetch` semantics this
    * supersedes; an outage stops the run, as everywhere (ADR 0034). Lives in apps/ rather than tables/ to avoid a cycle
    * with `tables.Club`.
    *
    * Slug-rename recovery is deliberately not wired here — a separate decision since #254 made it reachable. See
    * `docs/adr/0010-rename-recovery-for-usernames-and-club-slugs.md` (tombstones superseded).
    */
  def resolveOrFetch(
    client: ChessComClient,
    slug: ClubSlug
  ): RIO[PostgresClient, Option[ClubId]] =
    ClubName.selectCurrentHolder(slug).flatMap {
      case Some(holder) => ZIO.some(holder.clubId)
      case None =>
        (for {
          apiClub <- ApiClub.get(client, slug)
          _       <- Club.upsert(Club.fromApi(apiClub))
        } yield Option(apiClub.clubId))
          .catchAll { e =>
            ZIO.logDebug(s"  ClubSlugRenameResolver.resolveOrFetch $slug failed: ${e.safeMessage}").as(None)
          }
    }
}

/** Combinator: wrap any 404-prone effect targeting `/pub/club/{slug}/...` with rename recovery. On 404, the resolver
  * is invoked; on success the caller's `retryWith(freshSlug)` runs. Other errors propagate.
  */
extension [R, A](self: ZIO[R, Throwable, A])
  def withClubSlugRenameRecovery(
    client: ChessComClient,
    stale: ClubSlug,
    clubIdHint: Option[ClubId]
  )(retryWith: ClubSlug => ZIO[R, Throwable, A]): ZIO[R & PostgresClient, Throwable, A] =
    self.catchSome { case e: ReportedNotFound =>
      ClubSlugRenameResolver.resolveAndPersist(client, stale, clubIdHint).flatMap {
        case Some(resolved) =>
          ZIO.logInfo(s"  Slug rename recovered: $stale → ${resolved.slug}; retrying") *> retryWith(resolved.slug)
        case None => ZIO.fail(e)
      }
    }
