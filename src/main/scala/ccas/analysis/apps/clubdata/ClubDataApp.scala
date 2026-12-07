package ccas.analysis.apps.clubdata

import java.time.{Duration, Instant}

import zio.{Clock, NonEmptyChunk, Ref, RIO, Task, URIO, ZIO}

import ccas.analysis.apps.{withClubSlugRenameRecovery, ClubQuery, ClubResolution, ClubSlugRenameResolver}
import ccas.analysis.apps.ClubSlugRenameResolver.ResolvedClub
import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.{Club, ClubAdmin, ClubMatch, ClubMatchRef, ClubName, Player}
import ccas.api.club.{ApiClub, ApiClubMatches}
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId}
import ccas.utils.{ApiConcurrency, ProgressDisplay}
import ccas.utils.client.{ChessComClient, NetworkUnavailableException, ReportedNotFound}
import ccas.utils.errors.{safeMessage, NotFoundException}
import ccas.utils.sql.PostgresClient

object ClubDataApp {

  case class RefreshResult(
    clubsProcessed: Int,
    clubsFailed: Int,
    clubsNotFound: Int,
    clubsAdminChanged: Int,
    totalAdmins: Int
  ) {
    def clubsRefreshed: Int = clubsProcessed - clubsFailed - clubsNotFound
  }

  private case class ClubResult(adminCount: Int, failed: Boolean, notFound: Boolean, adminChanged: Boolean)
  private val ClubFailed   = ClubResult(adminCount = 0, failed = true, notFound = false, adminChanged = false)
  private val ClubNotFound = ClubResult(adminCount = 0, failed = false, notFound = true, adminChanged = false)

  /** Refreshes club profile data (admins, member count, slug, latest_match_at, fetched_at) for all known clubs. When
    * `minAgeHours` is set, clubs refreshed within the last N hours are skipped; clubs with a null `fetched_at` (never
    * refreshed by ClubDataApp) are always eligible. A network outage stops the run at once, rather than failing each
    * club in turn. Fails if it tried any club and refreshed none; a run that tried none, since `minAgeHours` left them
    * all out, did what was asked.
    */
  def refresh(minAgeHours: Option[Int]): RIO[ProgressDisplay & ChessComClient & PostgresClient, RefreshResult] =
    Club.selectAll.flatMap(refreshEligible(_, minAgeHours))

  /** [[refresh]] for the clubs `queries` names, once each however many of them reach the same one. A club that holds no
    * name can be refreshed by its id, which is how its new name is found. A query that reaches no club is warned about,
    * and the run fails if none reaches one, besides failing as [[refresh]] does.
    */
  def refreshNamed(
    queries: NonEmptyChunk[ClubQuery],
    minAgeHours: Option[Int]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, RefreshResult] =
    for {
      client      <- ZIO.service[ChessComClient]
      resolutions <- ZIO.foreach(queries.toList)(ClubResolution.resolveAndAdjudicate(client, _))
      (unreached, reached) = resolutions.partitionMap(_.reached)
      _      <- ZIO.whenDiscard(reached.isEmpty)(ZIO.fail(NotFoundException(unreached.mkString("; "))))
      _      <- ZIO.foreachDiscard(unreached)(reason => ZIO.logWarning(s"[ClubData] $reason"))
      _      <- ZIO.foreachDiscard(resolutions.flatMap(_.nameChange))(note => ZIO.logInfo(s"[ClubData] $note"))
      clubs  <- ZIO.foreach(reached.map(_.clubId).distinct)(Club.selectId).map(_.flatten)
      result <- refreshEligible(clubs, minAgeHours)
    } yield result

  private def refreshEligible(
    clubs: List[Club],
    minAgeHours: Option[Int]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, RefreshResult] =
    for {
      eligible <- minAgeHours match {
        case None => ZIO.succeed(clubs)
        case Some(hours) =>
          for {
            now <- Clock.instant
            cutoff   = now.minus(Duration.ofHours(hours.toLong))
            eligible = clubs.filter(_.fetchedAt.forall(_.isBefore(cutoff)))
            skipped  = clubs.size - eligible.size
            _ <- ZIO.whenDiscard(skipped > 0) {
              ZIO.logInfo(s"[ClubData] Skipping $skipped clubs refreshed in the last $hours hours")
            }
          } yield eligible
      }
      result <- refreshClubs(eligible)
      _ <- ZIO.whenDiscard(result.clubsProcessed > 0 && result.clubsRefreshed == 0) {
        ZIO.fail(
          IllegalStateException(
            s"No club was refreshed: ${result.clubsFailed} failed, ${result.clubsNotFound} not found"
          )
        )
      }
    } yield result

  private[clubdata] def refreshClubs(
    clubs: List[Club]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, RefreshResult] =
    ZIO.scoped {
      for {
        client <- ZIO.service[ChessComClient]
        total = clubs.size
        _         <- ZIO.logInfo(s"[ClubData] Refreshing $total clubs")
        bar       <- ProgressDisplay.progressBar
        resultRef <- Ref.make(RefreshResult(0, 0, 0, 0, 0))
        _ <- ZIO.foreachPar(clubs) { club =>
          for {
            r <- refreshClub(client, club).catchAll { error =>
              NetworkUnavailableException.recoverUnless(error) {
                ZIO.logInfo(s"[ClubData] Failed to refresh ${club.slug}: ${error.safeMessage}").as(ClubFailed)
              }
            }
            updated <- resultRef.updateAndGet { acc =>
              acc.copy(
                clubsProcessed = acc.clubsProcessed + 1,
                clubsFailed = acc.clubsFailed + (if (r.failed) 1 else 0),
                clubsNotFound = acc.clubsNotFound + (if (r.notFound) 1 else 0),
                clubsAdminChanged = acc.clubsAdminChanged + (if (r.adminChanged) 1 else 0),
                totalAdmins = acc.totalAdmins + r.adminCount
              )
            }
            _ <- bar.print(updated.clubsProcessed, total, s"Refreshing clubs: ${updated.clubsProcessed}/$total")
          } yield ()
        }.withParallelism(ApiConcurrency.fiberCap(client)).onError { cause =>
          (for {
            partial <- resultRef.get
            _       <- logSummary(if (cause.isInterruptedOnly) "Interrupted" else "Stopped", partial, total)
          } yield ()).orDie
        }
        result <- resultRef.get
        _      <- logSummary("Done", result, total)
      } yield result
    }

  private def logSummary(label: String, r: RefreshResult, total: Int): RIO[ProgressDisplay, Unit] =
    ZIO.logInfo(
      s"[ClubData] $label: ${r.clubsProcessed}/$total clubs, ${r.clubsFailed} failed, ${r.clubsNotFound} not found, " +
        s"${r.clubsAdminChanged} admin changes, ${r.totalAdmins} total admins"
    )

  private def refreshClub(client: ChessComClient, club: Club): RIO[ProgressDisplay & PostgresClient, ClubResult] =
    for {
      // `club.slug` is a display cache, so the name to fetch under comes from `club_name` (ADR 0016).
      currentNameOption <- ClubName.selectCurrentName(club.clubId)
      // Refresh the activity signal first: the matches endpoint often works when the profile endpoint doesn't, and a
      // profile failure must not cost us latest_match_at. Hoisting recovery above it would lose that isolation, so a
      // renamed club pays for both steps resolving the rename — bounded, since the second reads what the first wrote.
      _ <- refreshLatestMatchAt(client, club, currentNameOption)

      // Absence is an answer, not a failure (ADR 0019). Caught around this step alone: the next one fetches players,
      // whose 404 says nothing about the club.
      resolvedOption <- fetchProfile(client, club, currentNameOption).asSome.catchSome {
        case _: ReportedNotFound | _: NotFoundException => ZIO.none
      }
      result <- resolvedOption match {
        case Some(resolved) => storeProfile(client, club, resolved.api)
        case None =>
          ZIO.logInfo(s"[ClubData] Not found: ${club.slug} (club #${ClubId.unwrap(club.clubId)})").as(ClubNotFound)
      }
    } yield result

  private def storeProfile(client: ChessComClient, club: Club, apiClub: ApiClub): RIO[PostgresClient, ClubResult] =
    for {
      _ <- Club.upsert(Club.fromApi(apiClub))

      adminUsernames = apiClub.adminUsernames
      existingAdminIds <- ClubAdmin.selectPlayerIdsByClub(club.clubId)
      admins <- ClubAdminResolver.resolveAndPersistAdmins(client, club.clubId, adminUsernames, existingAdminIds)
      _      <- logAdminDiff(club, existingAdminIds, admins.onRecord)
      // Must remain the last step: `minAgeHours` relies on fetched_at being stamped only on full success.
      _ <-
        if (admins.complete) { Clock.instant.flatMap(Club.updateFetchedAt(club.clubId, _)) }
        else {
          val names = admins.unresolved.toList.map(_.value).sorted.mkString(", ")
          ZIO.logInfo(s"[ClubData] Failed to refresh ${club.slug}: could not resolve admins $names")
        }
    } yield ClubResult(
      adminCount = admins.onRecord.size,
      failed = !admins.complete,
      notFound = false,
      adminChanged = admins.onRecord != existingAdminIds
    )

  /** Fetches the club's profile under the name it holds now. Both ways of losing a name land on the rename tiers,
    * which verify their candidate against the id (ADR 0016): a name another club took here, so this club holds none
    * and the cached `club.slug` names the club that took it; and a name that answers as another club upstream, which
    * is recorded first — that closes this club's hold on it, and without the fallback the club would fail on every
    * sweep, since a name it still holds locally never 404s.
    */
  private def fetchProfile(
    client: ChessComClient,
    club: Club,
    currentNameOption: Option[ClubSlug]
  ): RIO[PostgresClient, ResolvedClub] =
    currentNameOption match {
      case None => recoverByTiers(client, club, club.slug)
      case Some(slug) =>
        ClubSlugRenameResolver.fetchOrRecover(client, slug, Some(club.clubId)).flatMap { resolved =>
          if (resolved.api.clubId == club.clubId) { ZIO.succeed(resolved) }
          else { Club.upsert(Club.fromApi(resolved.api)) *> recoverByTiers(client, club, slug) }
        }
    }

  private def recoverByTiers(
    client: ChessComClient,
    club: Club,
    staleSlug: ClubSlug
  ): RIO[PostgresClient, ResolvedClub] =
    ClubSlugRenameResolver
      .resolveAndPersist(client, staleSlug, Some(club.clubId))
      .someOrFail(NotFoundException(s"Club #${ClubId.unwrap(club.clubId)} holds no name we know of"))

  /** Per-club admin diff console output. Skips clubs with no prior `club_admin` rows so first-time fetches don't
    * masquerade as "changes". Emitted as a single multi-line `ZIO.logInfo` so parallel refresh in `refreshClubs`
    * can't interleave lines from different clubs. Failures (DB read or log emission) are swallowed with a warning
    * — admin replace has already committed by this point, so a logging hiccup must not mark the club as failed.
    */
  private def logAdminDiff(
    club: Club,
    existingAdminIds: Set[PlayerId],
    allAdminIds: Set[PlayerId]
  ): URIO[PostgresClient, Unit] = {
    val added   = allAdminIds -- existingAdminIds
    val removed = existingAdminIds -- allAdminIds
    ZIO.whenDiscard(existingAdminIds.nonEmpty && (added.nonEmpty || removed.nonEmpty)) {
      (for {
        displayNames <- Player.selectDisplayNames(added | removed)
        _            <- ZIO.logInfo(formatAdminDiff(club, added, removed, displayNames))
      } yield ()).catchAllCause(ZIO.logWarningCause(s"[ClubData] Admin diff log failed for ${club.slug}", _))
    }
  }

  private def formatAdminDiff(
    club: Club,
    added: Set[PlayerId],
    removed: Set[PlayerId],
    displayNames: Map[PlayerId, String]
  ): String = {
    val body = (adminDiffLines(added, "+", displayNames) ++ adminDiffLines(removed, "-", displayNames)).mkString("\n")
    s"[ClubData] Admin changes for ${club.slug} (${club.name}):\n$body"
  }

  private def adminDiffLines(ids: Set[PlayerId], prefix: String, displayNames: Map[PlayerId, String]): List[String] =
    ids.toList
      .map(id => displayNames.getOrElse(id, s"<unknown player #${PlayerId.unwrap(id)}>"))
      .sorted
      .map(name => s"  $prefix $name")

  /** Refreshes `club.latest_match_at` using a tiered strategy to minimise API calls:
    *   1. If the cached value on `club` is fresher than [[ClubAdmin.ApiSkipThreshold]], trust it and do nothing.
    *   2. Otherwise scan our `club_match` table — it's biased toward matches against our home clubs but cheap. If it
    *      shows a match within the skip threshold, store that and stop.
    *   3. Otherwise fall back to the Chess.com `ApiClubMatches` endpoint and store whichever value (cached / DB / API)
    *      is most recent. The API call is what catches active clubs that don't play our home clubs.
    *
    * On API failure short of an outage we keep whatever the cached/DB value was (possibly None) — the next refresh
    * will try again. An outage fails the club, and so the run.
    */
  private def refreshLatestMatchAt(
    client: ChessComClient,
    club: Club,
    currentNameOption: Option[ClubSlug]
  ): RIO[ProgressDisplay & PostgresClient, Unit] = Clock.instant.flatMap { now =>
    val skipCutoff        = now.minus(ClubAdmin.ApiSkipThreshold)
    val cachedFreshEnough = club.latestMatchAt.exists(_.isAfter(skipCutoff))
    ZIO.whenDiscard(!cachedFreshEnough) {
      ClubMatch.selectLatestActivityForClub(club.clubId, now).flatMap { dbLatest =>
        val dbFreshEnough = dbLatest.exists(_.isAfter(skipCutoff))
        if (dbFreshEnough) Club.updateLatestMatchAt(club.clubId, dbLatest).unit
        else {
          for {
            // A club that holds no name has nothing to fetch the listing under, so the API tier is skipped for it and
            // the profile fetch that follows is what looks for the name it answers to now.
            matchesOption <- ZIO.foreach(currentNameOption)(fetchMatches(client, club.clubId, _)).map(_.flatten)
            // `matchesOption` is None on an unchanged listing as well as on a failure short of an outage (see
            // `fetchClubMatches`): the DB-vs-cached reconciliation below still runs, but the API-derived timestamp
            // and the opportunistic ref population are skipped by design when nothing changed.
            apiLatest = matchesOption.flatMap(latestTimestamp(_, now))
            combined  = List(club.latestMatchAt, dbLatest, apiLatest).flatten.maxOption
            _ <- ZIO.whenDiscard(combined != club.latestMatchAt)(Club.updateLatestMatchAt(club.clubId, combined))
            _ <- ZIO.foreachDiscard(matchesOption.zip(currentNameOption)) { case (matches, slug) =>
              tryPopulateClubMatchRef(client, club.clubId, slug, matches)
            }
          } yield ()
        }
      }
    }
  }

  private def fetchMatches(
    client: ChessComClient,
    clubId: ClubId,
    slug: ClubSlug
  ): RIO[PostgresClient, Option[ApiClubMatches]] =
    fetchClubMatches(client, slug)
      .withClubSlugRenameRecovery(client, slug, Some(clubId))(fresh => fetchClubMatches(client, fresh))
      .catchAll {
        case e: NetworkUnavailableException => ZIO.fail(e)
        case _: ReportedNotFound            => ZIO.none // the profile step that follows reports a club that has gone
        case error => ZIO.logInfo(s"[ClubData] Match fetch failed for $slug: ${error.safeMessage}").as(None)
      }

  /** Fetches the club's `/matches` listing, folding an unchanged cache result (Fresh / 304-revalidated / byte-identical
    * 200) to `None` so the caller skips the `SELECT body` Neon read — the #190 egress cut. The row stays cached, so the
    * 304 still spares Chess.com's bandwidth; only our metered read is dropped.
    *
    * Deliberate consequence at the callsite: an unchanged listing yields no API-derived timestamp and no opportunistic
    * `ClubMatchRef` population. A club with registered / in-progress matches is therefore no longer re-stamped
    * `latestMatchAt = now`, so once its stamp ages past `ApiSkipThreshold` (180d) *and* the listing stays byte-stable,
    * it revalidates (a cheap 304, no egress) each sweep instead of being gate-skipped. That is the intended trade —
    * unmetered Chess.com revalidation over metered Neon egress, same as the rest of #190. Active clubs play matches
    * within 180d, hit the `Changed` branch, and re-stamp normally, so only stalled registered matches see the extra
    * 304s. `RefApp` stays the primary `ClubMatchRef` populator, so the skipped opportunistic write is backfilled there.
    */
  private def fetchClubMatches(client: ChessComClient, clubSlug: ClubSlug): Task[Option[ApiClubMatches]] =
    client
      .getResult[ApiClubMatches](ApiClubMatches.getUrl(clubSlug))
      .flatMap(_.foldPresentZIO(_ => ZIO.none, changed => ZIO.some(changed.value)))

  /** Returns the most recent activity timestamp: `now` if any registered match exists (signalling current activity),
    * otherwise the max `start_time` across in-progress and finished matches.
    */
  private def latestTimestamp(matches: ApiClubMatches, now: Instant): Option[Instant] =
    if (matches.registered.nonEmpty) Some(now)
    else
      (matches.inProgress.map(_.startTime) ++ matches.finished.map(_.startTime))
        .map(Instant.ofEpochSecond).maxOption

  /** Opportunistically populates a `ClubMatchRef` for a club that doesn't have one yet, using already-fetched
    * `ApiClubMatches` data. Failures short of an outage are silently caught — RefApp will pick up any missed clubs on
    * its next run.
    */
  private def tryPopulateClubMatchRef(
    client: ChessComClient,
    clubId: ClubId,
    slug: ClubSlug,
    matches: ApiClubMatches
  ): RIO[ProgressDisplay & PostgresClient, Unit] =
    ZIO.unlessDiscard(matches.finished.isEmpty) {
      ClubMatchRef.selectId(clubId).flatMap {
        case Some(_) => ZIO.unit
        case None =>
          val parsed = RefHelpers.parseMatchUrl(matches.finished.head.`@id`)
          RefHelpers.fetchTeamMatchTeamsOptional(client, parsed.matchId, parsed.isLive).flatMap { teamsOption =>
            ZIO.foreachDiscard(teamsOption.flatMap(_.findClubIsTeam1(slug))) { isTeam1 =>
              ClubMatchRef.upsert(ClubMatchRef(clubId, parsed.matchId, parsed.isLive, isTeam1)).unit
            }
          }
      }
    }.catchAll { error =>
      NetworkUnavailableException.recoverUnless(error) {
        ZIO.logDebug(s"[ClubData] Opportunistic ref failed for $slug: ${error.safeMessage}")
      }
    }

}
