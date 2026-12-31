package ccas.analysis.apps.clubdata

import java.time.Duration

import zio.{Clock, NonEmptyChunk, Ref, RIO, UIO, URIO, ZIO}

import ccas.analysis.apps.{ClubQuery, ClubResolution, ClubSlugRenameResolver}
import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.{Club, ClubAdmin, ClubMatch, ClubName, Player}
import ccas.api.club.{ApiClub, ApiClubMatches}
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId}
import ccas.utils.{ApiConcurrency, ProgressDisplay}
import ccas.utils.client.{onNotFound, ChessComClient}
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

  /** Refreshes all known clubs. When `minAgeHours` is set, clubs refreshed within the last N hours are skipped; clubs
    * with a null `fetched_at` (never refreshed by ClubDataApp) are always eligible. A network outage stops the run at
    * once, rather than failing each club in turn. Fails if it tried any club and refreshed none; a run that tried none,
    * since `minAgeHours` left them all out, did what was asked.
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
      _      <- ZIO.foreachDiscard(unreached)(ZIO.logWarning(_))
      _      <- ZIO.foreachDiscard(resolutions.flatMap(_.nameChange))(ZIO.logInfo(_))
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
              ZIO.logInfo(s"Skipping $skipped clubs refreshed in the last $hours hours")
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
        _         <- ZIO.logInfo(s"Refreshing $total clubs")
        bar       <- ProgressDisplay.progressBar
        resultRef <- Ref.make(RefreshResult(0, 0, 0, 0, 0))
        _ <- ZIO.foreachPar(clubs) { club =>
          for {
            r <- refreshClub(client, club).catchAll { error =>
              ZIO.logInfo(s"Failed to refresh ${club.slug}: ${error.safeMessage}").as(ClubFailed)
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
      s"$label: ${r.clubsProcessed}/$total clubs, ${r.clubsFailed} failed, ${r.clubsNotFound} not found, " +
        s"${r.clubsAdminChanged} admin changes, ${r.totalAdmins} total admins"
    )

  private def refreshClub(client: ChessComClient, club: Club): RIO[ProgressDisplay & PostgresClient, ClubResult] =
    for {
      // The date is refreshed before the admins, whose failure must not cost the club its date, and even when the profile
      // fails, since our stored matches can still date a club without one.
      apiClubOption <- fetchProfile(client, club).tapBoth(
        _ => refreshLatestMatchAt(client, club, None),
        refreshLatestMatchAt(client, club, _)
      )
      result <- apiClubOption match {
        case Some(apiClub) => storeProfile(client, club, apiClub)
        case None =>
          ZIO.logInfo(s"Not found: ${club.slug} (club #${ClubId.unwrap(club.clubId)})").as(ClubNotFound)
      }
    } yield result

  private def storeProfile(client: ChessComClient, club: Club, apiClub: ApiClub): RIO[PostgresClient, ClubResult] =
    for {
      _ <- Club.upsert(Club.fromApi(apiClub))

      adminUsernames = apiClub.adminUsernames
      existingAdminIds <- ClubAdmin.selectPlayerIdsByClub(club.clubId)
      admins <- ProgressDisplay.forClub(ClubSlug.unwrap(club.slug)) {
        ClubAdminResolver.resolveAndPersistAdmins(
          client,
          club.clubId,
          adminUsernames,
          existingAdminIds,
          profileOption = None
        )
      }
      _ <- logAdminDiff(club, existingAdminIds, admins.onRecord)
      // Must remain the last step: `minAgeHours` relies on fetched_at being stamped only on full success.
      _ <-
        if (admins.complete) { Clock.instant.flatMap(Club.updateFetchedAt(club.clubId, _)) }
        else {
          val names = admins.unresolved.toList.map(_.value).sorted.mkString(", ")
          ZIO.logInfo(s"Failed to refresh ${club.slug}: could not resolve admins $names")
        }
    } yield ClubResult(
      adminCount = admins.onRecord.size,
      failed = !admins.complete,
      notFound = false,
      adminChanged = admins.onRecord != existingAdminIds
    )

  /** The club's profile under the name it holds now, which `club_name` knows: `club.slug` is a display cache (ADR 0016).
    * A club holding none lost the cached name to another club here, so its new name is looked for first, and then whether
    * it has the cached one back, which the rename tiers never suggest.
    */
  private def fetchProfile(client: ChessComClient, club: Club): RIO[PostgresClient, Option[ApiClub]] =
    ClubName.selectCurrentName(club.clubId).flatMap {
      case Some(slug) => ClubSlugRenameResolver.followClub(client, club.clubId, slug).map(_.map(_.api))
      case None =>
        val newName = ClubSlugRenameResolver.resolveAndPersist(client, club.slug, Some(club.clubId)).map(_.map(_.api))
        // Any 404 is a "no" here, as for the tiers' own candidates (ADR 0010).
        val oldName = ApiClub.getOptional(client, club.slug).map(_.filter(_.clubId == club.clubId))
          .onNotFound(_ => ZIO.none)
        ZIO.collectFirst(List(newName, oldName))(identity)
    }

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
      // No fetch here, so no outage to let through; a defect is still only a log line lost.
      (for {
        displayNames <- Player.selectDisplayNames(added | removed)
        _            <- ZIO.logInfo(formatAdminDiff(club, added, removed, displayNames))
      } yield ()).catchAllCause( // scalafix:ok OutagePassesThrough
        ZIO.logWarningCause(s"Admin diff log failed for ${club.slug}", _)
      )
    }
  }

  private def formatAdminDiff(
    club: Club,
    added: Set[PlayerId],
    removed: Set[PlayerId],
    displayNames: Map[PlayerId, String]
  ): String = {
    val body = (adminDiffLines(added, "+", displayNames) ++ adminDiffLines(removed, "-", displayNames)).mkString("\n")
    s"Admin changes for ${club.slug} (${club.name}):\n$body"
  }

  private def adminDiffLines(ids: Set[PlayerId], prefix: String, displayNames: Map[PlayerId, String]): List[String] =
    ids.toList
      .map(id => displayNames.getOrElse(id, s"<unknown player #${PlayerId.unwrap(id)}>"))
      .sorted
      .map(name => s"  $prefix $name")

  /** Refreshes `club.latest_match_at`, when its latest match started, at the least cost in requests:
    *   1. A cached value fresher than [[ClubAdmin.ApiSkipThreshold]] is trusted.
    *   2. A match that fresh in `club_match`, which is biased towards our home clubs' opponents, is stored.
    *   3. Otherwise the latest of the cached value, `club_match` and the club's match list is stored. The list is read
    *      only under the name in the club's own profile, `apiClubOption`: under any other it could be another club's,
    *      whose date would outlast every later sweep (ADR 0010).
    *
    * Reading the list is recorded too, so that a club with no date is known never to have started a match. If the list
    * can't be read, short of an outage, the next refresh tries again.
    */
  private def refreshLatestMatchAt(
    client: ChessComClient,
    club: Club,
    apiClubOption: Option[ApiClub]
  ): RIO[PostgresClient, Unit] = Clock.instant.flatMap { now =>
    val skipCutoff        = now.minus(ClubAdmin.ApiSkipThreshold)
    val cachedFreshEnough = club.latestMatchAt.exists(_.isAfter(skipCutoff))
    ZIO.whenDiscard(!cachedFreshEnough) {
      ClubMatch.selectLatestStartForClub(club.clubId).flatMap { dbLatest =>
        val dbFreshEnough = dbLatest.exists(_.isAfter(skipCutoff))
        if (dbFreshEnough) Club.updateLatestMatchAt(club.clubId, dbLatest).unit
        else {
          for {
            matchesOption <- ZIO.foreach(apiClubOption)(apiClub => fetchMatches(client, apiClub.canonicalSlug))
              .map(_.flatten)
            combined = List(club.latestMatchAt, dbLatest, matchesOption.flatMap(_.latestStart)).flatten.maxOption
            _ <- ZIO.whenDiscard(combined != club.latestMatchAt)(Club.updateLatestMatchAt(club.clubId, combined))
            // After the date: a club stamped without the date just read would pass for one that never played.
            _ <- ZIO.whenDiscard(matchesOption.isDefined)(Club.updateMatchesReadAt(club.clubId, now))
            _ <- ZIO.foreachDiscard(apiClubOption.zip(matchesOption)) { case (apiClub, matches) =>
              RefHelpers.storeClubRefIfMissing(client, apiClub, matches)
            }
          } yield ()
        }
      }
    }
  }

  // No rename recovery: the profile has just answered under this name.
  private def fetchMatches(client: ChessComClient, slug: ClubSlug): UIO[Option[ApiClubMatches]] =
    client.getOptional[ApiClubMatches](ApiClubMatches.getUrl(slug)).catchAll { error =>
      ZIO.logInfo(s"Match fetch failed for $slug: ${error.safeMessage}").as(None)
    }

}
