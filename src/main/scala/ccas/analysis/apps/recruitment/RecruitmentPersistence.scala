package ccas.analysis.apps.recruitment

import java.time.Instant

import zio.{RIO, ZIO}

import ccas.analysis.apps.PlayerUpdater
import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.subtypes.{PlayerId, Username}
import ccas.api.player.{ApiPlayer, ApiPlayerMatches}
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

private[recruitment] object RecruitmentPersistence {

  /** Returns whether the candidate row was written. A player listed under two names is evaluated twice, and
    * whichever evaluation writes first keeps its result, unless it found no one by the name. A pass is written as
    * `Deferred` until the run confirms it.
    */
  def persistCandidateResults(
    runId: RecruitmentRunId,
    now: Instant,
    candidate: CandidateContext,
    rejectionOption: Option[Rejection]
  ): RIO[PostgresClient, Boolean] = {
    val outcome = rejectionOption.fold(CandidateOutcome.Deferred)(_.outcome)
    // One no longer found by name has no profile: the id they were listed with says whose row settles them (#719).
    val playerIdOption = candidate.apiPlayerOption.map(_.playerId).orElse(candidate.listedIdOption)
    persist(runId, now, candidate, playerIdOption, outcome, rejectionOption.map(_.reason), errorMessageOption = None)
  }

  /** As [[persistCandidateResults]], for an evaluation that failed. One that failed before it read a profile stores no
    * row, even with the player's id known: the run would then refuse a later evaluation of them that passed.
    */
  def persistCandidateError(
    runId: RecruitmentRunId,
    now: Instant,
    candidate: CandidateContext,
    errorMessage: String
  ): RIO[PostgresClient, Boolean] = {
    val playerIdOption = candidate.apiPlayerOption.map(_.playerId)
    persist(runId, now, candidate, playerIdOption, CandidateOutcome.Error, reasonOption = None, Some(errorMessage))
  }

  private def persist(
    runId: RecruitmentRunId,
    now: Instant,
    candidate: CandidateContext,
    playerIdOption: Option[PlayerId],
    outcome: CandidateOutcome,
    reasonOption: Option[RejectionReason],
    errorMessageOption: Option[String]
  ): RIO[PostgresClient, Boolean] =
    ZIO.foreach(playerIdOption) { playerId =>
      withTransaction {
        for {
          _ <- ZIO.foreachDiscard(candidate.apiPlayerOption)(storePlayer(candidate, _, outcome, now))
          _ <- ZIO.foreachDiscard(candidate.cacheOption)(PlayerRecruitmentCache.upsert)
          row = RecruitmentCandidate(
            runId = runId,
            playerId = playerId,
            evaluatedAt = now,
            outcome = outcome,
            rejectionReason = reasonOption,
            errorMessage = errorMessageOption,
            source = Some(candidate.source)
          )
          inserted <- RecruitmentCandidate.insertIfNew(row)
          // Another source may list by their new name someone this run could not find by their old one (#719).
          written <-
            if (inserted == 0) { RecruitmentCandidate.replaceNameNotFound(row) }
            else { ZIO.succeed(inserted) }
          _ <- ZIO.whenDiscard(written == 0) {
            ZIO.logInfo(s"${candidate.username} (player $playerId) already evaluated in this run")
          }
        } yield written == 1
      }
    }.map(_.contains(true))

  private def storePlayer(
    candidate: CandidateContext,
    ap: ApiPlayer,
    outcome: CandidateOutcome,
    now: Instant
  ): RIO[PostgresClient, Unit] =
    if (candidate.isNewPlayer) {
      // `insertIfNew`, not `insert`: a filter (e.g. CheckAdminOfDiscoveredClub via ClubAdminResolver) may have already
      // inserted this player into the table during evaluation, in which case the row is already current.
      Player.insertIfNew(
        Player(ap.playerId, ap.joinedAt, candidate.username, ap.status.category, ap.title, now)
      ).unit
    } else {
      // A failed evaluation leaves a stored player alone: its context is the one entering the failing filter, which may
      // predate a rename that filter recovered.
      ZIO.whenDiscard(outcome != CandidateOutcome.Error) {
        Player.selectIdForUpdate(ap.playerId).flatMap {
          ZIO.foreachDiscard(_) { existing =>
            PlayerUpdater.updateIfDrifted(
              existing = existing,
              newUsername = candidate.username,
              newStatus = ap.status.category,
              newTitle = ap.title,
              since = now
            )
          }
        }
      }
    }

  def writePlayerMatchRef(
    client: ChessComClient,
    candidate: CandidateContext
  ): RIO[PostgresClient, Unit] =
    ZIO.foreachDiscard(candidate.apiPlayerOption) { ap =>
      val playerId = ap.playerId
      ZIO.whenZIODiscard(PlayerMatchRef.findOrInfer(playerId).map(_.isEmpty)) {
        ZIO.foreachDiscard(candidate.playerMatchesOption) { playerMatches =>
          resolvePlayerRefViaApi(client, playerId, candidate.username, playerMatches)
        }
      }
    }

  private def resolvePlayerRefViaApi(
    client: ChessComClient,
    playerId: PlayerId,
    username: Username,
    playerMatches: ApiPlayerMatches
  ): RIO[PostgresClient, Unit] = {
    val candidates = playerMatches.finished.filter(_.board.isDefined)
    ZIO.foreachDiscard(candidates.headOption) { m =>
      val parsed   = RefHelpers.parseMatchUrl(m.`@id`)
      val boardIdx = m.board.get.path.segments.lastOption.flatMap(_.toIntOption).map(_.toShort)
      ZIO.foreachDiscard(boardIdx) { idx =>
        RefHelpers.fetchTeamMatchTeamsOptional(client, parsed.matchId, parsed.isLive).flatMap { teamsOption =>
          ZIO.foreachDiscard(teamsOption.flatMap(_.findPlayerIsTeam1(username))) { isTeam1 =>
            PlayerMatchRef.upsert(PlayerMatchRef(playerId, parsed.matchId, parsed.isLive, isTeam1, idx)).unit
          }
        }
      }
    }
  }
}
