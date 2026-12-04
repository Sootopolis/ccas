package ccas.analysis.apps.membership

import java.time.Instant

import zio.{Chunk, Clock, RIO, ZIO}

import ccas.analysis.apps.{withClubSlugRenameRecovery, ClubSlugRenameResolver, NamedClub}
import ccas.analysis.apps.membership.MembershipChange.*
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.{JobRunId, MembershipRunId}
import ccas.api.club.ApiClubMembers
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId}
import ccas.utils.ProgressDisplay
import ccas.utils.client.ChessComClient
import ccas.utils.errors.{safeMessage, NotFoundException}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object MembershipApp {

  /** Logs who joined, left or changed over `range`, reconciling first unless a completed reconcile, whichever job ran
    * it, already covers it. Without `trustUsernames` it always reconciles, which is what checks the names. This report
    * can leave out what that reconcile found, so Membership's next plain one still names whatever of it moved the
    * roster (ADR 0021).
    */
  def reportRange(
    club: NamedClub,
    range: ReportRange,
    trustUsernames: Boolean,
    jobRunIdOption: Option[JobRunId]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    for {
      latestOption <- MembershipRun.selectLatestCompleted(club.clubId)
      covered = trustUsernames && range.until.exists(until => latestOption.exists(run => !until.isAfter(run.startedAt)))
      reported <-
        if (covered) { ZIO.succeed(club) }
        else {
          reconcile(
            clubSlug = club.slug,
            expectedClubIdOption = Some(club.clubId),
            trustUsernames = trustUsernames,
            jobRunIdOption = jobRunIdOption
          ).flatMap(reconciledClub)
        }
      _ <- MembershipReport.report(reported, range)
    } yield ()

  // Reconciling persists the club under the name Chess.com answered with, which is the one to report under.
  private def reconciledClub(result: ReconciliationResult): RIO[PostgresClient, NamedClub] =
    ClubName
      .selectCurrentName(result.clubId)
      .someOrFail(NotFoundException(s"Club holds no name: #${ClubId.unwrap(result.clubId)}"))
      .map(NamedClub(result.clubId, _))

  // --- Phase A: Gather data ---

  /** Reconciles the club as a step of another job or report. It is recorded as a [[RunTrigger.Dependency]], so
    * Membership's next report still names whatever of it moved the roster (ADR 0021), and it prints no report, so it
    * warns of what it could not record (ADRs 0026, 0027).
    */
  def reconcile(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    trustUsernames: Boolean = true,
    jobRunIdOption: Option[JobRunId] = None
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, ReconciliationResult] =
    reconcileUnreported(
      clubSlug = clubSlug,
      expectedClubIdOption = expectedClubIdOption,
      trustUsernames = trustUsernames,
      trigger = RunTrigger.Dependency,
      jobRunIdOption = jobRunIdOption
    ).tap(MembershipReport.warnOfWhatWasNotRecorded)

  /** `expectedClubIdOption` guards against `clubSlug` now answering as another club: see
    * [[ClubSlugRenameResolver.fetchExpecting]]. Every reconcile is recorded as a run.
    */
  private[membership] def reconcileUnreported(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    trustUsernames: Boolean,
    trigger: RunTrigger,
    jobRunIdOption: Option[JobRunId]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, ReconciliationResult] =
    for {
      startedAt <- Clock.instant
      client    <- ZIO.service[ChessComClient]
      resolved  <- ClubSlugRenameResolver.fetchExpecting(client, clubSlug, expectedClubIdOption)
      apiClub = resolved.api
      clubId  = apiClub.clubId
      club    = Club.fromApi(apiClub)
      _     <- Club.upsert(club)
      runId <- MembershipRun.insert(clubId, trigger, startedAt, jobRunIdOption)
      saved <- saveRoster(
        client,
        slug = resolved.slug,
        clubId = clubId,
        runId = runId,
        trustUsernames = trustUsernames,
        attempt = 1
      )
    } yield mergeResults(
      clubId = clubId,
      b = saved.phaseB,
      c = saved.phaseC,
      settlement = saved.settlement,
      refused = saved.refused,
      rosterMovement = saved.moves.rosterMovement,
      startedAt = startedAt,
      completedAt = saved.completedAt,
      externalChanges = saved.moves.externalChanges
    )

  // When the previous reported run ended, and which of the club's members had active accounts then.
  private final case class PreviousReport(completedAt: Instant, activeIds: Set[PlayerId])

  // How a save left the roster since the previous report, and what other jobs' reconciles recorded of that movement.
  private final case class RosterMoves(rosterMovement: RosterMovement, externalChanges: Chunk[MemberChangeSummary])

  // What a saved roster implied.
  private final case class SavedRoster(
    moves: RosterMoves,
    phaseB: MembershipClassify.PhaseBResult,
    phaseC: MembershipClassify.PhaseCResult,
    settlement: ClosedAccountClubs.Settlement,
    refused: Chunk[RefusedMembershipVerdict],
    completedAt: Instant
  )

  // Each retry follows a save by another reconcile of the club, so running out means they start faster than one ends.
  private val MaxSaveAttempts = 5

  /** Fetches `clubId`'s roster, classifies it and saves what it implied, starting again from the fetch whenever another
    * reconcile of the club saved after the attempt began. Classified against the rows that save replaced, the roster
    * would repeat that save's changes, and a roster fetched before that save's would undo them (#312).
    */
  private def saveRoster(
    client: ChessComClient,
    slug: ClubSlug,
    clubId: ClubId,
    runId: MembershipRunId,
    trustUsernames: Boolean,
    attempt: Int
  ): RIO[ProgressDisplay & PostgresClient, SavedRoster] =
    attemptSave(client, slug, clubId, runId, trustUsernames).flatMap {
      case Some(saved) => ZIO.succeed(saved)
      case None if attempt < MaxSaveAttempts =>
        ZIO.logInfo("Another reconcile saved this club's roster while this one ran; fetching the roster again") *>
          saveRoster(
            client,
            slug = slug,
            clubId = clubId,
            runId = runId,
            trustUsernames = trustUsernames,
            attempt = attempt + 1
          )
      case None =>
        ZIO.fail(
          IllegalStateException(
            s"Another reconcile of club #${ClubId.unwrap(clubId)} saved during each of $MaxSaveAttempts attempts"
          )
        )
    }

  private def attemptSave(
    client: ChessComClient,
    slug: ClubSlug,
    clubId: ClubId,
    runId: MembershipRunId,
    trustUsernames: Boolean
  ): RIO[ProgressDisplay & PostgresClient, Option[SavedRoster]] =
    for {
      // Read before the fetch and the load: a save before this read is in the rows loaded and came from an older
      // roster, and a save after it stops this attempt saving.
      version <- ClubRosterCoverage.selectVersion(clubId)
      (apiMembers, observedAt, storedRoster) <-
        fetchRoster(client, slug, clubId).zipPar(loadStoredRoster(clubId))
      // Read before this run completes, or it would be its own baseline.
      previousOption <- loadPreviousReport(clubId)
      apiMap = apiMembers.toMap
      phaseB <- MembershipClassify.classifyApiMembers(client, clubId, apiMap, storedRoster, observedAt, trustUsernames)
      phaseC <- MembershipClassify.classifyDisappeared(client, storedRoster, phaseB.resolvedIds, apiMap, observedAt)
      // Closed accounts neither roster lists: their club lists settle their rows (ADR 0022).
      rostered = storedRoster.membersByPlayerId.keySet ++ phaseB.resolvedIds
      settlement <- ClosedAccountClubs.settle(
        client,
        clubId,
        storedRoster,
        exclude = rostered
      )
      checked = MembershipVerdictCheck(storedRoster, phaseB, phaseC, settlement)
      completedAt <- Clock.instant
      movesOption <- saveUnlessSuperseded(
        clubId = clubId,
        version = version,
        runId = runId,
        observedAt = observedAt,
        completedAt = completedAt,
        previousOption = previousOption,
        storedRoster = storedRoster,
        b = checked.b,
        c = checked.c,
        settlement = checked.settlement
      )
    } yield movesOption.map { moves =>
      SavedRoster(
        moves = moves,
        phaseB = checked.b,
        phaseC = checked.c,
        settlement = checked.settlement,
        refused = checked.refused,
        completedAt = completedAt
      )
    }

  // A run is complete exactly when what its roster implied is saved, less any verdict refused (ADR 0027), so the stale
  // check and the report's baseline agree with the rows and `club_roster_coverage`. Answers how the save moved the
  // roster, or nothing if another save came after `version`.
  private def saveUnlessSuperseded(
    clubId: ClubId,
    version: Option[Long],
    runId: MembershipRunId,
    observedAt: Instant,
    completedAt: Instant,
    previousOption: Option[PreviousReport],
    storedRoster: StoredRoster,
    b: MembershipClassify.PhaseBResult,
    c: MembershipClassify.PhaseCResult,
    settlement: ClosedAccountClubs.Settlement
  ): RIO[PostgresClient, Option[RosterMoves]] =
    withTransaction {
      for {
        current <- ClubRosterCoverage.lockVersion(clubId)
        movesOption <- ZIO.when(current == version) {
          for {
            _     <- persist(clubId, observedAt, b, c, settlement)
            _     <- MembershipRun.complete(runId, completedAt)
            moves <- rosterMoves(clubId, completedAt, previousOption, storedRoster, b.changes ++ c.changes, settlement)
          } yield moves
        }
      } yield movesOption
    }

  // Read before the save commits: this run becomes the next one's baseline, so failing after it would lose this report
  // for good. A move `thisRun` doesn't name was recorded elsewhere: by a reconcile another job ran, or a status refresh.
  private def rosterMoves(
    clubId: ClubId,
    at: Instant,
    previousOption: Option[PreviousReport],
    storedRoster: StoredRoster,
    thisRun: Chunk[MemberChangeSummary],
    settlement: ClosedAccountClubs.Settlement
  ): RIO[PostgresClient, RosterMoves] =
    for {
      activeAfter <- activeRosterAt(clubId, at)
      movement = RosterMovement(before = previousOption.fold(Set.empty[PlayerId])(_.activeIds), after = activeAfter)
      unnamed  = MembershipClassify.unnamedMoves(movement, thisRun, settlement)
      states <- PlayerSnapshot.selectHistory(unnamed.playerIds)
      names  <- PlayerName.selectPlayers(unnamed.playerIds)
      reportAtOption = previousOption.map(_.completedAt)
    } yield RosterMoves(movement, MembershipClassify.nameMoves(unnamed, storedRoster, states, names, reportAtOption))

  /** Reconciles the club and logs what changed since Membership's last report. The invitation lookup is best-effort: the
    * reconcile has committed by then, so a failed lookup costs the report its invite dates rather than failing the job.
    */
  def reconcileAndReport(
    club: NamedClub,
    trustUsernames: Boolean,
    trigger: RunTrigger,
    jobRunIdOption: Option[JobRunId]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    for {
      result <- reconcileUnreported(
        clubSlug = club.slug,
        expectedClubIdOption = Some(club.clubId),
        trustUsernames = trustUsernames,
        trigger = trigger,
        jobRunIdOption = jobRunIdOption
      )
      invitations <- MembershipReport.lookupJoinInvitations(result.clubId, result.changes.toList)
        .catchAll { e =>
          ZIO
            .logWarning(s"Join-invitation lookup failed for club ${result.clubId}: ${e.safeMessage}")
            .as(Map.empty[PlayerId, List[Instant]])
        }
      _ <- MembershipReport.logReconciliation(result, invitations)
    } yield ()

  // Belt-and-suspenders against a second rename since `fetchExpecting` resolved `slug`. A roster is built for each
  // request, so it describes the moment it arrived (docs/chess-com-api.md, "A member list is built for each request").
  private def fetchRoster(
    client: ChessComClient,
    slug: ClubSlug,
    clubId: ClubId
  ): RIO[PostgresClient, (ApiClubMembers, Instant)] =
    for {
      members <- ApiClubMembers.get(client, slug)
        .withClubSlugRenameRecovery(client, slug, Some(clubId))(fresh => ApiClubMembers.get(client, fresh))
      observedAt <- Clock.instant
    } yield (members, observedAt)

  // The roster names players by what they hold now, so it is matched against `player_name`: a player holding none is
  // reachable only by id, and the display cache could name whoever took its name.
  private[membership] def loadStoredRoster(clubId: ClubId): RIO[PostgresClient, StoredRoster] =
    for {
      listedMembers  <- ClubMember.selectClubListed(clubId)
      allClubMembers <- ClubMember.selectClub(clubId)
      playerIds = allClubMembers.map(_.playerId).distinct
      players      <- Player.selectByIds(playerIds)
      currentNames <- PlayerName.selectCurrentNames(playerIds)
      coverage     <- ClubRosterCoverage.select(clubId)
      clubNames    <- ClubName.selectClub(clubId)
    } yield {
      val playerMap = players.map(p => p.playerId -> p).toMap
      val listed    = listedMembers.toSet
      val states    = listedMembers.flatMap(m => playerMap.get(m.playerId).map(p => MemberState(p, m)))
      StoredRoster(
        membersByPlayerId = states.map(s => s.player.playerId -> s).toMap,
        membersByUsername = states.flatMap(s => currentNames.get(s.player.playerId).map(_ -> s)).toMap,
        unlistedByPlayerId = allClubMembers.filterNot(listed.contains).groupBy(_.playerId),
        lastObservedAt = coverage.map(_.lastObservedAt),
        slugs = clubNames.map(_.slug).toSet,
        knownPlayersByUsername = players.flatMap(p => currentNames.get(p.playerId).map(_ -> p)).toMap
      )
    }

  private def loadPreviousReport(clubId: ClubId): RIO[PostgresClient, Option[PreviousReport]] =
    MembershipRun.selectLatestReported(clubId).map(_.flatMap(_.completedAt)).flatMap { completedAtOption =>
      ZIO.foreach(completedAtOption)(at => activeRosterAt(clubId, at).map(PreviousReport(at, _)))
    }

  // Who was in `clubId` at `at` by the rows, with an active account then.
  private def activeRosterAt(clubId: ClubId, at: Instant): RIO[PostgresClient, Set[PlayerId]] =
    for {
      memberIds <- ClubMember.selectPlayerIdsCurrentAt(clubId, at)
      states    <- PlayerSnapshot.selectHistory(memberIds)
    } yield RosterMovement.activeAt(memberIds, states, at)

  // --- Merge & Persist ---

  private[membership] def mergeResults(
    clubId: ClubId,
    b: MembershipClassify.PhaseBResult,
    c: MembershipClassify.PhaseCResult,
    settlement: ClosedAccountClubs.Settlement,
    refused: Chunk[RefusedMembershipVerdict],
    rosterMovement: RosterMovement,
    startedAt: Instant,
    completedAt: Instant,
    externalChanges: Chunk[MemberChangeSummary]
  ): ReconciliationResult =
    ReconciliationResult(
      clubId = clubId,
      changes = b.changes ++ c.changes ++ externalChanges,
      newPlayers = b.newPlayers,
      updatedPlayers = b.updatedPlayers ++ c.updatedPlayers,
      unsettledJoins = b.unsettledJoins,
      refused = refused,
      settlement = settlement,
      rosterMovement = rosterMovement,
      startedAt = startedAt,
      completedAt = completedAt
    )

  /** What the roster and the club lists implied, `club_roster_coverage` included, for the caller to commit as one. */
  private def persist(
    clubId: ClubId,
    observedAt: Instant,
    b: MembershipClassify.PhaseBResult,
    c: MembershipClassify.PhaseCResult,
    settlement: ClosedAccountClubs.Settlement
  ): RIO[PostgresClient, Unit] = {
    val allUpdated  = b.updatedPlayers ++ c.updatedPlayers
    val allArchived = b.archivedSnapshots ++ c.archivedSnapshots
    val rows        = MemberRowChanges.of(b, c, settlement)
    for {
      _ <- Player.writeBatch(inserted = b.newPlayers, updated = allUpdated)
      _ <- ZIO.whenDiscard(allArchived.nonEmpty)(PlayerSnapshot.insertBatch(allArchived))
      _ <- ZIO.whenDiscard(rows.narrowed.nonEmpty)(ClubMember.updateBatch(rows.narrowed))
      _ <- ZIO.whenDiscard(rows.widened.nonEmpty)(ClubMember.updateBatch(rows.widened))
      _ <- ZIO.whenDiscard(rows.opened.nonEmpty)(ClubMember.insertBatch(rows.opened))
      _ <- ClubRosterCoverage.observe(clubId, observedAt)
    } yield ()
  }
}
