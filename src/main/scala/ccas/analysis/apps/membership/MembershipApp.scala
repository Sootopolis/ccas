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
    * can leave out what that reconcile found, so Membership's next plain one still names its roster moves and renames
    * (ADR 0021).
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
    * Membership's next report still names its roster moves and renames (ADR 0021), and it prints no report, so it warns
    * of what it could not record or check (ADRs 0026, 0027, 0036).
    */
  def reconcile(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    trustUsernames: Boolean,
    jobRunIdOption: Option[JobRunId]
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
      rosterMovement = saved.sinceLast.rosterMovement,
      startedAt = startedAt,
      completedAt = saved.completedAt,
      externalChanges = saved.sinceLast.externalChanges
    )

  // When the previous reported run ended and when it read names, if it recorded that, and which of the club's members
  // had active accounts when it ended.
  private final case class PreviousReport(
    completedAt: Instant,
    namesReadAtOption: Option[Instant],
    activeIds: Set[PlayerId]
  )

  // How the roster has moved since the previous report, and the moves and renames other jobs recorded since it.
  private final case class SinceLastReport(rosterMovement: RosterMovement, externalChanges: Chunk[MemberChangeSummary])

  // What a saved roster implied.
  private final case class SavedRoster(
    sinceLast: SinceLastReport,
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
      classified <- MembershipClassify.classifyApiMembers(
        client,
        clubId,
        apiMap,
        storedRoster,
        observedAt,
        trustUsernames
      )
      phaseC <- MembershipClassify.classifyDisappeared(
        client,
        storedRoster,
        classified.resolvedIds,
        classified.held,
        rosterRead = classified.unread.isEmpty,
        apiMap,
        observedAt
      )
      phaseB = classified.withListed(phaseC.listed)
      // Closed accounts neither roster lists: their club lists settle their rows (ADR 0022). One listed under a name we
      // hold for them, though this run could not read it, is listed all the same (ADR 0036).
      rostered = storedRoster.membersByPlayerId.keySet ++ phaseB.resolvedIds ++ phaseB.unread.flatMap(_.heldByOption)
      settlement <- ClosedAccountClubs.settle(
        client,
        clubId,
        storedRoster,
        exclude = rostered
      )
      checked = MembershipVerdictCheck(storedRoster, phaseB, phaseC, settlement)
      completedAt <- Clock.instant
      sinceLastOption <- saveUnlessSuperseded(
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
    } yield sinceLastOption.map { sinceLast =>
      SavedRoster(
        sinceLast = sinceLast,
        phaseB = checked.b,
        phaseC = checked.c,
        settlement = checked.settlement,
        refused = checked.refused,
        completedAt = completedAt
      )
    }

  // A run is complete exactly when what its roster implied is saved, less any verdict refused (ADR 0027), so the stale
  // check and the report's baseline agree with the rows and `club_roster_coverage`. Answers what changed since the
  // previous report, or nothing if another save came after `version`.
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
  ): RIO[PostgresClient, Option[SinceLastReport]] =
    withTransaction {
      for {
        current <- ClubRosterCoverage.lockVersion(clubId)
        sinceLastOption <- ZIO.when(current == version) {
          for {
            _ <- persist(clubId, observedAt, b, c, settlement)
            // After the save, whose renames the mark has to cover, and before the names are read.
            namesReadAt <- MembershipRun.complete(runId, completedAt)
            sinceLast <- sinceLastReport(
              clubId = clubId,
              at = completedAt,
              namesReadAt = namesReadAt,
              previousOption = previousOption,
              storedRoster = storedRoster,
              thisRun = b.changes ++ c.changes,
              settlement = settlement
            )
          } yield sinceLast
        }
      } yield sinceLastOption
    }

  // Read before the save commits: this run becomes the next one's baseline, so failing after it would lose this report
  // for good. What `thisRun` doesn't name was recorded elsewhere: by a reconcile another job ran, or a player refresh.
  private def sinceLastReport(
    clubId: ClubId,
    at: Instant,
    namesReadAt: Instant,
    previousOption: Option[PreviousReport],
    storedRoster: StoredRoster,
    thisRun: Chunk[MemberChangeSummary],
    settlement: ClosedAccountClubs.Settlement
  ): RIO[PostgresClient, SinceLastReport] =
    for {
      activeAfter <- activeRosterAt(clubId, at)
      movement = RosterMovement(before = previousOption.fold(Set.empty[PlayerId])(_.activeIds), after = activeAfter)
      unnamed  = MembershipClassify.unnamedMoves(movement, thisRun, settlement)
      states <- PlayerSnapshot.selectHistory(unnamed.playerIds)
      names  <- PlayerName.selectPlayers(movement.before ++ movement.after)
      reportAtOption = previousOption.map(_.completedAt)
      moves          = MembershipClassify.nameMoves(unnamed, storedRoster, states, names, reportAtOption)
      renames = previousOption.flatMap(_.namesReadAtOption).fold(Chunk.empty[MemberChangeSummary]) { since =>
        MembershipClassify.unnamedRenames(names, since = since, until = namesReadAt, thisRun = thisRun)
      }
    } yield SinceLastReport(movement, moves ++ renames)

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
    MembershipRun.selectLatestReported(clubId).flatMap { runOption =>
      ZIO.foreach(runOption.flatMap(run => run.completedAt.map(_ -> run.namesReadAt))) { (at, namesReadAtOption) =>
        activeRosterAt(clubId, at).map(PreviousReport(at, namesReadAtOption, _))
      }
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
      unread = b.unread,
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
      // Whatever their rows otherwise do, the roster lists these players, so none holds a date for one that did not.
      _ <- ClubMember.clearLastListed(clubId, b.resolvedIds)
      _ <- ZIO.whenDiscard(allArchived.nonEmpty)(PlayerSnapshot.insertBatch(allArchived))
      _ <- ZIO.whenDiscard(rows.narrowed.nonEmpty)(ClubMember.updateBatch(rows.narrowed))
      _ <- ZIO.whenDiscard(rows.widened.nonEmpty)(ClubMember.updateBatch(rows.widened))
      _ <- ZIO.whenDiscard(rows.opened.nonEmpty)(ClubMember.insertBatch(rows.opened))
      _ <- ClubRosterCoverage.observe(clubId, observedAt)
    } yield ()
  }
}
