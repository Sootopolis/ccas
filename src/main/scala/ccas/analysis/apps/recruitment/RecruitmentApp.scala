package ccas.analysis.apps.recruitment

import java.sql.SQLException
import java.time.{Duration as JDuration, Instant}

import zio.{durationLong, Clock, Ref, RIO, UIO, ZEnvironment, ZIO}

import ccas.analysis.apps.{withClubSlugRenameRecovery, ClubSlugRenameResolver, NamedClub}
import ccas.analysis.apps.membership.MembershipApp
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.FetchedAdminClubs
import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.club.{ApiClubMatches, ApiClubMembers}
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.utils.{display, ProgressDisplay}
import ccas.utils.client.ChessComClient
import ccas.utils.errors.ConflictException
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object RecruitmentApp {

  private val DefaultTarget             = 30
  private val DefaultExploreConcurrency = 1
  private val DefaultEvalChunkSize      = 32 // candidates per checkpoint (source-switch interval)

  // --- Phase 1: Initialize ---

  /** `expectedClubIdOption` guards against `clubSlug` now answering as another club: see
    * [[ClubSlugRenameResolver.fetchExpecting]].
    */
  def recruit(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    alias: String,
    target: Option[Int],
    cumulative: Boolean,
    sourceClubs: List[ClubSlug],
    timeLimitMinutes: Option[Int],
    explore: Boolean,
    trigger: RunTrigger,
    // When false (interactive `ccas recruit` on a TTY), the scout leaves found candidates Deferred instead of marking
    // them Invited — the CLI confirms them afterwards via the confirm endpoint.
    autoConfirm: Boolean,
    jobRunIdOption: Option[JobRunId],
    // The criteria the operator read and confirmed at the terminal, which the alias must still point at.
    confirmedCriteriaIdOption: Option[Long]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, RecruitmentRun] = ZIO.scoped {
    for {
      _ <- MembershipApp.reconcile(
        clubSlug = clubSlug,
        expectedClubIdOption = expectedClubIdOption,
        trustUsernames = true,
        jobRunIdOption = jobRunIdOption
      )
      client <- ZIO.service[ChessComClient]
      // Without an expected id, the resolver derives the hint from the `club` table (deriveHint) — matching how
      // MembershipApp's earlier reconcile resolves the slug.
      apiClub <- ClubSlugRenameResolver.fetchExpecting(client, clubSlug, expectedClubIdOption).map(_.api)
      clubId        = apiClub.clubId
      effectiveSlug = apiClub.canonicalSlug
      club          = Club.fromApi(apiClub)
      // On the recovery path the resolver already upserted under the canonical slug, so this is an idempotent
      // reaffirmation; on the happy path it is the source-of-truth write.
      _        <- Club.upsert(club)
      criteria <- RecruitmentCriteriaApp.show(NamedClub(clubId, effectiveSlug), alias)
      // A run under criteria the operator did not confirm would reject players by settings they never saw (#485).
      _ <- ZIO.whenDiscard(confirmedCriteriaIdOption.exists(_ != criteria.criteriaId)) {
        ZIO.fail(
          ConflictException(
            s"$effectiveSlug's criteria \"$alias\" changed after you confirmed them; run again to see them"
          )
        )
      }
      resolvedTarget = target.getOrElse(DefaultTarget)
      now <- Clock.instant
      alreadyFound <-
        if (cumulative) RecruitmentRun.sumCandidatesFoundToday(clubId, alias, now)
        else ZIO.succeed(0)
      effectiveTarget = (resolvedTarget - alreadyFound) max 0
      runId <- RecruitmentRun.insert(clubId, criteria.criteriaId, trigger, now, Some(effectiveTarget), jobRunIdOption)
      // Just read and confirmed at the terminal, the recap is named in one line rather than shown again.
      _ <- (if (confirmedCriteriaIdOption.isDefined) { CriteriaRecap.confirmed(criteria).map(List(_)) }
            else { CriteriaRecap.of(criteria) }).flatMap(logCriteria)

      // --- Shared setup ---
      targetMembers <- ApiClubMembers.get(client, effectiveSlug)
        .withClubSlugRenameRecovery(client, effectiveSlug, Some(clubId))(fresh => ApiClubMembers.get(client, fresh))
      existingUsernames = targetMembers.toMap.keySet

      clubMatches <- client.get[ApiClubMatches](ApiClubMatches.getUrl(effectiveSlug))
        .withClubSlugRenameRecovery(client, effectiveSlug, Some(clubId)) { fresh =>
          client.get[ApiClubMatches](ApiClubMatches.getUrl(fresh))
        }
      targetMatchIds = (clubMatches.registered.map(_.`@id`) ++ clubMatches.inProgress.map(_.`@id`)).toSet
      _ <- writeClubMatchRef(client, clubId, effectiveSlug, clubMatches).ignore

      formerMemberIds <-
        if (criteria.excludeFormerMembers) formerMembersOf(clubId)
        else ZIO.succeed(Set.empty[PlayerId])

      adminExcludedPlayerIds <-
        criteria.avoidAdminMinClubSize.fold(ZIO.succeed(Set.empty[PlayerId]))(
          ClubAdmin.selectPlayerIdsForSizableClubs(_, now)
        )

      excludedSlugs       <- ZIO.foreach(criteria.excludeClubs)(Club.selectId).map(_.flatten.map(_.slug).toSet)
      discoveredOpponents <- Ref.make(Set.empty[Username])
      failedAdminSlugs    <- Ref.make(Set.empty[ClubSlug])
      fetchedAdminClubs   <- Ref.make(FetchedAdminClubs.empty)
      foundRef            <- Ref.make(List.empty[FoundCandidate])
      evaluatedRef        <- Ref.make(Set.empty[Username])
      abandonedOpponents  <- Ref.make(Set.empty[Username])
      evalCountRef        <- Ref.make(0)

      runCtx = RunContext(
        client = client,
        criteria = criteria,
        clubId = clubId,
        alias = alias,
        clubMatchIds = targetMatchIds,
        formerMemberIds = formerMemberIds,
        adminExcludedPlayerIds = adminExcludedPlayerIds,
        excludedSlugs = excludedSlugs,
        now = now,
        discoveredOpponents = discoveredOpponents,
        failedAdminSlugs = failedAdminSlugs,
        fetchedAdminClubs = fetchedAdminClubs
      )
      filters              = RecruitmentFilters.buildFilterChain(criteria)
      effectiveConcurrency = DefaultExploreConcurrency

      progressBar <- ProgressDisplay.progressBar
      ctx = ExploreContext(
        runId = runId,
        clubSlug = effectiveSlug,
        filters = filters,
        runCtx = runCtx,
        foundRef = foundRef,
        evaluatedRef = evaluatedRef,
        evalCountRef = evalCountRef,
        target = effectiveTarget,
        existingUsernames = existingUsernames,
        abandonedOpponents = abandonedOpponents,
        exploreConcurrency = effectiveConcurrency,
        evalChunkSize = DefaultEvalChunkSize,
        explore = explore,
        progressBar = progressBar
      )

      pgClient <- ZIO.service[PostgresClient]

      _ <- ZIO.whenDiscard(cumulative && alreadyFound > 0) {
        ZIO.logInfo(s"[Cumulative] Already found $alreadyFound today, effective target: $effectiveTarget")
      }

      finalRun <-
        if (effectiveTarget == 0) {
          ZIO.logInfo("[Cumulative] Target already met, skipping explore") *>
            finalizeRun(
              ctx,
              trigger = trigger,
              startedAt = now,
              cumulative = cumulative,
              alreadyFound = alreadyFound,
              label = "Recruitment Complete (target already met)",
              autoConfirm = autoConfirm,
              jobRunIdOption = jobRunIdOption
            )
        } else {
          runExplorePhase(
            ctx,
            client,
            pgClient,
            sourceClubs = sourceClubs,
            timeLimitMinutes = timeLimitMinutes,
            trigger = trigger,
            startedAt = now,
            cumulative = cumulative,
            alreadyFound = alreadyFound,
            autoConfirm = autoConfirm,
            jobRunIdOption = jobRunIdOption
          )
        }
    } yield finalRun
  }

  /** The players `excludeFormerMembers` rules out, the same ones History starts from: those with any row, whether
    * ended, hidden or open, and those who sat on the club's side of a board, a membership no row may record (ADR 0023).
    * The club's current members among them are not candidates anyway.
    */
  private[recruitment] def formerMembersOf(clubId: ClubId): RIO[PostgresClient, Set[PlayerId]] =
    (ClubMember.selectClub(clubId) <&> ClubMatchBoard.selectPlayerIdsForClub(clubId)).map { (rows, playedForClub) =>
      rows.map(_.playerId).toSet ++ playedForClub
    }

  private def runExplorePhase(
    ctx: ExploreContext,
    client: ChessComClient,
    pgClient: PostgresClient,
    sourceClubs: List[ClubSlug],
    timeLimitMinutes: Option[Int],
    trigger: RunTrigger,
    startedAt: Instant,
    cumulative: Boolean,
    alreadyFound: Int,
    autoConfirm: Boolean,
    jobRunIdOption: Option[JobRunId]
  ): RIO[ChessComClient & PostgresClient, RecruitmentRun] =
    for {
      // --- Load deferred candidates from prior runs as a priority source ---
      deferredCandidates  <- RecruitmentCandidate.selectDeferredByClub(ctx.runCtx.clubId)
      deferredResolvedMap <- PlayerName.selectCurrentNames(deferredCandidates.map(_.playerId))
      deferredUsernames = deferredResolvedMap.values.filterNot(ctx.existingUsernames).toList.distinct
      _ <- ZIO.whenDiscard(deferredUsernames.nonEmpty) {
        ZIO.logInfo(s"[Deferred] Found ${deferredUsernames.size} deferred candidates from prior runs")
      }

      // --- Build initial sources from provided source clubs ---
      deferredSource = Option.when(deferredUsernames.nonEmpty)(
        UsernameSource("deferred-priority", deferredUsernames)
      )
      initialSources = deferredSource.toList ++ sourceClubs.map(ClubSource(_))

      // --- Build static strategy list (only used when explore == true) ---
      staticStrategies: List[RIO[PostgresClient, List[SourceDescriptor]]] =
        if (!ctx.explore) Nil
        else
          List(
            RecruitmentExplore.discoverCandidateOpponents(client, startedAt),
            RecruitmentExplore.discoverMatchBoardOpponents(ctx.runCtx.clubId)
          )

      // --- Run the explore loop (with optional timeout) ---
      loopEffect = RecruitmentExplore.exploreLoop(
        ctx,
        activePool = Map.empty,
        pendingSources = initialSources,
        staticStrategies = staticStrategies,
        visitedClubs = sourceClubs.toSet,
        roundRobinKeys = Nil
      )
      _ <- (timeLimitMinutes match {
        case Some(minutes) => loopEffect.timeout(minutes.toLong.minutes).unit
        case None          => loopEffect.unit
      }).onInterrupt(
        finalizeRun(
          ctx,
          trigger = trigger,
          startedAt = startedAt,
          cumulative = cumulative,
          alreadyFound = alreadyFound,
          label = "Recruitment Interrupted",
          interrupted = true,
          autoConfirm = autoConfirm,
          jobRunIdOption = jobRunIdOption
        )
          .provideEnvironment(ZEnvironment(pgClient))
          .orDie
      )

      // --- Finalize ---
      finalRun <- finalizeRun(
        ctx,
        trigger = trigger,
        startedAt = startedAt,
        cumulative = cumulative,
        alreadyFound = alreadyFound,
        label = "Recruitment Complete",
        autoConfirm = autoConfirm,
        jobRunIdOption = jobRunIdOption
      )
    } yield finalRun

  private def finalizeRun(
    ctx: ExploreContext,
    trigger: RunTrigger,
    startedAt: Instant,
    cumulative: Boolean,
    alreadyFound: Int,
    label: String,
    interrupted: Boolean = false,
    autoConfirm: Boolean,
    jobRunIdOption: Option[JobRunId]
  ): RIO[PostgresClient, RecruitmentRun] =
    for {
      _     <- ctx.progressBar.finish
      _     <- RecruitmentExplore.reclassifyExcessInvited(ctx)
      found <- ctx.foundRef.get.map(_.reverse)

      completedAt <- Clock.instant

      // --- Confirmation step: Deferred → Invited ---
      // Deferred-confirm (interactive `ccas recruit`) leaves found candidates Deferred, for the CLI to confirm through
      // the confirm endpoint, so nobody is burned if the operator declines.
      confirmed =
        if (interrupted || !autoConfirm) { Nil }
        else { found }

      evalCount <- ctx.evalCountRef.get
      clubId = ctx.runCtx.clubId
      alias  = ctx.runCtx.alias
      committed <- withTransaction {
        for {
          _ <- ZIO.foreachDiscard(confirmed) { c =>
            RecruitmentCandidate.updateOutcome(ctx.runId, c.playerId, CandidateOutcome.Invited)
              .filterOrFail(_ == 1)(new SQLException(s"No candidate row in run ${ctx.runId} for ${c.username}"))
          }
          heldCount  <- RecruitmentCandidate.selectHeldCountByRun(ctx.runId, found.map(_.playerId))
          rejections <- RecruitmentCandidate.selectRejectionCountsByRun(ctx.runId)
          finalRun = RecruitmentRun(
            runId = ctx.runId,
            clubId = clubId,
            criteriaId = ctx.runCtx.criteria.criteriaId,
            trigger = trigger,
            startedAt = startedAt,
            completedAt = Some(completedAt),
            candidatesFound = confirmed.size,
            target = Some(ctx.target),
            jobRunIdOption = jobRunIdOption
          )
          _ <- RecruitmentRun.update(finalRun)
        } yield CommittedRun(finalRun, heldCount, rejections)
      }
      duration = JDuration.between(startedAt, completedAt)
      _ <- ZIO.logInfo(s"=== $label: ${ctx.clubSlug} ===")
      _ <- ZIO.logInfo(s"Duration: ${duration.display}")
      summary = summaryLines(
        evaluated = evalCount,
        invited = confirmed.size,
        unconfirmed = found.size - confirmed.size,
        held = committed.heldCount,
        interrupted = interrupted
      )
      _ <- ZIO.foreachDiscard(summary)(ZIO.logInfo(_))
      _ <- ZIO.foreachDiscard(confirmed)(c => ZIO.logInfo(s"  ${c.username}"))
      // After the invited list, so its indented names can't read as rejections.
      _ <- logRejections(committed.rejections)
      // Cumulative summary: the total across all runs started on this run's day, so one crossing midnight still counts
      // itself. It is among them: the transaction above committed its Invited outcomes and its completed_at.
      _ <- ZIO.whenDiscard(cumulative && alreadyFound > 0) {
        for {
          todayCandidates  <- RecruitmentCandidate.selectInvitedToday(clubId, alias, startedAt)
          todayResolvedMap <- PlayerName.selectCurrentNames(todayCandidates.map(_.playerId))
          todayUsernames = todayCandidates.map { c =>
            todayResolvedMap.getOrElse(c.playerId, Username.wrap(s"[pid=${c.playerId}]"))
          }
          _ <- ZIO.logInfo(s"=== Today's Total: ${todayUsernames.size} ===")
          _ <- ZIO.foreachDiscard(todayUsernames)(u => ZIO.logInfo(s"  $u"))
        } yield ()
      }
    } yield committed.run

  /** A run's counts, each passing candidate in one of them: invited, found but not yet invited, or held for the next
    * run. A run confirms all its finds or none, so beside unconfirmed finds `Invited` could only say 0, and is left out.
    * An interrupted run's held may include finds cut off mid-check, not past the target, so it gives no reason.
    */
  private[recruitment] def summaryLines(
    evaluated: Int,
    invited: Int,
    unconfirmed: Int,
    held: Int,
    interrupted: Boolean
  ): List[String] = {
    val outcome =
      if (unconfirmed > 0) { s"Found, not yet invited: $unconfirmed" }
      else { s"Invited: $invited" }
    val heldLabel = if (interrupted) { "Held for the next run" }
    else { "Held for the next run, found past the target" }
    List(s"Candidates evaluated: $evaluated", outcome) ++ Option.when(held > 0)(s"$heldLabel: $held")
  }

  /** A finished run as its closing transaction wrote it, with the counts read back in the same transaction.
    * `heldCount` is the run's `Deferred` rows outside its finds: those trimmed from the finds at the target, and on an
    * interrupted run any find cut off between its row and the list.
    */
  private case class CommittedRun(run: RecruitmentRun, heldCount: Int, rejections: List[RejectionCount])

  // --- Report mode ---

  /** A run's report, as `ccas recruit --report` prints it above the names it invited. A run that never finished, one
    * still going or one cut off by a crash, says so rather than give a completion time.
    */
  private[recruitment] def reportLines(
    run: RecruitmentRun,
    criteriaLines: List[String],
    invitedCount: Int,
    heldCount: Int,
    evaluatedCount: Int,
    rejections: List[RejectionCount]
  ): List[String] = {
    val completion = run.completedAt match {
      case Some(completedAt) =>
        List(s"Completed: $completedAt", s"Duration:  ${JDuration.between(run.startedAt, completedAt).display}")
      case None => List("Completed: not finished")
    }
    // A run's finds left uninvited and those found past its target are stored alike, so one count names both.
    val held = if (heldCount > 0) { s" | Held for a later run: $heldCount" }
    else { "" }
    val rejectionPart = rejectionLines(rejections) match {
      case Nil   => Nil
      case block => "" :: block
    }
    List(s"Recruitment run ${run.runId}") ++ criteriaLines ++ List("", s"Started:   ${run.startedAt}") ++ completion ++
      List("", s"Evaluated: $evaluatedCount | Invited: $invitedCount$held") ++ rejectionPart
  }

  private[recruitment] def logCriteria(lines: List[String]): UIO[Unit] =
    ZIO.foreachDiscard(lines)(line => ZIO.logInfo(line))

  private[recruitment] def logRejections(rejections: List[RejectionCount]): UIO[Unit] =
    ZIO.foreachDiscard(rejectionLines(rejections))(line => ZIO.logInfo(line))

  /** A run's rejections by check, most frequent first, with how many were judged on cached figures alone. A cache
    * rejection counts under the reason it records, as a live rejection for the same check would (#478).
    */
  private[recruitment] def rejectionLines(rejections: List[RejectionCount]): List[String] =
    if (rejections.isEmpty) Nil
    else {
      val total  = rejections.map(_.count).sum
      val cached = rejections.filter(_.outcome == CandidateOutcome.RejectedFromCache).map(_.count).sum
      val byReason = rejections
        .groupMapReduce(_.reasonOption)(_.count)(_ + _)
        .toList
        .sortBy((reasonOption, count) => (-count, reasonOption.fold(Int.MaxValue)(_.ordinal)))
        .map((reasonOption, count) => (reasonOption.fold("no reason recorded")(_.label), count))
      val labelWidth = byReason.map(_._1.length).max
      val countWidth = byReason.map(_._2.toString.length).max
      val cachedNote = if (cached > 0) s", $cached of them on cached figures" else ""
      s"Rejected: $total$cachedNote" :: byReason.map { (label, count) =>
        val countText = count.toString
        s"  ${label.padTo(labelWidth, ' ')}  ${" " * (countWidth - countText.length)}$countText"
      }
    }

  /** A past run's report, read back from what the run stored. */
  def report(run: RecruitmentRun): RIO[PostgresClient, RecruitmentReport] =
    for {
      invited        <- RecruitmentCandidate.selectInvitedByRun(run.runId)
      evaluatedCount <- RecruitmentCandidate.selectCountByRun(run.runId)
      rejections     <- RecruitmentCandidate.selectRejectionCountsByRun(run.runId)
      // With no finds to set aside, every row the run left `Deferred`.
      heldCount <- RecruitmentCandidate.selectHeldCountByRun(run.runId, Nil)
      usernames <- PlayerName.selectCurrentNamesOf(invited.map(_.playerId))
      inForce   <- CriteriaRecap.ofId(run.criteriaId)
      lines = reportLines(run, inForce, invited.size, heldCount, evaluatedCount, rejections)
    } yield RecruitmentReport(lines, usernames.map(Username.unwrap))

  // --- Match ref writing ---

  private def writeClubMatchRef(
    client: ChessComClient,
    clubId: ClubId,
    clubSlug: ClubSlug,
    clubMatches: ApiClubMatches
  ): RIO[PostgresClient, Unit] =
    ZIO.whenZIODiscard(ClubMatchRef.findOrInfer(clubId).map(_.isEmpty)) {
      ZIO.foreachDiscard(clubMatches.finished.headOption) { m =>
        val parsed = RefHelpers.parseMatchUrl(m.`@id`)
        RefHelpers.fetchTeamMatchTeamsOptional(client, parsed.matchId, parsed.isLive).flatMap { teamsOption =>
          ZIO.foreachDiscard(teamsOption.flatMap(_.findClubIsTeam1(clubSlug))) { isTeam1 =>
            ClubMatchRef.upsert(ClubMatchRef(clubId, parsed.matchId, parsed.isLive, isTeam1)).unit
          }
        }
      }
    }
}
