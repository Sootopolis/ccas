package ccas.analysis.apps.recruitment

import java.sql.SQLException
import java.time.{Duration as JDuration, Instant}
import java.time.temporal.ChronoUnit

import zio.{durationLong, Clock, Ref, RIO, UIO, ZEnvironment, ZIO}

import ccas.analysis.apps.{withClubSlugRenameRecovery, ClubSlugRenameResolver, NamedClub}
import ccas.analysis.apps.membership.MembershipApp
import ccas.analysis.apps.recruitment.RecruitmentFilterDefs.CheckAdminOfDiscoveredClub.FetchedAdminClubs
import ccas.analysis.apps.ref.RefHelpers
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.club.{ApiClubMatches, ApiClubMembers}
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.utils.{display, displayUtc, ProgressDisplay}
import ccas.utils.client.ChessComClient
import ccas.utils.errors.{safeMessage, ConflictException}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object RecruitmentApp {

  private val DefaultTarget             = 30
  private val DefaultExploreConcurrency = 1
  private val DefaultEvalChunkSize      = 32 // candidates per checkpoint (source-switch interval)

  // --- Phase 1: Initialise ---

  /** `expectedClubIdOption` guards against `clubSlug` now answering as another club: see
    * [[ClubSlugRenameResolver.fetchExpecting]].
    */
  def recruit(
    clubSlug: ClubSlug,
    expectedClubIdOption: Option[ClubId],
    alias: String,
    target: Option[Int],
    // The earlier invites counted towards the target; None counts only this run's own.
    lookbackOption: Option[Lookback],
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
      countedFrom = lookbackOption.map(_.start(now))
      alreadyInvited <- ZIO.foreach(countedFrom) { from =>
        RecruitmentCandidate.selectInvitedSince(clubId, aliasOption = None, from = from, to = now)
      }.map(_.getOrElse(Nil))
      effectiveTarget = (resolvedTarget - alreadyInvited.size) max 0
      runId <- RecruitmentRun.insert(
        clubId = clubId,
        criteriaId = criteria.criteriaId,
        trigger = trigger,
        startedAt = now,
        target = Some(effectiveTarget),
        jobRunIdOption = jobRunIdOption,
        countedFrom = countedFrom
      )
      run = RecruitmentRun(
        runId = runId,
        clubId = clubId,
        criteriaId = criteria.criteriaId,
        trigger = trigger,
        startedAt = now,
        completedAt = None,
        candidatesFound = 0,
        target = Some(effectiveTarget),
        jobRunIdOption = jobRunIdOption,
        countedFrom = countedFrom
      )
      // Just read and confirmed at the terminal, the recap is named in one line rather than shown again.
      _ <- (if (confirmedCriteriaIdOption.isDefined) { CriteriaRecap.confirmed(criteria).map(List(_)) }
            else { CriteriaRecap.of(criteria) }).flatMap(logLines)

      // --- Shared setup ---
      targetMembers <- ApiClubMembers.get(client, effectiveSlug)
        .withClubSlugRenameRecovery(client, effectiveSlug, Some(clubId))(fresh => ApiClubMembers.get(client, fresh))
      // Found again, someone already counted would use up target without adding a name.
      countedUsernames <- PlayerName.selectCurrentNamesOf(alreadyInvited.map(_.playerId))
      memberUsernames   = targetMembers.toMap.keySet
      existingUsernames = memberUsernames ++ countedUsernames
      memberHolders <- PlayerName.selectCurrentHolders(memberUsernames)
      existingIds = memberHolders.values.toSet ++ alreadyInvited.map(_.playerId)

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
        clubMatchIds = targetMatchIds,
        formerMemberIds = formerMemberIds,
        adminExcludedPlayerIds = adminExcludedPlayerIds,
        excludedSlugs = excludedSlugs,
        now = now,
        discoveredOpponents = discoveredOpponents,
        failedAdminSlugs = failedAdminSlugs,
        fetchedAdminClubs = fetchedAdminClubs
      )
      ruledOut <- ruledOutOnRecord(runCtx, alias)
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
        existingIds = existingIds,
        ruledOut = ruledOut,
        abandonedOpponents = abandonedOpponents,
        exploreConcurrency = effectiveConcurrency,
        evalChunkSize = DefaultEvalChunkSize,
        explore = explore,
        progressBar = progressBar
      )

      pgClient <- ZIO.service[PostgresClient]

      _ <- ZIO.foreachDiscard(countedFrom.filter(_ => alreadyInvited.nonEmpty)) { from =>
        ZIO.logInfo(s"Already invited since $from: ${alreadyInvited.size}, effective target: $effectiveTarget")
      }

      finalRun <-
        if (effectiveTarget == 0) {
          ZIO.logInfo("Target already met, skipping explore") *>
            finaliseRun(
              ctx,
              run,
              label = "Recruitment Complete (target already met)",
              interrupted = false,
              autoConfirm = autoConfirm
            )
        } else {
          runExplorePhase(
            ctx,
            pgClient,
            sourceClubs = sourceClubs,
            run,
            timeLimitMinutes = timeLimitMinutes,
            autoConfirm = autoConfirm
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

  /** Players our own rows rule out, whatever Chess.com says of them now. A player in more than one group counts in the
    * first.
    */
  private[recruitment] def ruledOutOnRecord(run: RunContext, alias: String): RIO[PostgresClient, List[RuledOut]] = {
    def daysAgo(days: Int): Instant = run.now.minus(days, ChronoUnit.DAYS)
    val invited = ZIO.foreach(run.criteria.daysSinceLastInvited) { days =>
      RecruitmentCandidate.selectInvitedIdsAfter(run.clubId, daysAgo(days))
    }
    val rejected = ZIO.foreach(run.criteria.daysSinceRejected) { days =>
      RecruitmentCandidate.selectRejectedIdsAfter(run.clubId, alias, daysAgo(days))
    }
    val blacklisted = RecruitmentBlacklist.selectActiveByClub(run.clubId, run.now)
    (invited <&> rejected <&> blacklisted).map { (invitedOption, rejectedOption, blacklist) =>
      List(
        RuledOut("invited recently", invitedOption.getOrElse(Set.empty), chainRejects = true),
        RuledOut("rejected recently", rejectedOption.getOrElse(Set.empty), chainRejects = false),
        RuledOut("blacklisted", blacklist.map(_.playerId).toSet, chainRejects = true),
        RuledOut("admins of sizable clubs", run.adminExcludedPlayerIds, chainRejects = true),
        RuledOut("former members", run.formerMemberIds, chainRejects = true)
      )
    }
  }

  private def runExplorePhase(
    ctx: ExploreContext,
    pgClient: PostgresClient,
    sourceClubs: List[ClubSlug],
    run: RecruitmentRun,
    timeLimitMinutes: Option[Int],
    autoConfirm: Boolean
  ): RIO[ChessComClient & PostgresClient, RecruitmentRun] =
    for {
      // --- Load deferred candidates from prior runs as a priority source ---
      deferredCandidates <- RecruitmentCandidate.selectDeferredByClub(ctx.runCtx.clubId)
      deferredPlayers <- RecruitmentExplore.playersOnRecord(deferredCandidates.map(_.playerId).distinct)
        .map(_.filterNot(ctx.isExisting))
      _ <- ZIO.whenDiscard(deferredPlayers.nonEmpty) {
        ZIO.logInfo(s"Found ${deferredPlayers.size} deferred candidates from prior runs")
      }

      // --- Build initial sources from provided source clubs ---
      deferredSource = Option.when(deferredPlayers.nonEmpty)(PlayerSource(CandidateSource.HeldOver, deferredPlayers))
      initialSources = deferredSource.toList ++ sourceClubs.map(ClubSource(_))

      // --- Ways to find more sources (only used when explore == true) ---
      strategies =
        if (!ctx.explore) Nil
        else
          List(RecruitmentExplore.startingPlayerOpponents(ctx), RecruitmentExplore.finishedMatchOpponents(ctx.runCtx))

      // --- Run the explore loop (with optional timeout) ---
      loopEffect = RecruitmentExplore.exploreLoop(
        ctx,
        activePool = Map.empty,
        pendingSources = initialSources,
        strategies = strategies,
        visitedClubs = sourceClubs.toSet,
        roundRobinKeys = Nil
      )
      _ <- (timeLimitMinutes match {
        case Some(minutes) => loopEffect.timeout(minutes.toLong.minutes).unit
        case None          => loopEffect.unit
      }).onInterrupt(
        finaliseRun(
          ctx,
          run,
          label = "Recruitment Interrupted",
          interrupted = true,
          autoConfirm = autoConfirm
        )
          .provideEnvironment(ZEnvironment(pgClient))
          .orDie
      )

      // --- Finalise ---
      finalRun <- finaliseRun(
        ctx,
        run,
        label = "Recruitment Complete",
        interrupted = false,
        autoConfirm = autoConfirm
      )
    } yield finalRun

  /** `run` is the row as it was inserted, which this closes. */
  private def finaliseRun(
    ctx: ExploreContext,
    run: RecruitmentRun,
    label: String,
    interrupted: Boolean,
    autoConfirm: Boolean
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
      committed <- withTransaction {
        for {
          _ <- ZIO.foreachDiscard(confirmed) { c =>
            RecruitmentCandidate.updateOutcome(ctx.runId, c.playerId, CandidateOutcome.Invited)
              .filterOrFail(_ == 1)(new SQLException(s"No candidate row in run ${ctx.runId} for ${c.username}"))
          }
          heldCount  <- RecruitmentCandidate.selectHeldCountByRun(ctx.runId, found.map(_.playerId))
          rejections <- RecruitmentCandidate.selectRejectionCountsByRun(ctx.runId)
          sources    <- RecruitmentCandidate.selectSourceCountsByRun(ctx.runId)
          finalRun = run.copy(completedAt = Some(completedAt), candidatesFound = confirmed.size)
          _ <- RecruitmentRun.update(finalRun)
        } yield CommittedRun(finalRun, heldCount, rejections, sources)
      }
      duration    = JDuration.between(run.startedAt, completedAt)
      unconfirmed = found.size - confirmed.size
      _ <- ZIO.logInfo(s"=== $label: ${ctx.clubSlug} ===")
      _ <- ZIO.logInfo(s"Duration: ${duration.display}")
      summary = summaryLines(
        evaluated = evalCount,
        invited = confirmed.size,
        unconfirmed = unconfirmed,
        held = committed.heldCount,
        interrupted = interrupted
      )
      _ <- ZIO.foreachDiscard(summary)(ZIO.logInfo(_))
      _ <- ZIO.foreachDiscard(confirmed)(c => ZIO.logInfo(s"  ${c.username}"))
      // After the invited list, so its indented names can't read as rejections.
      _ <- logRejections(committed.rejections)
      _ <- logLines(sourceLines(committed.sources))
      // The run is saved by now, so failing to list them is no reason to report it as failed.
      _ <- ZIO.foreachDiscard(run.countedFrom)(logCounted(run, _, invited = confirmed.size, unconfirmed = unconfirmed))
        .catchAll(e => ZIO.logWarning(s"The run is saved, but its earlier invites can't be listed: ${e.safeMessage}"))
    } yield committed.run

  /** Everyone a cumulative run counts, when that is more than the `invited` it has just listed. Finds the operator has
    * still to confirm are not among them, and the heading says so.
    */
  private def logCounted(
    run: RecruitmentRun,
    from: Instant,
    invited: Int,
    unconfirmed: Int
  ): RIO[PostgresClient, Unit] =
    for {
      counted <- RecruitmentCandidate.selectCountedBy(run)
      _ <- ZIO.whenDiscard(counted.size > invited) {
        val without = if (unconfirmed > 0) { ", without this run's finds" }
        else { "" }
        for {
          names <- Player.selectDisplayNames(counted.map(_.playerId))
          _     <- ZIO.logInfo(s"=== Invited by runs since $from$without: ${counted.size} ===")
          _     <- ZIO.foreachDiscard(counted.flatMap(c => names.get(c.playerId)))(name => ZIO.logInfo(s"  $name"))
        } yield ()
      }
    } yield ()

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
  private case class CommittedRun(
    run: RecruitmentRun,
    heldCount: Int,
    rejections: List[RejectionCount],
    sources: List[SourceCount]
  )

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
    rejections: List[RejectionCount],
    sources: List[SourceCount]
  ): List[String] = {
    val completion = run.completedAt match {
      case Some(completedAt) =>
        List(s"Completed: $completedAt", s"Duration:  ${JDuration.between(run.startedAt, completedAt).display}")
      case None => List("Completed: not finished")
    }
    // A run's finds left uninvited and those found past its target are stored alike, so one count names both.
    val held = if (heldCount > 0) { s" | Held for a later run: $heldCount" }
    else { "" }
    val blocks = List(rejectionLines(rejections), sourceLines(sources)).filter(_.nonEmpty).flatMap("" :: _)
    List(s"Recruitment run ${run.runId}") ++ criteriaLines ++ List("", s"Started:   ${run.startedAt}") ++ completion ++
      List("", s"Evaluated: $evaluatedCount | Invited: $invitedCount$held") ++ blocks
  }

  private[recruitment] def logLines(lines: List[String]): UIO[Unit] =
    ZIO.foreachDiscard(lines)(line => ZIO.logInfo(line))

  private[recruitment] def logRejections(rejections: List[RejectionCount]): UIO[Unit] =
    logLines(rejectionLines(rejections))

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
        s"  ${label.padTo(labelWidth, ' ')}  ${rightAligned(count, countWidth)}"
      }
    }

  private def rightAligned(count: Int, width: Int): String = {
    val text = count.toString
    " " * (width - text.length) + text
  }

  /** How many of a run's candidates each source gave and how many of them passed, in the order a run draws on them.
    * Nothing for a run from before sources were stored.
    */
  private[recruitment] def sourceLines(sources: List[SourceCount]): List[String] =
    if (sources.isEmpty) Nil
    else {
      val labelWidth     = sources.map(_.source.label.length).max
      val evaluatedWidth = sources.map(_.evaluated.toString.length).max
      val passedWidth    = sources.map(_.passed.toString.length).max
      "By source:" :: sources.sortBy(_.source.ordinal).map { count =>
        val evaluated = rightAligned(count.evaluated, evaluatedWidth)
        val passed    = rightAligned(count.passed, passedWidth)
        s"  ${count.source.label.padTo(labelWidth, ' ')}  $evaluated evaluated, $passed passed"
      }
    }

  /** A past run's report, read back from what the run stored. */
  def report(run: RecruitmentRun): RIO[PostgresClient, RecruitmentReport] =
    for {
      invited   <- RecruitmentCandidate.selectInvitedByRun(run.runId)
      lines     <- storedLines(run, invited.size)
      usernames <- PlayerName.selectCurrentNamesOf(invited.map(_.playerId))
    } yield RecruitmentReport(lines, usernames.map(Username.unwrap))

  /** The [[report]] of the club's latest run or, with `aliasOption`, of its latest under the criteria of that name; `None`
    * if there is no such run. With `lookbackOption`, it ends with everyone invited by runs started in that period, counted
    * back from now and under those same criteria, in place of the run's own invites.
    */
  def latestReport(
    clubId: ClubId,
    aliasOption: Option[String],
    lookbackOption: Option[Lookback]
  ): RIO[PostgresClient, Option[RecruitmentReport]] =
    RecruitmentRun.selectLatest(clubId, aliasOption).flatMap {
      ZIO.foreach(_)(run => lookbackOption.fold(report(run))(periodReport(run, aliasOption, _)))
    }

  private def periodReport(
    latest: RecruitmentRun,
    aliasOption: Option[String],
    lookback: Lookback
  ): RIO[PostgresClient, RecruitmentReport] =
    for {
      ownInvited <- RecruitmentCandidate.selectInvitedByRun(latest.runId)
      lines      <- storedLines(latest, ownInvited.size)
      now        <- Clock.instant
      from = lookback.start(now)
      invited   <- RecruitmentCandidate.selectInvitedSince(latest.clubId, aliasOption, from = from, to = now)
      usernames <- PlayerName.selectCurrentNamesOf(invited.map(_.playerId))
      heading = s"Invited${RecruitmentCriteriaApp.under(aliasOption)} by runs since ${from.displayUtc}: ${invited.size}"
    } yield RecruitmentReport(lines ++ List("", heading), usernames.map(Username.unwrap))

  private def storedLines(run: RecruitmentRun, invitedCount: Int): RIO[PostgresClient, List[String]] =
    for {
      evaluatedCount <- RecruitmentCandidate.selectCountByRun(run.runId)
      rejections     <- RecruitmentCandidate.selectRejectionCountsByRun(run.runId)
      sources        <- RecruitmentCandidate.selectSourceCountsByRun(run.runId)
      // With no finds to set aside, every row the run left `Deferred`.
      heldCount <- RecruitmentCandidate.selectHeldCountByRun(run.runId, Nil)
      inForce   <- CriteriaRecap.ofId(run.criteriaId)
    } yield reportLines(
      run,
      inForce,
      invitedCount = invitedCount,
      heldCount = heldCount,
      evaluatedCount = evaluatedCount,
      rejections = rejections,
      sources = sources
    )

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
