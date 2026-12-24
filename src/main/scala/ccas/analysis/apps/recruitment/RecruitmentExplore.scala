package ccas.analysis.apps.recruitment

import java.time.Instant
import java.time.temporal.ChronoUnit

import zio.{RIO, Task, UIO, ZIO}

import ccas.analysis.apps.ClubSlugRenameResolver
import ccas.analysis.tables.*
import ccas.analysis.tables.PlayerRecruitmentCache.StatsWindowDays
import ccas.api.club.{ApiClub, ApiClubMembers}
import ccas.api.misc.subtypes.{ClubSlug, PlayerId, Username}
import ccas.api.player.ApiPlayerArchive.ApiPlayerArchiveGame
import ccas.utils.ApiConcurrency
import ccas.utils.client.{onNotFound, ChessComClient}
import ccas.utils.sql.PostgresClient

private[recruitment] object RecruitmentExplore {

  private case class ReplenishResult(
    newSources: List[SourceDescriptor],
    remainingStrategies: List[SourceStrategy]
  )

  // --- Explore loop ---

  def exploreLoop(
    ctx: ExploreContext,
    activePool: Map[String, SourceState],
    pendingSources: List[SourceDescriptor],
    strategies: List[SourceStrategy],
    visitedClubs: Set[ClubSlug],
    roundRobinKeys: List[String]
  ): RIO[PostgresClient, Unit] =
    for {
      found <- ctx.foundRef.get
      _ <- ZIO.whenDiscard(found.size < ctx.target) {
        if (activePool.isEmpty && pendingSources.isEmpty)
          tryReplenishAndContinue(ctx, activePool, visitedClubs, strategies, roundRobinKeys)
        else
          activateAndPickCandidate(ctx, activePool, pendingSources, strategies, visitedClubs, roundRobinKeys)
      }
    } yield ()

  private def tryReplenishAndContinue(
    ctx: ExploreContext,
    activePool: Map[String, SourceState],
    visitedClubs: Set[ClubSlug],
    strategies: List[SourceStrategy],
    roundRobinKeys: List[String]
  ): RIO[PostgresClient, Unit] =
    for {
      replenished <- replenish(ctx, strategies)
      _ <- ZIO.whenDiscard(replenished.newSources.nonEmpty || replenished.remainingStrategies.nonEmpty) {
        exploreLoop(
          ctx,
          activePool = activePool,
          pendingSources = replenished.newSources,
          strategies = replenished.remainingStrategies,
          visitedClubs = visitedClubs,
          roundRobinKeys = roundRobinKeys
        )
      }
    } yield ()

  private def activateAndPickCandidate(
    ctx: ExploreContext,
    activePool: Map[String, SourceState],
    pendingSources: List[SourceDescriptor],
    strategies: List[SourceStrategy],
    visitedClubs: Set[ClubSlug],
    roundRobinKeys: List[String]
  ): RIO[PostgresClient, Unit] =
    for {
      evaluated  <- ctx.evaluatedRef.get
      activation <- activateSources(ctx, activePool, pendingSources, evaluated, visitedClubs)
      _ <-
        if (activation.pool.isEmpty)
          // Don't drop activation.pending: when every source activated this round yields zero candidates the pool is
          // empty but un-activated source clubs may still remain (with exploreConcurrency=1, splitAt activates one
          // source per round). The sibling arms (the empty-`remaining` source branch below and
          // `evaluateBatchFromSource`) thread pending through; route back via exploreLoop so the remaining sources are
          // drained. exploreLoop's own (pool empty && pending empty) guard still reaches tryReplenishAndContinue when
          // pending is genuinely empty, so the no-sources case is unchanged.
          exploreLoop(ctx, activation.pool, activation.pending, strategies, activation.visited, roundRobinKeys)
        else {
          val keys =
            if (roundRobinKeys.exists(activation.pool.contains)) roundRobinKeys.filter(activation.pool.contains)
            else activation.pool.keys.toList
          for {
            picked <- keys match {
              case head :: tail => ZIO.succeed((head, tail :+ head))
              case Nil          => ZIO.die(new IllegalStateException("pool non-empty but no keys"))
            }
            (sourceId, nextKeys) = picked
            sourceState          = activation.pool(sourceId)
            _ <-
              if (sourceState.remaining.isEmpty) {
                val pool3 = activation.pool - sourceId
                exploreLoop(
                  ctx,
                  activePool = pool3,
                  pendingSources = activation.pending,
                  strategies = strategies,
                  visitedClubs = activation.visited,
                  roundRobinKeys = nextKeys.filter(_ != sourceId)
                )
              } else {
                evaluateBatchFromSource(
                  ctx,
                  pool = activation.pool,
                  sourceState = sourceState,
                  sourceId = sourceId,
                  pendingSources = activation.pending,
                  strategies = strategies,
                  visitedClubs = activation.visited,
                  nextKeys = nextKeys
                )
              }
          } yield ()
        }
    } yield ()

  private def evaluateBatchFromSource(
    ctx: ExploreContext,
    pool: Map[String, SourceState],
    sourceState: SourceState,
    sourceId: String,
    pendingSources: List[SourceDescriptor],
    strategies: List[SourceStrategy],
    visitedClubs: Set[ClubSlug],
    nextKeys: List[String]
  ): RIO[PostgresClient, Unit] = {
    val (chunk, rest) = sourceState.remaining.splitAt(ctx.evalChunkSize)
    val pool3         = pool.updated(sourceId, sourceState.copy(remaining = rest))
    for {
      alreadyEvaluated <- ctx.evaluatedRef.get
      freshChunk = chunk.filterNot(listed => alreadyEvaluated(listed.username))

      // Evaluate chunk with bounded parallelism — update refs per-candidate for lively progress
      results <- ZIO.foreachPar(freshChunk) { listed =>
        for {
          foundOption <- RecruitmentFilters
            .evaluateCandidate(ctx.runId, listed, sourceState.kind, ctx.runCtx, ctx.filters)
          count <- ctx.evalCountRef.updateAndGet(_ + 1)
          // A find also under the name they answered to, which another source may list them by.
          _ <- ctx.evaluatedRef.update(_ ++ foundOption.map(_.username) + listed.username)
          _ <- ZIO.foreachDiscard(foundOption)(found => ctx.foundRef.update(found :: _))
          _ <- ZIO.whenDiscard(count % 4 == 0)(printProgress(ctx, sourceId))
        } yield foundOption
      }.withParallelism(ApiConcurrency.fiberCap(ctx.runCtx.client))
      _ <- printProgress(ctx, sourceId) // ensure final state is rendered

      // Batch-level cleanup: every candidate not found was rejected or errored
      rejectedInBatch = results.count(_.isEmpty)
      _ <- reclassifyExcessInvited(ctx)

      // Compute consecutive rejects: trailing rejects after last invite in chunk
      chunkConsecutiveRejects = {
        val lastInviteIdx = results.lastIndexWhere(_.isDefined)
        if (lastInviteIdx >= 0) results.drop(lastInviteIdx + 1).size
        else sourceState.consecutiveRejects + results.size
      }

      updatedSource = pool3(sourceId).copy(
        evaluated = sourceState.evaluated + freshChunk.size,
        rejected = sourceState.rejected + rejectedInBatch,
        consecutiveRejects = chunkConsecutiveRejects
      )
      pool4 <-
        if (ctx.explore && isGrim(updatedSource)) {
          // The opponents left in it are remembered: offered again by a later source, they would be evaluated after all,
          // with the count of rejections back at 0.
          ZIO.whenDiscard(sourceState.kind.givesOpponents) {
            ctx.abandonedOpponents.update(_ ++ updatedSource.remaining.map(_.username))
          } *>
            ZIO.logInfo(
              s"Abandoning grim source: $sourceId (eval=${updatedSource.evaluated}, rej=${updatedSource.rejected})"
            ).as(pool3 - sourceId)
        } else ZIO.succeed(pool3.updated(sourceId, updatedSource))
      _ <- exploreLoop(ctx, pool4, pendingSources, strategies, visitedClubs, nextKeys)
    } yield ()
  }

  private def printProgress(ctx: ExploreContext, sourceId: String): UIO[Unit] =
    for {
      found     <- ctx.foundRef.get
      evalCount <- ctx.evalCountRef.get
      _ <- ctx.progressBar.print(
        current = found.size,
        total = ctx.target,
        text = s"[Progress] $sourceId | Evaluated: $evalCount | Found: ${found.size}/${ctx.target}"
      )
    } yield ()

  /** When found count exceeds the target, trim the newest excess from foundRef so the loop stops and the auto-confirm
    * `found` list is capped. The excess candidates stay Deferred in the DB (carried to the next run via
    * `selectDeferredByClub`); the interactive confirm path caps its flip at the run's target, so a chunk overshoot never
    * invites beyond target. No DB write is needed here.
    */
  def reclassifyExcessInvited(ctx: ExploreContext): RIO[PostgresClient, Unit] =
    // foundRef is prepend-ordered (newest first), so drop excess from the head
    ctx.foundRef.update { found =>
      val excess = found.size - ctx.target
      if (excess > 0) found.drop(excess) else found
    }

  // --- Source activation ---

  private def activateSources(
    ctx: ExploreContext,
    activePool: Map[String, SourceState],
    pendingSources: List[SourceDescriptor],
    evaluatedUsernames: Set[Username],
    visitedClubs: Set[ClubSlug]
  ): RIO[PostgresClient, ActivationResult] = {
    val slotsAvailable = ctx.exploreConcurrency - activePool.size
    if (slotsAvailable <= 0 || pendingSources.isEmpty)
      ZIO.succeed(ActivationResult(activePool, pendingSources, visitedClubs))
    else {
      val (toActivate, remaining) = pendingSources.splitAt(slotsAvailable)
      ZIO.foreachPar(toActivate) { source =>
        activateSource(ctx, source, evaluatedUsernames).map(members => (source, members))
      }.map { results =>
        val (pool2, visited2) = results.foldLeft((activePool, visitedClubs)) {
          case ((pool, visited), (source, members)) =>
            val newVisited = source match {
              case ClubSource(name) => visited + name
              case _                => visited
            }
            if (members.isEmpty) (pool, newVisited)
            else (pool + (source.id -> SourceState(source.kind, members, 0, 0, 0)), newVisited)
        }
        ActivationResult(pool2, remaining, visited2)
      }
    }
  }

  /** Loads the source club's members (and admins, when `excludeSourceAdmins`) and trims the candidate list against
    * existing memberships and already-evaluated usernames. Resolves any rename ONCE up front via
    * `ClubSlugRenameResolver.resolveAndPersist`, then runs the two endpoint fetches under the canonical slug. Doing
    * the resolver call inside the parallel `zipPar` would race: whichever leg's wrap won would update the Club row,
    * causing the loser's `deriveHint` lookup to miss and leaving its 404 unrecovered.
    *
    * On the recovery path the resolver returns a verified `ApiClub` for free; we extract admins from it directly
    * instead of issuing a redundant `ApiClub.get(fresh)` in the retry.
    */
  def gatherClubCandidates(
    client: ChessComClient,
    clubSlug: ClubSlug,
    excludeSourceAdmins: Boolean,
    existingUsernames: Set[Username],
    evaluatedUsernames: Set[Username]
  ): RIO[PostgresClient, List[Username]] = {
    def fetchMembers(slug: ClubSlug): Task[List[Username]] =
      ApiClubMembers.get(client, slug).map(_.all.map(_.username).toList)
    def fetchAdmins(slug: ClubSlug): Task[Set[Username]] =
      ApiClub.get(client, slug).map(_.adminUsernames)
    def fetchBoth(slug: ClubSlug): Task[(List[Username], Set[Username])] =
      if (excludeSourceAdmins) { fetchMembers(slug).zipPar(fetchAdmins(slug)) }
      else { fetchMembers(slug).map(m => (m, Set.empty[Username])) }

    val combined: RIO[PostgresClient, (List[Username], Set[Username])] =
      fetchBoth(clubSlug).onNotFound { e =>
        ClubSlugRenameResolver.resolveAndPersist(client, staleSlug = clubSlug, clubIdHint = None).flatMap {
          case Some(resolved) =>
            // Reuse the resolver's verified ApiClub to skip a duplicate `ApiClub.get(fresh)` on the admins leg.
            // Members still need a fresh fetch (different endpoint).
            val adminsCached = ZIO.succeed(resolved.api.adminUsernames)
            val membersFresh = fetchMembers(resolved.slug)
            val retried =
              if (excludeSourceAdmins) { membersFresh.zipPar(adminsCached) }
              else { membersFresh.map(m => (m, Set.empty[Username])) }
            ZIO.logInfo(s"  Slug rename recovered: $clubSlug → ${resolved.slug}; retrying gatherClubCandidates") *>
              retried
          case None => ZIO.fail(e)
        }
      }

    combined.map { (orderedMembers, adminUsernames) =>
      val exclude = existingUsernames ++ evaluatedUsernames ++ adminUsernames
      orderedMembers.filterNot(exclude).distinct
    }
  }

  private def activateSource(
    ctx: ExploreContext,
    source: SourceDescriptor,
    evaluatedUsernames: Set[Username]
  ): RIO[PostgresClient, List[ListedPlayer]] =
    for {
      listed <- source match {
        case ClubSource(clubSlug) =>
          gatherClubCandidates(
            client = ctx.runCtx.client,
            clubSlug = clubSlug,
            excludeSourceAdmins = ctx.runCtx.criteria.excludeSourceAdmins,
            existingUsernames = ctx.existingUsernames,
            evaluatedUsernames = evaluatedUsernames
          ).map(_.map(ListedPlayer(_, playerIdOption = None)))
        case PlayerSource(_, players) =>
          ctx.abandonedOpponents.get.map { abandoned =>
            val passedOver = evaluatedUsernames ++ abandoned
            players.filterNot(player => ctx.isExisting(player) || passedOver(player.username))
          }
      }
      // Someone held over whom the filter chain would reject needs that evaluation to settle them, or every later run
      // would hold them over again.
      groups =
        if (source.kind == CandidateSource.HeldOver) { ctx.ruledOut.filterNot(_.chainRejects) }
        else { ctx.ruledOut }
      ruledOut <- ruledOutOnRecord(groups, listed)
      candidates = listed.filterNot(ruledOut.contains)
      _ <- ZIO.logInfo(s"Activated source: ${source.id} (${candidates.size} candidates${leftOut(ctx, ruledOut)})")
    } yield candidates

  /** Those of `players` in one of `groups`, and why. A player listed without their id is taken for the name's holder in
    * our rows; a name nobody holds there rules no one out.
    */
  private[recruitment] def ruledOutOnRecord(
    groups: List[RuledOut],
    players: List[ListedPlayer]
  ): RIO[PostgresClient, Map[ListedPlayer, String]] =
    PlayerName.selectCurrentHolders(players.filter(_.playerIdOption.isEmpty).map(_.username)).map { holders =>
      players.flatMap { player =>
        for {
          playerId <- player.playerIdOption.orElse(holders.get(player.username))
          group    <- groups.find(_.playerIds.contains(playerId))
        } yield player -> group.label
      }.toMap
    }

  private def leftOut(ctx: ExploreContext, ruledOut: Map[ListedPlayer, String]): String =
    if (ruledOut.isEmpty) { "" }
    else {
      val counts  = ruledOut.values.groupMapReduce(identity)(_ => 1)(_ + _)
      val byLabel = ctx.ruledOut.map(_.label).flatMap(label => counts.get(label).map(count => s"$count $label"))
      s"; left out ${ruledOut.size} on record: ${byLabel.mkString(", ")}"
    }

  // --- Replenishment ---

  private def replenish(
    ctx: ExploreContext,
    strategies: List[SourceStrategy]
  ): RIO[PostgresClient, ReplenishResult] =
    if (!ctx.explore) ZIO.succeed(ReplenishResult(Nil, strategies))
    else
      for {
        // Emptied as it is read: a name left in it would be offered on every round, and a run whose sources drop them all
        // would never end.
        opponents <- ctx.runCtx.discoveredOpponents.getAndSet(Set.empty)
        result <-
          if (opponents.nonEmpty) {
            val source = opponentsMet(CandidateSource.CheckedPlayerOpponent, opponents)
            ZIO.logInfo(s"The games of players checked gave ${opponents.size} opponents to consider")
              .as(ReplenishResult(List(source), strategies))
          } else {
            strategies match {
              case Nil => ZIO.succeed(ReplenishResult(Nil, Nil))
              case head :: tail =>
                head.map { draw =>
                  ReplenishResult(List(draw.source).filter(_.players.nonEmpty), draw.nextOption.toList ++ tail)
                }
            }
          }
      } yield result

  // --- Discovery strategies ---

  /** How many starting players one draw reads the games of. */
  private val StartingPlayersPerDraw = 20

  /** A run stops drawing starting players after this many draws in a row led to no find. */
  private val MaxFruitlessDraws = 2

  /** The opponents of players active in team matches, a set of players at a time for as long as the run needs more:
    * first those rated within the criteria's limits, as a player's opponents are rated much as they are (ADR 0041).
    */
  def startingPlayerOpponents(ctx: ExploreContext): SourceStrategy = {
    val criteria = ctx.runCtx.criteria
    PlayerRecruitmentCache.selectTmActiveByElo(criteria.dailyMinElo, criteria.dailyMaxElo).flatMap { players =>
      drawStartingPlayers(ctx, players.grouped(StartingPlayersPerDraw).toList, fruitlessDraws = 0)
    }
  }

  private def drawStartingPlayers(
    ctx: ExploreContext,
    playerSets: List[List[PlayerId]],
    fruitlessDraws: Int
  ): SourceStrategy =
    playerSets match {
      case Nil => ZIO.logInfo("No starting players left to draw").as(startingPlayerDraw(Set.empty, nextOption = None))
      case _ if fruitlessDraws >= MaxFruitlessDraws =>
        ZIO.logInfo(s"Drawing no more starting players: the last $fruitlessDraws sets led to no find")
          .as(startingPlayerDraw(Set.empty, nextOption = None))
      case players :: rest =>
        for {
          foundBefore <- ctx.foundRef.get.map(_.size)
          gamesRead   <- teamMatchGamesOf(ctx.runCtx.client, ctx.runCtx.now, players)
          opponents = RecruitmentStatsHelpers.candidateOpponents(gamesRead, ctx.runCtx.criteria)
          unread    = players.size - gamesRead.size
          unreadNote =
            if (unread > 0) { s"; $unread more could not be read" }
            else { "" }
          _ <- ZIO.logInfo(
            s"The games of ${gamesRead.size} starting players gave ${opponents.size} opponents to consider$unreadNote"
          )
          // Drawn on again only once the run has nothing else to evaluate, so every find since this draw counts for it.
          // A set that could not be read counts as one without a find, or a lasting failure would go through every set.
          next = ctx.foundRef.get.flatMap { found =>
            drawStartingPlayers(ctx, rest, fruitlessDraws = if (found.size > foundBefore) 0 else fruitlessDraws + 1)
          }
        } yield startingPlayerDraw(opponents, nextOption = Some(next))
    }

  private def startingPlayerDraw(opponents: Set[Username], nextOption: Option[SourceStrategy]): SourceDraw =
    SourceDraw(opponentsMet(CandidateSource.StartingPlayerOpponent, opponents), nextOption)

  /** The opponents some players' game archives name: Chess.com's names, with nothing to say whose they are. */
  private def opponentsMet(kind: CandidateSource, opponents: Set[Username]): PlayerSource =
    PlayerSource(kind, opponents.toList.map(ListedPlayer(_, playerIdOption = None)))

  /** The players our own rows list, in the order given, each under the last name they held: even one another player has
    * taken since leads to them, by their id (#719). Anyone our rows never recorded a name for is left out.
    */
  def playersOnRecord(playerIds: List[PlayerId]): RIO[PostgresClient, List[ListedPlayer]] =
    PlayerName.selectPlayers(playerIds).map { windows =>
      // A player's windows come oldest first, so the last one stands.
      val lastNames = windows.map(window => window.playerId -> window.username).toMap
      playerIds.flatMap(playerId => lastNames.get(playerId).map(ListedPlayer(_, Some(playerId))))
    }

  /** The team-match games of the last 90 days of each player whose games can be read, by the name they go by now. */
  def teamMatchGamesOf(
    client: ChessComClient,
    now: Instant,
    playerIds: List[PlayerId]
  ): RIO[PostgresClient, List[(Username, List[ApiPlayerArchiveGame])]] = {
    val cutoff = now.minus(StatsWindowDays, ChronoUnit.DAYS)
    for {
      playerNames <- PlayerName.selectCurrentNames(playerIds)
      gamesRead <- ZIO.foreachPar(playerNames.toList) { (playerId, username) =>
        RecruitmentStatsHelpers.recentArchives(client, username, playerId, now).map { (currentName, archives) =>
          currentName -> RecruitmentStatsHelpers.teamMatchGames(archives, cutoff)
        }.option
      }.withParallelism(ApiConcurrency.fiberCap(client))
    } yield gamesRead.flatten
  }

  /** The players the club's teams met, the most recently met first, less those rated outside the criteria's limits. */
  def finishedMatchOpponents(run: RunContext): SourceStrategy =
    for {
      met <- ClubMatchBoard.selectOpponentsForClub(run.clubId)
      inLimits = met.filter(_.ratingOption.forall(run.criteria.admitsDailyElo)).map(_.playerId)
      players <- playersOnRecord(inLimits)
      _       <- ZIO.logInfo(s"The club's finished matches gave ${players.size} opponents to consider")
    } yield SourceDraw(PlayerSource(CandidateSource.FinishedMatchOpponent, players), nextOption = None)
}
