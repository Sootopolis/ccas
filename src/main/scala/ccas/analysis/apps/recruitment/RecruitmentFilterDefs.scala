package ccas.analysis.apps.recruitment

import java.time.Instant
import java.time.temporal.ChronoUnit

import zio.{IO, Promise, RIO, Task, UIO, URIO, ZIO}

import RecruitmentStatsHelpers.*

import ccas.analysis.apps.{withClubSlugRenameRecovery, withPlayerRenameRecovery, UsernameRenameResolver}
import ccas.analysis.apps.clubdata.ClubAdminResolver
import ccas.analysis.apps.clubdata.ClubAdminResolver.AdminResolution
import ccas.analysis.tables.*
import ccas.analysis.tables.PlayerRecruitmentCache.StatsWindowDays
import ccas.analysis.tables.RejectionReason.*
import ccas.api.club.ApiClub
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubSlug, PlayerId, Username}
import ccas.api.player.*
import ccas.utils.ProgressDisplay
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

private[recruitment] object RecruitmentFilterDefs {

  // --- Shared helpers ---

  private def requireApiPlayer(env: FilterEnv): IO[NoSuchElementException, ApiPlayer] =
    ZIO.fromOption(env.candidate.apiPlayerOption)
      .orElseFail(new NoSuchElementException("apiPlayer not set — FetchAndCheckPlayer must run first"))

  /** Fetches under the candidate's handle, recovering a rename on 404. Returns the result with the handle that
    * answered, for the filter to write back into the candidate.
    */
  private def fetchRecovering[A](env: FilterEnv, playerId: PlayerId)(
    fetch: Username => RIO[PostgresClient, A]
  ): RIO[PostgresClient, (Username, A)] = {
    def fetchUnder(username: Username): RIO[PostgresClient, (Username, A)] = fetch(username).map((username, _))
    fetchUnder(env.candidate.username)
      .withPlayerRenameRecovery(env.run.client, env.candidate.username, playerId)(fetchUnder)
  }

  // A fresh row keeps its older date, which undersells a figure written now but never oversells one; a stale row is
  // restarted, so its unusable figures cannot take the new date (#429).
  private def writeFigures(
    env: FilterEnv,
    playerId: PlayerId
  )(update: PlayerRecruitmentCache => PlayerRecruitmentCache): PlayerRecruitmentCache = {
    val now = env.run.now
    val base = env.candidate.cacheOption.fold(PlayerRecruitmentCache.empty(playerId, now)) { cache =>
      if (figuresFresh(cache, now)) cache else cache.restartAt(now)
    }
    update(base)
  }

  // Judges the row [[writeFigures]] returned, so the figure a filter rejects on is the one the cache keeps (#477).
  private def judgeLive(
    env: FilterEnv,
    source: FigureSource,
    written: PlayerRecruitmentCache
  ): Option[RejectionReason] =
    FigureCriterion.firstLive(source, FigureCheck(written, env.run.criteria, env.run.now))

  // --- Filter implementations ---

  object FetchAndCheckPlayer extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      env.candidate.listedIdOption.fold(profileByName(env).asSome)(profileById(env, _)).flatMap {
        case Some(apiPlayer) => checkProfile(env, apiPlayer)
        case None            => ZIO.succeed(FilterResult(Some(NameNotFound), env.candidate))
      }

    /** No rename recovery: with no player id, it could only guess the candidate is the name's former holder, and Chess.com
      * lists them under their current name next run (#634).
      */
    private def profileByName(env: FilterEnv): Task[ApiPlayer] =
      env.run.client.getUncached[ApiPlayer](ApiPlayer.getUrl(env.candidate.username))

    /** The profile of the player our rows list, found by their id if the name is reported missing or answers for someone
      * else. `None` once no name leads to them: our rows would offer the same name on every run (#719). A search that
      * cannot tell fails, which stores no row, so the log is all that says why they are still held over (#721).
      */
    private def profileById(env: FilterEnv, playerId: PlayerId): RIO[PostgresClient, Option[ApiPlayer]] = {
      val client   = env.run.client
      val listedAs = env.candidate.username
      client.getUncachedOptional[ApiPlayer](ApiPlayer.getUrl(listedAs)).map(_.filter(_.playerId == playerId)).flatMap {
        case Some(apiPlayer) => ZIO.some(apiPlayer)
        case None =>
          UsernameRenameResolver.resolveAndReconcile(client, listedAs, playerId).tapBoth(
            error =>
              ZIO.logWarning(s"  Could not check player $playerId, last known as $listedAs: ${error.safeMessage}"),
            {
              case Some(apiPlayer) => ZIO.logInfo(s"  Rename recovered: $listedAs → ${apiPlayer.username}")
              case None            => ZIO.logInfo(s"  No name found for player $playerId, last known as $listedAs")
            }
          )
      }
    }

    // The Player write is RecruitmentPersistence's, by `isNewPlayer`.
    private def checkProfile(env: FilterEnv, apiPlayer: ApiPlayer): RIO[PostgresClient, FilterResult] =
      for {
        existingPlayerOption <- Player.selectId(apiPlayer.playerId)

        // Load existing cache
        cached <- PlayerRecruitmentCache.selectId(apiPlayer.playerId)
      } yield {
        val statusCat = apiPlayer.status.category
        val criteria  = env.run.criteria
        val now       = env.run.now
        val updatedCtx = env.candidate.copy(
          username = apiPlayer.username,
          apiPlayerOption = Some(apiPlayer),
          isNewPlayer = existingPlayerOption.isEmpty,
          cacheOption = cached
        )
        val registeredTooRecently = criteria.minDaysSinceRegistration.exists { days =>
          ChronoUnit.DAYS.between(Instant.ofEpochSecond(apiPlayer.joined), now) < days
        }
        // A `def`: reading the country can fail, so only a player the checks before it passed reaches it.
        def wrongNationality = criteria.nationalityCountries.nonEmpty && {
          // Compared as text: a code Chess.com has added since `CountryCode` was written is not listed, and no failure.
          val countryCode = apiPlayer.country.path.segments.last
          val listed      = criteria.nationalityCountries.exists(_.value == countryCode)
          criteria.nationalityExclude == listed
        }
        val rejectionOption =
          if (statusCat != PlayerStatusCategory.Active) Some(AccountNotActive)
          else if (registeredTooRecently) Some(MinDaysSinceRegistration)
          else Option.when(wrongNationality)(Nationality)
        FilterResult(rejectionOption, updatedCtx)
      }
  }

  object CheckInvitedTooRecently extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      for {
        apiPlayer    <- requireApiPlayer(env)
        recentInvite <- RecruitmentCandidate.selectLatestInvitedByClub(apiPlayer.playerId, env.run.clubId)
      } yield {
        val invitedRecently = env.run.criteria.daysSinceLastInvited.exists { days =>
          recentInvite.exists(c => ChronoUnit.DAYS.between(c.evaluatedAt, env.run.now) < days)
        }
        FilterResult(Option.when(invitedRecently)(DaysSinceLastInvited), env.candidate)
      }
  }

  object CheckBlacklist extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      for {
        apiPlayer   <- requireApiPlayer(env)
        blacklisted <- RecruitmentBlacklist.isBlacklisted(env.run.clubId, apiPlayer.playerId, env.run.now)
      } yield FilterResult(Option.when(blacklisted)(Blacklisted), env.candidate)
  }

  object CheckAdminOfSizableClub extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      requireApiPlayer(env).map { apiPlayer =>
        val admin = env.run.adminExcludedPlayerIds.contains(apiPlayer.playerId)
        FilterResult(Option.when(admin)(AdminOfSizableClub), env.candidate)
      }
  }

  object CheckFormerMember extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      requireApiPlayer(env).map { apiPlayer =>
        val formerMember = env.run.formerMemberIds.contains(apiPlayer.playerId)
        FilterResult(Option.when(formerMember)(FormerMember), env.candidate)
      }
  }

  object CheckCacheCriteria extends RecruitmentFilter {
    override val rejectedAs: CandidateOutcome = CandidateOutcome.RejectedFromCache

    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      ZIO.succeed {
        val rejectionOption = env.candidate.cacheOption.flatMap { cache =>
          FigureCriterion.firstFromCache(FigureCheck(cache, env.run.criteria, env.run.now))
        }
        FilterResult(rejectionOption, env.candidate)
      }
  }

  object CheckOpponentMatch extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] = {
      def fetch(uname: Username): RIO[PostgresClient, ApiPlayerMatches] =
        env.run.client.getUncached[ApiPlayerMatches](ApiPlayerMatches.getUrl(uname))
      for {
        apiPlayer                 <- requireApiPlayer(env)
        (username, playerMatches) <- fetchRecovering(env, apiPlayer.playerId)(fetch)
      } yield {
        val registeredIds = playerMatches.registered.map(_.`@id`).toSet ++
          playerMatches.inProgress.map(_.`@id`).toSet
        FilterResult(
          rejectionOption = Option.when(registeredIds.exists(env.run.clubMatchIds.contains))(InClubMatch),
          candidate = env.candidate.copy(username = username, playerMatchesOption = Some(playerMatches))
        )
      }
    }
  }

  object CheckClubs extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] = {
      def fetch(uname: Username): RIO[PostgresClient, ApiPlayerClubs] =
        env.run.client.getUncached[ApiPlayerClubs](ApiPlayerClubs.getUrl(uname))
      for {
        apiPlayer               <- requireApiPlayer(env)
        (username, playerClubs) <- fetchRecovering(env, apiPlayer.playerId)(fetch)
        clubNames = playerClubs.clubs.map(_.clubName).toSet
      } yield {
        val updatedCache = writeFigures(env, apiPlayer.playerId)(_.copy(clubCount = Some(playerClubs.clubs.size)))
        val rejectionOption = judgeLive(env, FigureSource.Clubs, updatedCache)
          .orElse(Option.when(env.run.excludedSlugs.exists(clubNames.contains))(ExcludeClubs))
        FilterResult(
          rejectionOption = rejectionOption,
          candidate = env.candidate.copy(
            username = username,
            cacheOption = Some(updatedCache),
            playerClubsOption = Some(playerClubs)
          )
        )
      }
    }
  }

  /** Late-confirm pass for the `avoidAdminMinClubSize` criterion. The early [[CheckAdminOfSizableClub]] only sees clubs
    * already crawled into our DB; this filter walks the candidate's actual club list (fetched by [[CheckClubs]]) and
    * for any club we lack admin data on, fetches `ApiClub` on demand, persists `club` + `club_admin` rows via
    * [[ClubAdminResolver.resolveAndPersistAdmins]], and rejects the candidate if they're an admin of a sizable, active,
    * non-over-administered club, counting, unstored, the only former holder of a listed name reported missing (#637).
    *
    * A club fetched once is remembered in `runCtx.fetchedAdminClubs`, and every later candidate in it is checked
    * against the list fetched, since the admins stored from it may be partial or missing, or not stored yet (#607);
    * candidates checked at once may each fetch it.
    * Slugs whose `ApiClub.get` fails (e.g. a Chess.com internal-error 404) are recorded in `runCtx.failedAdminSlugs`
    * and skipped for the rest of the run, unless another candidate's fetch of one succeeds; a network outage fails the
    * candidate's evaluation instead, and so the run. A later run reads a partial stored set as the club's admins until
    * ClubData's sweep, which retries the club, stores the rest.
    */
  object CheckAdminOfDiscoveredClub extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      for {
        apiPlayer <- requireApiPlayer(env)
        playerClubs <- ZIO.fromOption(env.candidate.playerClubsOption)
          .orElseFail(
            new NoSuchElementException("playerClubs not set — CheckClubs must run before CheckAdminOfDiscoveredClub")
          )
        min <- ZIO.fromOption(env.run.criteria.avoidAdminMinClubSize)
          .orElseFail(
            new IllegalStateException("CheckAdminOfDiscoveredClub should only run when avoidAdminMinClubSize is set")
          )
        cutoff = env.run.now.minus(ClubAdmin.MaxInactivity)
        // foldLeft short-circuits via the boolean accumulator: once rejected, no further API work.
        rejected <- ZIO.foldLeft(playerClubs.clubs)(false) { (rejected, playerClub) =>
          if (rejected) ZIO.succeed(true)
          else evaluateClub(env.run, playerClub.clubName, Candidate(apiPlayer, env.candidate.username), min, cutoff)
        }
      } yield FilterResult(Option.when(rejected)(AdminOfDiscoveredClub), env.candidate)

    private def evaluateClub(
      run: RunContext,
      slug: ClubSlug,
      candidate: Candidate,
      min: Int,
      cutoff: Instant
    ): RIO[PostgresClient, Boolean] =
      for {
        failed <- run.failedAdminSlugs.get.map(_.contains(slug))
        // A slug whose fetch failed is not read: it held no admins when fetched, or they would have been checked.
        existingClubOption <-
          if (failed) { ZIO.none }
          else { ClubName.selectCurrentHolder(slug) }
        storedAdmins <- existingClubOption.fold(ZIO.succeed(Set.empty[PlayerId])) { c =>
          ClubAdmin.selectPlayerIdsByClub(c.clubId)
        }
        // Read after the stored admins: a check remembers a club's list, by its id too, before storing any of its
        // admins, so admins this run stored are never read without the list they came from (#607).
        fetchedOption <- run.fetchedAdminClubs.get.map(_.find(slug, existingClubOption.map(_.clubId)))
        rejected <- fetchedOption match {
          // Admins stored under the slug count too: once the club fetched is stored, any held under it are its own.
          case Some(fetched) => fetched.rejects(candidate, storedAdmins, slug)
          case None =>
            if (failed) ZIO.succeed(false)
            else {
              (existingClubOption, storedAdmins.nonEmpty) match {
                case (Some(club), true) => ZIO.succeed(isStoredAdmin(club, storedAdmins, candidate, min, cutoff))
                case _                  => fetchEvaluatePersist(run, slug, existingClubOption, candidate, min, cutoff)
              }
            }
        }
      } yield rejected

    /** Whether the candidate is an admin of a club that passes the gate, by the admins stored for it by an earlier run
      * or another job: the early prune at run start read those stored before the run, but the gate is applied again to
      * the stored data, without an API call.
      */
    private def isStoredAdmin(
      club: Club,
      storedAdmins: Set[PlayerId],
      candidate: Candidate,
      min: Int,
      cutoff: Instant
    ): Boolean = {
      val gateOk = passesGate(club.membersCount.getOrElse(0), storedAdmins.size, club.latestMatchAt, min, cutoff)
      gateOk && storedAdmins.contains(candidate.profile.playerId)
    }

    private def fetchEvaluatePersist(
      run: RunContext,
      slug: ClubSlug,
      existingClubOption: Option[Club],
      candidate: Candidate,
      min: Int,
      cutoff: Instant
    ): RIO[PostgresClient, Boolean] =
      // With no club holding the slug now, the resolver can derive a hint only from a club that held it before
      // (`deriveHint`). Every tier needs one, so for a slug never seen the wrap is a no-op until a later run has
      // persisted it.
      ApiClub.get(run.client, slug)
        .withClubSlugRenameRecovery(client = run.client, stale = slug, clubIdHint = existingClubOption.map(_.clubId)) {
          fresh =>
            ApiClub.get(run.client, fresh)
        }
        .foldZIO(
          error =>
            run.failedAdminSlugs.update(_ + slug) *>
              ZIO.logInfo(s"Admin late-check failed for $slug: ${error.safeMessage}").as(false),
          apiClub => storeAndCheck(run, slug, existingClubOption, apiClub, candidate, min, cutoff)
        )

    /** Gates the club fetched, as we hold it, remembers its list for the run, stores the club, and its admins if it
      * passes the gate, then checks the candidate against them. A failure to store leaves the check to the candidate's
      * name on the list.
      */
    private def storeAndCheck(
      run: RunContext,
      slug: ClubSlug,
      existingClubOption: Option[Club],
      apiClub: ApiClub,
      candidate: Candidate,
      min: Int,
      cutoff: Instant
    ): RIO[PostgresClient, Boolean] = {
      // The slug's holder holds no admins, or they would have been checked, but a rename, or the slug passing to
      // another club, can fetch a club we hold under another name.
      val heldAsFetched = existingClubOption.exists(_.clubId == apiClub.clubId)
      for {
        heldClubOption <-
          if (heldAsFetched) { ZIO.succeed(existingClubOption) }
          else { Club.selectId(apiClub.clubId) }
        heldAdmins <-
          if (heldAsFetched) { ZIO.succeed(Set.empty[PlayerId]) }
          else { ClubAdmin.selectPlayerIdsByClub(apiClub.clubId) }
        // Activity goes by our latest_match_at, not apiClub.lastActivity, which active clubs can report years old.
        qualifies = passesGate(
          apiClub.membersCount,
          apiClub.admin.size,
          heldClubOption.flatMap(_.latestMatchAt),
          min,
          cutoff
        )
        resolved <- Promise.make[Nothing, Option[AdminResolution]]
        fetched = FetchedAdminClub(qualifies, apiClub.adminUsernames, resolved)
        // Remembered, under the slug asked for and by its id, before any of its admins are stored, as `evaluateClub`
        // relies on. A check made meanwhile waits for the store's outcome, an outage's too.
        _ <- (run.fetchedAdminClubs.update(_.updated(slug, apiClub.clubId, fetched)) *>
          storeAdmins(run, slug, apiClub, candidate, heldAdmins, qualifies)).onExit(resolved.done)
        rejected <- fetched.rejects(candidate, Set.empty, slug)
      } yield rejected
    }

    /** Stores the club, and its admins if it passes the gate: how its admins resolved, none if the store failed. */
    private def storeAdmins(
      run: RunContext,
      slug: ClubSlug,
      apiClub: ApiClub,
      candidate: Candidate,
      heldAdmins: Set[PlayerId],
      qualifies: Boolean
    ): URIO[PostgresClient, Option[AdminResolution]] =
      // The Club row is stored either way: value for future runs and for ClubDataApp's slug index.
      if (!qualifies) { storeLogged(slug, Club.upsert(Club.fromApi(apiClub))).as(None) }
      else {
        // Handing in the candidate's profile saves fetching it again.
        val resolve = ClubAdminResolver.resolveAndPersistAdmins(
          client = run.client,
          clubId = apiClub.clubId,
          adminUsernames = apiClub.adminUsernames,
          existingAdminIds = heldAdmins,
          profileOption = candidate.currentProfileOption
        )
        storeLogged(slug, Club.upsert(Club.fromApi(apiClub)) *> ProgressDisplay.forClub(ClubSlug.unwrap(slug))(resolve))
      }

    /** `store`'s result, or `None` once a failure to store is logged, a database's that stays down included. A
      * Chess.com outage is a defect, and still stops the run.
      */
    private def storeLogged[A](slug: ClubSlug, store: RIO[PostgresClient, A]): URIO[PostgresClient, Option[A]] =
      store.asSome.catchAll { error =>
        ZIO.logInfo(s"Admin late-check could not store $slug: ${error.safeMessage}").as(None)
      }

    /** A candidate's profile, and the name they answer to now: a filter after the profile's may have recovered a
      * rename.
      */
    final case class Candidate(profile: ApiPlayer, currentName: Username) {

      /** The profile, unless a rename recovered since makes it stale: reconciling it would undo the rename. */
      def currentProfileOption: Option[ApiPlayer] = Option.when(profile.username == currentName)(profile)
    }

    /** A club as this run's late check fetched it: whether it passes the gate, the admins it lists, and how the check
      * that fetched it resolved them, once it has stored them.
      */
    final case class FetchedAdminClub(
      qualifies: Boolean,
      adminUsernames: Set[Username],
      resolved: Promise[Nothing, Option[AdminResolution]]
    ) {

      /** Whether the candidate is an admin of this club and it passes the gate: by their current name on its list, or by
        * id among `storedAdmins` and the admins the list resolved to, waited for while they are stored. The name alone
        * settles it, so a failed look-up of the candidate cannot let an admin through (#593). So does being the only
        * former holder of a listed name reported missing, though not stored: a list can name an admin's old name for a
        * while after a rename (#637).
        * `slug` is the club's name in the candidate's club list.
        */
      def rejects(candidate: Candidate, storedAdmins: Set[PlayerId], slug: ClubSlug): UIO[Boolean] = {
        val playerId = candidate.profile.playerId
        if (!qualifies) { ZIO.succeed(false) }
        else if (adminUsernames.contains(candidate.currentName) || storedAdmins.contains(playerId)) {
          ZIO.succeed(true)
        } else {
          resolved.await.flatMap { resolutionOption =>
            val onRecord = resolutionOption.exists(_.onRecord.contains(playerId))
            val guessed  = !onRecord && resolutionOption.exists(_.formerHolders.contains(playerId))
            val logGuess = ZIO.logInfo(
              s"${candidate.currentName} counts as an admin of $slug: its list names a name they left, " +
                "which Chess.com reports missing"
            )
            ZIO.whenDiscard(guessed)(logGuess).as(onRecord || guessed)
          }
        }
      }
    }

    /** The clubs this run's late check has fetched, under the slug it asked for, and by id, which finds one whatever
      * name we hold it under (ADR 0016).
      */
    final case class FetchedAdminClubs(
      bySlug: Map[ClubSlug, FetchedAdminClub],
      byId: Map[ClubId, FetchedAdminClub]
    ) {
      def updated(slug: ClubSlug, clubId: ClubId, fetched: FetchedAdminClub): FetchedAdminClubs =
        FetchedAdminClubs(bySlug.updated(slug, fetched), byId.updated(clubId, fetched))

      /** The club fetched under `slug`, or else the one we hold under it, `holderIdOption`: the name's owner on
        * Chess.com, as far as this run has seen, before ours.
        */
      def find(slug: ClubSlug, holderIdOption: Option[ClubId]): Option[FetchedAdminClub] =
        bySlug.get(slug).orElse(holderIdOption.flatMap(byId.get))
    }

    object FetchedAdminClubs {
      val empty: FetchedAdminClubs = FetchedAdminClubs(Map.empty, Map.empty)
    }

    /** Mirrors the SQL gate from `ClubAdmin.selectPlayerIdsForSizableClubs` so the in-filter check stays consistent
      * with the run-start early prune: a club qualifies when it has at least `min` members, was active within
      * `MaxInactivity` (NULL `latestMatchAt` is treated as active, as there), and
      * isn't over-administered.
      */
    private def passesGate(
      membersCount: Int,
      adminCount: Int,
      latestMatchAt: Option[Instant],
      min: Int,
      cutoff: Instant
    ): Boolean = {
      val sizable      = membersCount >= min
      val active       = latestMatchAt.forall(_.isAfter(cutoff))
      val adminRatioOk = membersCount > 0 && adminCount.toDouble / membersCount < ClubAdmin.MaxAdminRatio
      sizable && active && adminRatioOk
    }
  }

  /** Judges what the daily stats settle, so that a candidate they rule out has no archive read (#718). */
  object CheckDailyStats extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] = {
      def fetch(uname: Username): RIO[PostgresClient, ApiPlayerStats] =
        env.run.client.getUncached[ApiPlayerStats](ApiPlayerStats.getUrl(uname))
      for {
        apiPlayer               <- requireApiPlayer(env)
        (username, playerStats) <- fetchRecovering(env, apiPlayer.playerId)(fetch)
        candidate = env.candidate.copy(username = username)
      } yield playerStats.chessDaily match {
        case None             => FilterResult(Some(NoDailyStats), candidate)
        case Some(dailyStats) => judgeStats(env.copy(candidate = candidate), apiPlayer.playerId, dailyStats)
      }
    }

    private def judgeStats(
      env: FilterEnv,
      playerId: PlayerId,
      dailyStats: ApiPlayerStats.ApiPlayerDailyStats
    ): FilterResult = {
      val record    = dailyStats.record
      val slowMoves = env.run.criteria.dailyMaxHoursPerMove.exists(hours => record.timePerMove > hours * 3600)
      val updatedCache = writeFigures(env, playerId) {
        _.copy(
          dailyElo = Some(dailyStats.last.rating),
          dailyTimeoutPct = Some(record.timeoutPercent),
          dailyScoreRate = Some(record.scoreRate)
        )
      }
      val rejectionOption = judgeLive(env, FigureSource.DailyStats, updatedCache)
        .orElse(Option.when(slowMoves)(DailyMaxHoursPerMove))
      FilterResult(rejectionOption, env.candidate.copy(cacheOption = Some(updatedCache)))
    }
  }

  object CheckDailyArchives extends RecruitmentFilter {

    /** Whether a limit is set that only the archives can judge. A timeout limit of 0 is one even for a player whose rate
      * is 0: the rate leaves out the casual, chess960 and unmoved games the limit counts (#476). A minimum of 0 games is
      * not, as it rejects nobody.
      */
    def neededFor(criteria: RecruitmentCriteria): Boolean =
      criteria.dailyMinGamesFinished.exists(_ > 0) || criteria.dailyMaxTimeoutPercent.contains(0.0)

    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] = {
      val now = env.run.now
      for {
        apiPlayer            <- requireApiPlayer(env)
        (username, archives) <- recentArchives(env.run.client, env.candidate.username, apiPlayer.playerId, now)
      } yield {
        val cutoff = now.minus(StatsWindowDays, ChronoUnit.DAYS)
        val updatedCache = writeFigures(env, apiPlayer.playerId) { cache =>
          cache.copy(
            // Every daily game in the archives, on purpose (#476), never Chess.com's all-time record count.
            dailyGamesFinished = Some(archives.flatMap(_.playedDailyGames(cutoff)).size),
            lastDailyTimeoutAt =
              mergeOptionalInstants(extractLastDailyTimeout(archives, username), cache.lastDailyTimeoutAt)
          )
        }
        val candidate = env.candidate.copy(
          username = username,
          cacheOption = Some(updatedCache),
          recentArchivesOption = Some(archives)
        )
        FilterResult(judgeLive(env, FigureSource.DailyArchives, updatedCache), candidate)
      }
    }
  }

  object CheckOngoingGames extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] = {
      def fetch(uname: Username): RIO[PostgresClient, ApiPlayerGamesCurrent] =
        env.run.client.getUncached[ApiPlayerGamesCurrent](ApiPlayerGamesCurrent.getUrl(uname))
      for {
        apiPlayer                <- requireApiPlayer(env)
        (username, currentGames) <- fetchRecovering(env, apiPlayer.playerId)(fetch)
      } yield {
        val ongoingGames       = currentGames.games.size
        val ongoingTeamMatches = currentGames.games.count(_.`match`.isDefined)
        val updatedCache = writeFigures(env, apiPlayer.playerId)(
          _.copy(ongoingGames = Some(ongoingGames), ongoingTeamMatches = Some(ongoingTeamMatches))
        )
        val rejectionOption = judgeLive(env, FigureSource.OngoingGames, updatedCache)
        FilterResult(rejectionOption, env.candidate.copy(username = username, cacheOption = Some(updatedCache)))
      }
    }
  }

  object CheckTmStats extends RecruitmentFilter {
    def apply(env: FilterEnv): RIO[PostgresClient, FilterResult] =
      for {
        apiPlayer <- requireApiPlayer(env)
        tmStats <- fetchTmStats(
          client = env.run.client,
          username = env.candidate.username,
          playerIdHint = apiPlayer.playerId,
          criteria = env.run.criteria,
          now = env.run.now,
          recentArchivesOption = env.candidate.recentArchivesOption
        )
        _ <- env.run.discoveredOpponents.update(_ ++ tmStats.opponentUsernames)
      } yield {
        val updatedCache = writeFigures(env, apiPlayer.playerId) { cache =>
          cache.copy(
            tmGamesFinished90d = Some(tmStats.gamesFinished),
            tmTimeoutPct90d = tmStats.timeoutPct,
            lastTmTimeoutAt = mergeOptionalInstants(tmStats.lastTimeoutAt, cache.lastTmTimeoutAt)
          )
        }
        val candidate = env.candidate.copy(username = tmStats.username, cacheOption = Some(updatedCache))
        FilterResult(judgeLive(env, FigureSource.TmStats, updatedCache), candidate)
      }
  }
}
