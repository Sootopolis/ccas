package ccas.analysis.apps.recruitment

import java.time.{Duration, Instant}

import zio.{durationInt, RIO, ZIO, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.analysis.tables.CandidateSource.*
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.enums.PlayerStatusCategory
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, Elo, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.BodyStore
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}

/** Where a run's candidates come from, in what order, and whom it passes over without a request (ADR 0041). */
object TestRecruitmentSources extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentSources")(
    suiteStartingPlayers,
    suiteRuledOut,
    testFinishedMatchOrderKept,
    suiteStoredSource
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_sources", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // --- Fixtures ---

  private val sourceSlug = ClubSlug("sources-source")

  /** Stats inside and outside `bandCriteria`'s band, by which `CheckDailyStats` passes or rejects a candidate. */
  private val statsInBand  = apiPlayerStatsJson(dailyElo = 1700)
  private val statsOutside = apiPlayerStatsJson(dailyElo = 1200)

  /** A player whose stored figures show them rated `elo` and, unless told otherwise, active in team matches. */
  private def seedRated(playerId: PlayerId, name: String, elo: Int, tmGames: Int = 5): RIO[PostgresClient, Unit] =
    seedNamed(playerId, name) *> PlayerRecruitmentCache.upsert(
      PlayerRecruitmentCache.empty(playerId, Times.t0)
        .copy(dailyElo = Some(Elo(elo.toShort)), ongoingTeamMatches = Some(0), tmGamesFinished90d = Some(tmGames))
    ).unit

  /** `username`'s archives, holding a recent team-match game against each of `opponents`, rated as given. */
  private def playedAgainst(username: String, opponents: (String, Int)*): Map[String, String] =
    playedHoursAgo(9, username, opponents*)

  private def playedHoursAgo(hours: Int, username: String, opponents: (String, Int)*): Map[String, String] = {
    val games = opponents.toList.map { (opponent, rating) =>
      archiveGameJson(
        white = username,
        black = opponent,
        blackRating = rating,
        endTime = Instant.now().minus(Duration.ofHours(hours)).getEpochSecond,
        matchUrl = Some("https://api.chess.com/pub/match/12345")
      )
    }
    archivesInWindow(username, Instant.now(), archiveJson(games))
  }

  private def candidate(playerId: PlayerId, name: String, stats: String): Map[String, String] =
    Map(s"player/$name" -> apiPlayerJson(playerId.value, name), s"player/$name/stats" -> stats)

  private def clubResponses(sourceMembers: String*): Map[String, String] = Map(
    s"club/$clubSlug"           -> apiClubJson(clubId.value, clubSlug.value),
    s"club/$clubSlug/members"   -> apiClubMembersJson(Nil),
    s"club/$sourceSlug"         -> apiClubJson(ClubId(801).value, sourceSlug.value),
    s"club/$sourceSlug/members" -> apiClubMembersJson(sourceMembers.toList.map(_ -> Times.t0.getEpochSecond))
  )

  private def blacklist(playerId: PlayerId): RIO[PostgresClient, Unit] =
    RecruitmentBlacklist.upsert(RecruitmentBlacklist(clubId, playerId, Times.t0, None, None)).unit

  // --- Starting players ---

  private def suiteStartingPlayers = suite("starting players")(
    testStartingPlayersNearestTheBandFirst,
    testDrawsUntilTarget,
    testTwoFruitlessSetsEndTheDrawing,
    testLaterGameJudges,
    testAbandonedNotOfferedAgain,
    testAbandonedClubMembersStillMet,
    testUnreadPlayersCounted
  )

  private def testStartingPlayersNearestTheBandFirst =
    test("starting players come from the band first, then nearest to it") {
      def id(n: Int) = PlayerId(2000L + n)
      // By position: three in the band, both its ends included, then 50, 100 and 700 away.
      val elos = List(1500, 1700, 1900, 1950, 1400, 2600)
      for {
        _       <- seedDb
        _       <- ZIO.foreachDiscard(elos.zipWithIndex)((elo, n) => seedRated(id(n), s"starter-$n", elo))
        _       <- seedRated(id(9), "not-active", elo = 1700, tmGames = 0)
        both    <- PlayerRecruitmentCache.selectTmActiveByElo(Some(Elo(1500)), Some(Elo(1900)))
        minOnly <- PlayerRecruitmentCache.selectTmActiveByElo(Some(Elo(1500)), None)
        neither <- PlayerRecruitmentCache.selectTmActiveByElo(None, None)
      } yield assertTrue(
        both.take(3).toSet == Set(id(0), id(1), id(2)),
        both.drop(3) == List(id(3), id(4), id(5)),
        minOnly.size == 6,
        minOnly.last == id(4),
        neither.toSet == both.toSet
      )
    }

  private def testDrawsUntilTarget =
    test("a run draws more starting players until it meets its target") {
      // Each starting player leads to one opponent who passes, so a set of 20 gives 20 finds.
      val starters = (0 until 45).toList
      val responses = clubResponses() ++ starters.flatMap { n =>
        playedAgainst(s"drawn-$n", s"drawn-opponent-$n" -> 1700) ++
          candidate(PlayerId(2200L + n), s"drawn-opponent-$n", statsInBand)
      }
      for {
        _               <- seedDb
        _               <- seedCriteria(bandCriteria)
        _               <- ZIO.foreachDiscard(starters)(n => seedRated(PlayerId(2100L + n), s"drawn-$n", elo = 1700))
        (client, asked) <- recordingClient(responses)
        run             <- runRecruit(client, target = Some(30), explore = true)
        evaluated       <- asked.get
      } yield assertTrue(run.candidatesFound == 30, evaluated.size == 40, evaluated.distinct.size == 40)
    }

  private def testTwoFruitlessSetsEndTheDrawing =
    test("two sets of starting players in a row with no find end the drawing") {
      // Five sets of 20, each further from the band than the last. Only the first player of each has games, against an
      // opponent who passes in the second set alone: the set without a find before it must not count towards the two.
      val sets = List("a", "b", "c", "d", "e")
      val seeds = sets.zipWithIndex.flatMap { (set, index) =>
        (0 until 20).map(n => (PlayerId(2300L + index * 20 + n), s"set-$set-$n", 1500 - index * 100))
      }
      val responses = clubResponses() ++ sets.zipWithIndex.flatMap { (set, index) =>
        playedAgainst(s"set-$set-0", s"set-$set-opponent" -> 1700) ++
          candidate(PlayerId(2450L + index), s"set-$set-opponent", if (set == "b") statsInBand else statsOutside)
      }
      for {
        _               <- seedDb
        _               <- seedCriteria(bandCriteria)
        _               <- ZIO.foreachDiscard(seeds)((id, name, elo) => seedRated(id, name, elo))
        (client, asked) <- recordingClient(responses)
        _               <- runRecruit(client, target = Some(30), explore = true)
        evaluated       <- asked.get
        logged          <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        evaluated == List("set-a-opponent", "set-b-opponent", "set-c-opponent", "set-d-opponent"),
        logged.contains("Drawing no more starting players: the last 2 sets led to no find")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  private def testLaterGameJudges =
    test("an opponent two starting players met is judged by the later game") {
      val responses = clubResponses() ++
        playedHoursAgo(30, "met-earlier", "left-the-band" -> 1890, "joined-the-band" -> 1950) ++
        playedHoursAgo(9, "met-later", "left-the-band" -> 1950, "joined-the-band" -> 1890) ++
        candidate(PlayerId(2995), "joined-the-band", statsInBand)
      for {
        _               <- seedDb
        _               <- seedCriteria(bandCriteria)
        _               <- seedRated(PlayerId(2993), "met-earlier", elo = 1700)
        _               <- seedRated(PlayerId(2994), "met-later", elo = 1700)
        (client, asked) <- recordingClient(responses)
        _               <- runRecruit(client, target = Some(30), explore = true)
        evaluated       <- asked.get
      } yield assertTrue(evaluated == List("joined-the-band"))
    }

  private def testAbandonedNotOfferedAgain =
    test("whoever is left in a source abandoned as grim is not offered again by the next set of starting players") {
      // The first set of 20 meets 140 opponents who fail, so its source is abandoned at 128: the first whole chunk of 32
      // to pass 100 rejections. The next set has met the same 140, and one player who passes.
      val failing = (0 until 140).toList.map(n => PlayerId(2800L + n) -> s"grim-opponent-$n")
      val met     = failing.map((_, name) => name -> 1700)
      val responses = clubResponses() ++
        failing.flatMap((id, name) => candidate(id, name, statsOutside)) ++
        candidate(PlayerId(2950), "grim-passes", statsInBand) ++
        playedAgainst("grim-starter-0", met*) ++
        playedAgainst("grim-next-set", ("grim-passes" -> 1700) :: met*)
      for {
        _ <- seedDb
        _ <- seedCriteria(bandCriteria)
        _ <- ZIO.foreachDiscard((0 until 20).toList) { n =>
          seedRated(PlayerId(2960L + n), s"grim-starter-$n", elo = 1700)
        }
        _               <- seedRated(PlayerId(2980), "grim-next-set", elo = 1400)
        (client, asked) <- recordingClient(responses)
        run             <- runRecruit(client, target = Some(30), explore = true)
        evaluated       <- asked.get
      } yield assertTrue(run.candidatesFound == 1, evaluated.size == 129, evaluated.last == "grim-passes")
    }

  private def testAbandonedClubMembersStillMet =
    test("a member left in a source club abandoned as grim is still evaluated when a starting player has met them") {
      // Chunks of 32 in roster order: the first four give the 100 rejections, so the last member is never reached.
      val failing = (0 until 128).toList.map(n => PlayerId(2800L + n) -> s"grim-member-$n")
      val responses = clubResponses(failing.map(_._2) :+ "grim-last-member"*) ++
        failing.flatMap((id, name) => candidate(id, name, statsOutside)) ++
        candidate(PlayerId(2950), "grim-last-member", statsInBand) ++
        playedAgainst("met-last-member", "grim-last-member" -> 1700)
      for {
        _               <- seedDb
        _               <- seedCriteria(bandCriteria)
        _               <- seedRated(PlayerId(2981), "met-last-member", elo = 1700)
        (client, asked) <- recordingClient(responses)
        run             <- runRecruit(client, target = Some(30), explore = true, sourceClubs = List(sourceSlug))
        evaluated       <- asked.get
        rows            <- RecruitmentCandidate.selectByRun(run.runId)
      } yield assertTrue(
        evaluated.size == 129,
        evaluated.last == "grim-last-member",
        rows.find(_.playerId == PlayerId(2950)).flatMap(_.source).contains(StartingPlayerOpponent)
      )
    }

  private def testUnreadPlayersCounted =
    test("starting players whose games cannot be read are counted in the log, and the others still give opponents") {
      for {
        _ <- seedDb
        _ <- seedCriteria(bandCriteria)
        _ <- seedRated(PlayerId(2990), "unread-starter", elo = 1700)
        _ <- seedRated(PlayerId(2991), "read-starter", elo = 1700)
        (client, asked) <- recordingClient(
          clubResponses() ++ archivesInWindow("unread-starter", Instant.now(), "not an archive") ++
            playedAgainst("read-starter", "read-opponent" -> 1700) ++
            candidate(PlayerId(2992), "read-opponent", statsInBand)
        )
        _         <- runRecruit(client, target = Some(30), explore = true)
        evaluated <- asked.get
        logged    <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        evaluated.contains("read-opponent"),
        logged.contains("The games of 1 starting players gave 1 opponents to consider; 1 more could not be read")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  // --- Ruled out on record ---

  private def suiteRuledOut = suite("players ruled out on record")(
    testRuledOutCostsNoRequest,
    testAllRuledOutEndsTheRun,
    testHeldOverIsSettled,
    testHeldOverWaitsOutARejection,
    testRuledOutUntilTheLimitPasses,
    testLongestWait,
    testWhoseRowsRuleOut,
    testRuledOutById,
    testPlayersOnRecord
  )

  private def testRuledOutCostsNoRequest =
    test("a player stored rows rule out costs no request") {
      val (invited, rejected, blacklisted) = (PlayerId(2500), PlayerId(2501), PlayerId(2502))
      val (admin, former, fresh)           = (PlayerId(2503), PlayerId(2504), PlayerId(2505))
      val names = Map(
        invited     -> "on-record-invited",
        rejected    -> "on-record-rejected",
        blacklisted -> "on-record-blacklisted",
        admin       -> "on-record-admin",
        former      -> "on-record-former",
        fresh       -> "on-record-fresh"
      )
      val criteria = bandCriteria.copy(
        daysSinceLastInvited = Some(180),
        daysSinceRejected = Some(30),
        avoidAdminMinClubSize = Some(100),
        excludeFormerMembers = true
      )
      val responses = clubResponses(names.values.toList*) ++
        names.flatMap((id, name) => candidate(id, name, statsInBand))
      val yesterday = Instant.now().minus(Duration.ofDays(1))
      val sizable =
        bareClub(sizableClubId, Times.t0, ClubSlug("sizable-club"), "Sizable Club").copy(membersCount = Some(500))
      for {
        _          <- seedDb
        _          <- ZIO.foreachDiscard(names.removed(fresh))((id, name) => seedNamed(id, name))
        criteriaId <- seedCriteria(criteria)
        runId      <- insertRun(criteriaId)
        _          <- insertCandidate(runId, invited, yesterday, CandidateOutcome.Invited, source = None)
        _          <- insertCandidate(runId, rejected, yesterday, CandidateOutcome.Rejected, source = None)
        _          <- blacklist(blacklisted)
        _          <- Club.upsert(sizable)
        _          <- ClubAdmin.addForClub(sizableClubId, Set(admin))
        _ <- ClubMember.insertBatch(
          List(
            ClubMember.joined(clubId, former, since = Times.t0).copy(lastSeen = Some(Times.t1), until = Some(Times.t1))
          )
        )
        (client, asked) <- recordingClient(responses)
        run             <- runRecruit(client, target = Some(5), sourceClubs = List(sourceSlug))
        evaluated       <- asked.get
        rows            <- RecruitmentCandidate.selectByRun(run.runId)
        logged          <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        evaluated == List("on-record-fresh"),
        rows.map(_.playerId) == List(fresh),
        logged.contains(
          s"Activated source: $sourceSlug (1 candidates; left out 5 on record: 1 invited recently, " +
            "1 rejected recently, 1 blacklisted, 1 admins of sizable clubs, 1 former members)"
        )
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)

  private def testAllRuledOutEndsTheRun =
    test("a source whose every candidate is ruled out on record ends the run rather than looping") {
      val responses = clubResponses("loops-candidate") ++
        candidate(PlayerId(2511), "loops-candidate", statsInBand) ++
        playedAgainst("loops-candidate", "loops-blacklisted" -> 1700)
      for {
        _ <- seedDb
        // A team-match criterion puts `CheckTmStats` in the chain, which finds the opponents of the players checked.
        _               <- seedCriteria(bandCriteria.copy(dailyMinTmGamesFinished = Some(1)))
        _               <- seedNamed(PlayerId(2510), "loops-blacklisted")
        _               <- blacklist(PlayerId(2510))
        (client, asked) <- recordingClient(responses)
        // The timeout turns a run that finds the same opponent for ever into a failure.
        run <- runRecruit(client, target = Some(5), explore = true, sourceClubs = List(sourceSlug)).timeout(30.seconds)
        evaluated <- asked.get
      } yield assertTrue(run.isDefined, evaluated == List("loops-candidate"))
    }

  private def testHeldOverIsSettled =
    test("a held-over candidate blacklisted since is settled by a row, not held over again") {
      val held = PlayerId(2520)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(bandCriteria)
        _          <- seedNamed(held, "held-over")
        earlier    <- insertRun(criteriaId)
        _          <- insertCandidate(earlier, held, Times.t0, CandidateOutcome.Deferred, source = Some(SourceClub))
        _          <- blacklist(held)
        client     <- fakeChessComClient(clubResponses() ++ candidate(held, "held-over", statsInBand))
        run        <- runRecruit(client, target = Some(5))
        rows       <- RecruitmentCandidate.selectByRun(run.runId)
        stillHeld  <- RecruitmentCandidate.selectDeferredByClub(clubId)
      } yield assertTrue(
        rows.map(row => (row.playerId, row.rejectionReason, row.source)) ==
          List((held, Some(RejectionReason.Blacklisted), Some(HeldOver))),
        stillHeld.isEmpty
      )
    }

  private def testHeldOverWaitsOutARejection =
    test("a held-over candidate these criteria rejected within `daysSinceRejected` stays held over, at no request") {
      val held      = PlayerId(2521)
      val criteria  = bandCriteria.copy(daysSinceRejected = Some(30))
      val daysAgo   = (days: Int) => Instant.now().minus(Duration.ofDays(days))
      val responses = clubResponses() ++ candidate(held, "held-but-rejected", statsInBand)
      for {
        _           <- seedDb
        criteriaId  <- seedCriteria(criteria)
        otherNameId <- seedNamedCriteria(clubId, "other", criteria.copy(maxClubs = Some(20)))
        _           <- seedNamed(held, "held-but-rejected")
        rejecting   <- insertRun(criteriaId)
        holding     <- insertRun(otherNameId)
        _ <- insertCandidate(rejecting, held, daysAgo(5), CandidateOutcome.Rejected, source = Some(SourceClub))
        _ <- insertCandidate(holding, held, daysAgo(1), CandidateOutcome.Deferred, source = Some(SourceClub))
        (client, asked) <- recordingClient(responses)
        run             <- runRecruit(client, target = Some(5))
        evaluated       <- asked.get
        rows            <- RecruitmentCandidate.selectByRun(run.runId)
        stillHeld       <- RecruitmentCandidate.selectDeferredByClub(clubId)
      } yield assertTrue(evaluated.isEmpty, rows.isEmpty, stillHeld.map(_.playerId) == List(held))
    }

  /** The players of the group labelled `label`. */
  private def ruledOutBy(groups: List[RuledOut], label: String): Set[PlayerId] =
    groups.filter(_.label == label).flatMap(_.playerIds).toSet

  /** Whom a run starting at `now` under `criteria` rules out. */
  private def ruledOutAt(
    now: Instant,
    criteria: RecruitmentCriteria
  ): RIO[PostgresClient & BodyStore, List[RuledOut]] =
    for {
      client <- fakeChessComClient(clubResponses())
      runCtx <- runContextFor(client, criteria)
      groups <- RecruitmentApp.ruledOutOnRecord(runCtx.copy(now = now), "default")
    } yield groups

  private def testWhoseRowsRuleOut =
    test("only the club's own rows rule out, and a rejection only under some version of the criteria name in use") {
      val (underOldVersion, underOtherName, byOtherClub) = (PlayerId(2540), PlayerId(2541), PlayerId(2542))
      val (invitedHere, invitedElsewhere)                = (PlayerId(2543), PlayerId(2544))
      val criteria = bandCriteria.copy(daysSinceLastInvited = Some(180), daysSinceRejected = Some(30))
      val other =
        bareClub(sizableClubId, Times.t0, ClubSlug("sizable-club"), "Sizable Club").copy(membersCount = Some(500))
      val players = List(underOldVersion, underOtherName, byOtherClub, invitedHere, invitedElsewhere)
      for {
        _            <- seedDb
        _            <- Club.upsert(other)
        _            <- ZIO.foreachDiscard(players)(seedPlayer)
        oldVersionId <- seedCriteria(criteria.copy(maxClubs = Some(10)))
        _            <- seedCriteria(criteria)
        otherNameId  <- seedNamedCriteria(clubId, "other", criteria.copy(maxClubs = Some(20)))
        ofOldVersion <- insertRun(oldVersionId)
        ofOtherName  <- insertRun(otherNameId)
        // Under the same criteria, so that only its club tells the run apart.
        ofOtherClub <- insertRun(oldVersionId, runBy = sizableClubId)
        yesterday = Times.t3.minus(Duration.ofDays(1))
        _ <- insertCandidate(ofOldVersion, underOldVersion, yesterday, CandidateOutcome.Rejected, source = None)
        _ <- insertCandidate(ofOtherName, underOtherName, yesterday, CandidateOutcome.Rejected, source = None)
        _ <- insertCandidate(ofOtherClub, byOtherClub, yesterday, CandidateOutcome.Rejected, source = None)
        // An invite counts whatever the criteria's name.
        _      <- insertCandidate(ofOtherName, invitedHere, yesterday, CandidateOutcome.Invited, source = None)
        _      <- insertCandidate(ofOtherClub, invitedElsewhere, yesterday, CandidateOutcome.Invited, source = None)
        groups <- ruledOutAt(Times.t3, criteria)
      } yield assertTrue(
        ruledOutBy(groups, "rejected recently") == Set(underOldVersion),
        ruledOutBy(groups, "invited recently") == Set(invitedHere)
      )
    }

  private def testRuledOutUntilTheLimitPasses =
    test("a rejection exactly `daysSinceRejected` old no longer rules a player out, and nor does an invite") {
      val (exact, within) = (PlayerId(2530), PlayerId(2531))
      val criteria        = bandCriteria.copy(daysSinceLastInvited = Some(180), daysSinceRejected = Some(30))
      val now             = Times.t3
      for {
        _          <- seedDb
        _          <- seedNamed(exact, "limit-exact") *> seedNamed(within, "limit-within")
        criteriaId <- seedCriteria(criteria)
        rejecting  <- insertRun(criteriaId)
        inviting   <- insertRun(criteriaId)
        _ <- ZIO.foreachDiscard(List(rejecting -> CandidateOutcome.Rejected, inviting -> CandidateOutcome.Invited)) {
          (runId, outcome) =>
            val limit = now.minus(Duration.ofDays(if (outcome == CandidateOutcome.Rejected) 30 else 180))
            insertCandidate(runId, exact, limit, outcome, source = None) *>
              insertCandidate(runId, within, limit.plusSeconds(1), outcome, source = None)
        }
        groups <- ruledOutAt(now, criteria)
      } yield assertTrue(
        ruledOutBy(groups, "rejected recently") == Set(within),
        ruledOutBy(groups, "invited recently") == Set(within)
      )
    }

  // The date that long ago is before any Postgres stores: the driver sends minus infinity in its place (#717).
  private def testLongestWait =
    test("a run can look back the longest wait that can be typed, after an invite and after a rejection") {
      val (invited, rejected) = (PlayerId(2532), PlayerId(2533))
      val longest             = Some(Int.MaxValue)
      val criteria            = bandCriteria.copy(daysSinceLastInvited = longest, daysSinceRejected = longest)
      val longAgo             = Times.t3.minus(Duration.ofDays(3650))
      for {
        _          <- seedDb
        _          <- seedNamed(invited, "longest-invited") *> seedNamed(rejected, "longest-rejected")
        criteriaId <- seedCriteria(criteria)
        runId      <- insertRun(criteriaId)
        _          <- insertCandidate(runId, invited, longAgo, CandidateOutcome.Invited, source = None)
        _          <- insertCandidate(runId, rejected, longAgo, CandidateOutcome.Rejected, source = None)
        groups     <- ruledOutAt(Times.t3, criteria)
      } yield assertTrue(
        ruledOutBy(groups, "invited recently") == Set(invited),
        ruledOutBy(groups, "rejected recently") == Set(rejected)
      )
    }

  private def testRuledOutById =
    test("a player listed with their id is ruled out by their own rows, not by those of whoever holds the name now") {
      val (renamed, taker, blacklisted) = (PlayerId(2545), PlayerId(2546), PlayerId(2547))
      val takenName                     = Username("on-record-taken")
      val groups = List(
        RuledOut("rejected recently", Set(taker), chainRejects = false),
        RuledOut("blacklisted", Set(blacklisted), chainRejects = true)
      )
      val byNameAlone     = ListedPlayer(takenName, None)
      val asTheirFormerId = ListedPlayer(takenName, Some(renamed))
      val underOldName    = ListedPlayer(Username("on-record-nobodys"), Some(blacklisted))
      for {
        _        <- seedDb
        _        <- seedNamed(taker, takenName.value)
        ruledOut <- RecruitmentExplore.ruledOutOnRecord(groups, List(byNameAlone, asTheirFormerId, underOldName))
      } yield assertTrue(ruledOut == Map(byNameAlone -> "rejected recently", underOldName -> "blacklisted"))
    }

  private def testPlayersOnRecord =
    test("players from our own rows come in the order given, each under the last name they held") {
      val (renamed, nameless) = (PlayerId(2590), PlayerId(2591))
      val renamedTo           = Username("on-record-renamed-to")
      val sinceTaken          = Username("on-record-since-taken")
      for {
        _ <- seedDb
        _ <- seedNamed(renamed, "on-record-renamed-from")
        _ <- Player.updateCurrentState(
          Player(renamed, Times.t0, renamedTo, PlayerStatusCategory.Active, None, Times.t1)
        )
        _           <- seedNamed(nameless, sinceTaken.value)
        _           <- seedNamed(PlayerId(2592), sinceTaken.value)
        currentName <- PlayerName.selectCurrentName(nameless)
        listed      <- RecruitmentExplore.playersOnRecord(List(nameless, renamed))
      } yield assertTrue(
        currentName.isEmpty,
        listed == List(ListedPlayer(sinceTaken, Some(nameless)), ListedPlayer(renamedTo, Some(renamed)))
      )
    }

  // --- Finished-match opponents ---

  /** The game `board` of match 8001 played, whose first team is the club, `day` days in, with its opponent's rating. */
  private def finishedGame(board: Short, day: Int, opponentRating: Int): ClubMatchGame = ClubMatchGame(
    matchId = ClubMatchId(8001),
    board = board,
    team1IsWhite = true,
    gameIdOption = None,
    startTime = None,
    endTime = Some(Times.t0.plus(Duration.ofDays(day)).getEpochSecond),
    winner = None,
    detail = None,
    team1Rating = None,
    team2Rating = Some(Elo(opponentRating.toShort))
  )

  private def testFinishedMatchOrderKept =
    test("a run takes finished-match opponents most recent first, without those outside the band") {
      val own = PlayerId(2549)
      // The day each was met, in no order of name, id or board; the last is rated too low.
      val days    = List(3, 7, 1, 9, 5, 2, 8, 4, 6, 10)
      val ratings = List.fill(days.size - 1)(1700) :+ 1499
      val boards = days.zip(ratings).zipWithIndex.map { case ((day, rating), n) =>
        (PlayerId(2550L + n), finishedGame(board = (n + 1).toShort, day = day, opponentRating = rating))
      }
      for {
        _ <- seedDb
        _ <- seedNamed(own, "finished-own")
        _ <- ZIO.foreachDiscard(boards.zip(days)) { case ((id, _), day) => seedNamed(id, s"finished-day-$day") }
        _ <- seedMatchWithBoard(ClubMatchId(8001), Some(clubId), own, boards.head._1)
        _ <- ClubMatchBoard.insertBatch(boards.tail.map { (id, game) =>
          ClubMatchBoard(ClubMatchId(8001), game.board, Some(own), false, Some(id), false, 2, 0)
        })
        _      <- ClubMatchGame.insertBatch(boards.map((_, game) => game))
        client <- fakeChessComClient(clubResponses())
        runCtx <- runContextFor(client, bandCriteria)
        draw   <- RecruitmentExplore.finishedMatchOpponents(runCtx)
      } yield assertTrue(
        draw.source.players.map(_.username.value) == (9 to 1 by -1).toList.map(day => s"finished-day-$day"),
        draw.nextOption.isEmpty
      )
    }

  // --- Each candidate's source ---

  private def suiteStoredSource = suite("each candidate's source")(
    testRowsNameTheirSource,
    testReportCountsBySource
  )

  private def testRowsNameTheirSource =
    test("each candidate's row names its source, and a row without one still reads") {
      val held = PlayerId(2600)
      val (member, metByMember, metByStarter, metByClub) =
        (PlayerId(2601), PlayerId(2602), PlayerId(2603), PlayerId(2604))
      val (starter, own) = (PlayerId(2605), PlayerId(2606))
      // The rating of the club's opponent in a finished match, whose club is its first team.
      def ratedGame(matchId: Long, opponentRating: Short) = ClubMatchGame(
        matchId = ClubMatchId(matchId),
        board = 1,
        team1IsWhite = true,
        gameIdOption = None,
        startTime = None,
        endTime = None,
        winner = None,
        detail = None,
        team1Rating = None,
        team2Rating = Some(Elo(opponentRating))
      )
      val responses = clubResponses("named-member") ++
        List(
          held         -> "named-held",
          member       -> "named-member",
          metByMember  -> "named-met-by-member",
          metByStarter -> "named-met-by-starter",
          metByClub    -> "named-met-by-club"
        ).flatMap((id, name) => candidate(id, name, statsInBand)) ++
        playedAgainst("named-member", "named-met-by-member" -> 1700, "named-too-strong" -> 2400) ++
        playedAgainst("named-starter", "named-met-by-starter" -> 1700, "named-too-weak" -> 1200)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(bandCriteria.copy(dailyMinTmGamesFinished = Some(1)))
        _          <- seedNamed(held, "named-held") *> seedNamed(metByClub, "named-met-by-club")
        _          <- seedNamed(own, "named-own") *> seedRated(starter, "named-starter", elo = 1700)
        earlier    <- insertRun(criteriaId)
        _          <- insertCandidate(earlier, held, Times.t0, CandidateOutcome.Deferred, source = None)
        _          <- seedNamed(PlayerId(2607), "named-club-met-too-weak")
        _ <- ZIO.foreachDiscard(List(8001L -> metByClub, 8002L -> PlayerId(2607))) { (matchId, opponent) =>
          seedMatchWithBoard(
            matchId = ClubMatchId(matchId),
            team1ClubIdOption = Some(clubId),
            team1PlayerIdOption = own,
            team2PlayerIdOption = opponent
          )
        }
        _               <- ClubMatchGame.insertBatch(List(ratedGame(8001, 1500), ratedGame(8002, 1499)))
        (client, asked) <- recordingClient(responses)
        run             <- runRecruit(client, target = Some(30), explore = true, sourceClubs = List(sourceSlug))
        evaluated       <- asked.get
        rows            <- RecruitmentCandidate.selectByRun(run.runId)
        earlierRows     <- RecruitmentCandidate.selectByRun(earlier)
      } yield assertTrue(
        rows.map(row => row.playerId -> row.source).toMap == Map(
          held         -> Some(HeldOver),
          member       -> Some(SourceClub),
          metByMember  -> Some(CheckedPlayerOpponent),
          metByStarter -> Some(StartingPlayerOpponent),
          metByClub    -> Some(FinishedMatchOpponent)
        ),
        // Rated outside the band when last met, so passed over without a request.
        !evaluated.exists(Set("named-too-strong", "named-too-weak", "named-club-met-too-weak")),
        earlierRows.map(_.source) == List(None)
      )
    }

  private def testReportCountsBySource =
    test("a report counts evaluated and passed by source, and omits the block for runs that stored none") {
      val ids = (0 until 4).map(n => PlayerId(2700L + n)).toList
      def reportOf(runId: RecruitmentRunId) =
        RecruitmentRun.selectId(runId).someOrFail(new NoSuchElementException(s"run $runId"))
          .flatMap(RecruitmentApp.report)
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(bandCriteria)
        _          <- ZIO.foreachDiscard(ids)(seedPlayer)
        stored     <- insertRun(criteriaId)
        older      <- insertRun(criteriaId)
        outcomes = List(
          CandidateOutcome.Invited  -> StartingPlayerOpponent,
          CandidateOutcome.Deferred -> StartingPlayerOpponent,
          CandidateOutcome.Rejected -> StartingPlayerOpponent,
          CandidateOutcome.Rejected -> SourceClub
        )
        _ <- ZIO.foreachDiscard(ids.zip(outcomes)) { case (id, (outcome, source)) =>
          insertCandidate(stored, id, Times.t0, outcome, Some(source)) *>
            insertCandidate(older, id, Times.t0, outcome, source = None)
        }
        report      <- reportOf(stored)
        olderReport <- reportOf(older)
      } yield assertTrue(
        report.lines.dropWhile(_ != "By source:") == List(
          "By source:",
          "  members of source clubs        1 evaluated, 0 passed",
          "  opponents of starting players  3 evaluated, 2 passed"
        ),
        !olderReport.lines.contains("By source:")
      )
    }
}
