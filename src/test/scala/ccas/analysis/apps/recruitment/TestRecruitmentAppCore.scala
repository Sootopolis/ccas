package ccas.analysis.apps.recruitment

import java.time.{Clock as JClock, Duration, Instant, LocalDateTime, OffsetDateTime, ZoneOffset}
import java.time.temporal.ChronoUnit
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

import com.augustnagro.magnum.sql
import org.postgresql.util.PSQLState
import zio.{Clock, Scheduler, Trace, UIO, ZIO, ZLayer}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.recruitment.RecruitmentTestSupport.*
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, CountryCode, Elo, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ApiFetchFailure, BodyStore, ChessComClient}
import ccas.utils.sql.{FailStatementDataSource, FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.FailStatementDataSource.Stage
import ccas.utils.sql.PostgresClient.connectZIO

object TestRecruitmentAppCore extends ZIOSpecDefault {

  private val refMatchId = ClubMatchId(8001)

  override def spec: Spec[Any, Throwable] = suite("TestRecruitmentAppCore")(
    suiteDbCrud,
    suiteFullWorkflow,
    suiteReport,
    suiteMatchRefWriting
  ).provideShared(
    FreshSchemaLayer(schema = "test_recruitment_app_core", onInit = Tables.ensureTables),
    ZLayer.succeed(ProgressDisplay.make(enabled = false))
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock

  // ==========================================================================
  // Suite: DB CRUD
  // ==========================================================================

  private def suiteDbCrud = suite("DB CRUD")(
    test("RecruitmentCriteria insert and selectId") {
      val criteria = makeCriteria(excludeClubs = List(ClubId(700)))
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        loaded     <- RecruitmentCriteria.selectId(criteriaId)
      } yield assertTrue(
        loaded.isDefined,
        loaded.get.excludeClubs == List(ClubId(700))
      )
    },
    test("RecruitmentAlias selectClub") {
      for {
        _    <- seedDb
        cid1 <- RecruitmentCriteria.insert(makeCriteria())
        cid2 <- RecruitmentCriteria.insert(makeCriteria())
        _    <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "cfg1", Instant.now(), cid1))
        _    <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "cfg2", Instant.now(), cid2))
        all  <- RecruitmentAlias.selectClub(clubId)
      } yield assertTrue(all.size == 2)
    },
    test("RecruitmentCriteria insert is insert-only (new ID each time)") {
      val criteria = makeCriteria()
      for {
        _       <- seedDb
        cid1    <- RecruitmentCriteria.insert(criteria)
        cid2    <- RecruitmentCriteria.insert(criteria.copy(dailyMinElo = Some(Elo(1500))))
        loaded1 <- RecruitmentCriteria.selectId(cid1)
        loaded2 <- RecruitmentCriteria.selectId(cid2)
      } yield assertTrue(
        cid1 != cid2,
        loaded1.get.dailyMinElo.isEmpty,
        loaded2.get.dailyMinElo.contains(1500)
      )
    },
    test("RecruitmentCriteria array round-trip") {
      val criteria = makeCriteria(
        excludeClubs = List(ClubId(800))
      ).copy(nationalityCountries = List("US", "GB", "DE").map(CountryCode(_)))
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        loaded     <- RecruitmentCriteria.selectId(criteriaId)
      } yield assertTrue(
        loaded.get.excludeClubs == List(ClubId(800)),
        loaded.get.nationalityCountries.map(_.value) == List("US", "GB", "DE")
      )
    },
    test("RecruitmentRun insert returns generated runId and selectId retrieves") {
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        loaded     <- RecruitmentRun.selectId(runId)
      } yield assertTrue(
        runId.value > 0L,
        loaded.isDefined,
        loaded.get.clubId == clubId,
        loaded.get.criteriaId == criteriaId,
        loaded.get.candidatesFound == 0,
        loaded.get.completedAt.isEmpty
      )
    },
    test("RecruitmentRun update sets completedAt and candidatesFound") {
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- RecruitmentRun.update(
          RecruitmentRun(runId, clubId, criteriaId, RunTrigger.Cli, Times.t0, Some(Times.t1), 5, None, None, None)
        )
        loaded <- RecruitmentRun.selectId(runId)
      } yield assertTrue(
        loaded.get.completedAt.isDefined,
        loaded.get.candidatesFound == 5
      )
    },
    test("RecruitmentRun selectLatest returns most recent") {
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(makeCriteria())
        _          <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        runId2     <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t1, None, None, None)
        latest     <- RecruitmentRun.selectLatest(clubId, None)
      } yield assertTrue(
        latest.isDefined,
        latest.get.runId == runId2
      )
    },
    test("RecruitmentCandidate insert and selectByRun") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        _          <- seedPlayer(pid1)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- RecruitmentCandidate
          .insertIfNew(
            RecruitmentCandidate(runId, pid0, Times.t0, CandidateOutcome.Invited, None, None, None)
          )
        _ <- RecruitmentCandidate
          .insertIfNew(
            RecruitmentCandidate(
              runId,
              pid1,
              Times.t0,
              CandidateOutcome.Rejected,
              Some(RejectionReason.DailyMinGamesFinished),
              None,
              None
            )
          )
        all <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(all.size == 2)
    },
    test("RecruitmentCandidate selectInvitedByRun filters by outcome") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        _          <- seedPlayer(pid1)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- RecruitmentCandidate
          .insertIfNew(
            RecruitmentCandidate(runId, pid0, Times.t0, CandidateOutcome.Invited, None, None, None)
          )
        _ <- RecruitmentCandidate
          .insertIfNew(
            RecruitmentCandidate(
              runId,
              pid1,
              Times.t0,
              CandidateOutcome.Rejected,
              Some(RejectionReason.MaxClubs),
              None,
              None
            )
          )
        invited <- RecruitmentCandidate.selectInvitedByRun(runId)
      } yield assertTrue(
        invited.size == 1,
        invited.head.playerId == pid0
      )
    },
    test("RecruitmentCandidate selectInvitedByRun orders by player_id") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        _          <- seedPlayer(pid1)
        _          <- seedPlayer(pid2)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        // Insert out of player_id order; the query must return them ascending regardless.
        _ <- ZIO.foreachDiscard(List(pid2, pid0, pid1)) { pid =>
          RecruitmentCandidate.insertIfNew(
            RecruitmentCandidate(runId, pid, Times.t0, CandidateOutcome.Invited, None, None, None)
          )
        }
        invited <- RecruitmentCandidate.selectInvitedByRun(runId)
      } yield assertTrue(invited.map(_.playerId) == List(pid0, pid1, pid2))
    },
    test("a player invited by two runs in the period is listed once, by the later invite") {
      for {
        _          <- seedDb
        _          <- ZIO.foreachDiscard(List(pid0, pid1, pid2))(seedPlayer)
        criteriaId <- seedCriteria(makeCriteria())
        _          <- runInviting(clubId, criteriaId, noon.minusSeconds(120), pid0, pid1)
        laterRun   <- runInviting(clubId, criteriaId, noon, pid0, pid2)
        invited    <- RecruitmentCandidate.selectInvitedSince(clubId, None, from = midnight, to = noon)
      } yield assertTrue(
        invited.map(_.playerId) == List(pid0, pid1, pid2),
        invited.find(_.playerId == pid0).exists(_.runId == laterRun)
      )
    },
    test("invites are counted from the period's start up to the run's own start, both included") {
      for {
        _          <- seedDb
        _          <- ZIO.foreachDiscard(List(pid0, pid1, pid2, pid3))(seedPlayer)
        criteriaId <- seedCriteria(makeCriteria())
        _          <- runInviting(clubId, criteriaId, midnight.minusMillis(1), pid0)
        _          <- runInviting(clubId, criteriaId, midnight, pid1)
        _          <- runInviting(clubId, criteriaId, noon, pid2)
        _          <- runInviting(clubId, criteriaId, noon.plusMillis(1), pid3)
        invited    <- RecruitmentCandidate.selectInvitedSince(clubId, None, from = midnight, to = noon)
      } yield assertTrue(invited.map(_.playerId) == List(pid1, pid2))
    },
    test(
      "invites under any of the club's criteria count, or under every version of one named, and never another club's"
    ) {
      for {
        _         <- seedDb
        _         <- Club.upsert(Club(sourceClubId, Times.t0, ClubSlug("source-club"), "Source Club", None, None, None))
        _         <- ZIO.foreachDiscard(List(pid0, pid1, pid2, pid3))(seedPlayer)
        earlier   <- seedCriteria(makeCriteria())
        current   <- seedCriteria(makeCriteria())
        others    <- seedNamedCriteria(clubId, "other", makeCriteria())
        elsewhere <- seedNamedCriteria(sourceClubId, "default", makeCriteria())
        _         <- runInviting(clubId, earlier, noon, pid0)
        _         <- runInviting(clubId, current, noon, pid1)
        _         <- runInviting(clubId, others, noon, pid2)
        _         <- runInviting(sourceClubId, elsewhere, noon, pid3)
        all       <- RecruitmentCandidate.selectInvitedSince(clubId, None, from = midnight, to = noon)
        named     <- RecruitmentCandidate.selectInvitedSince(clubId, Some("default"), from = midnight, to = noon)
      } yield assertTrue(all.map(_.playerId) == List(pid0, pid1, pid2), named.map(_.playerId) == List(pid0, pid1))
    },
    test("the latest run under named criteria is the latest under any version of them") {
      for {
        _       <- seedDb
        earlier <- seedCriteria(makeCriteria())
        _       <- seedCriteria(makeCriteria())
        others  <- seedNamedCriteria(clubId, "other", makeCriteria())
        _       <- runInviting(clubId, earlier, midnight)
        latest  <- runInviting(clubId, earlier, noon)
        other   <- runInviting(clubId, others, noon.plusSeconds(60))
        overall <- RecruitmentRun.selectLatest(clubId, None)
        named   <- RecruitmentRun.selectLatest(clubId, Some("default"))
        unknown <- RecruitmentRun.selectLatest(clubId, Some("no-such"))
      } yield assertTrue(overall.exists(_.runId == other), named.exists(_.runId == latest), unknown.isEmpty)
    },
    test("CandidateOutcome enum round-trip for all variants") {
      val enumPids = CandidateOutcome.values.toList.zipWithIndex.map((_, i) => PlayerId.wrap(250L + i))
      for {
        _ <- seedDb
        _ <- ZIO.foreachDiscard(enumPids)(seedPlayer)
        outcomes = CandidateOutcome.values.toList
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- ZIO.foreachDiscard(outcomes.zip(enumPids)) { (outcome, pid) =>
          RecruitmentCandidate
            .insertIfNew(
              RecruitmentCandidate(
                runId,
                pid,
                Times.t0,
                outcome,
                Option.when(outcome == CandidateOutcome.RejectedFromCache)(RejectionReason.MaxClubs),
                Option.when(outcome == CandidateOutcome.Error)("boom"),
                None
              )
            )
        }
        candidates <- RecruitmentCandidate.selectByRun(runId)
        loadedOutcomes = candidates.map(_.outcome).toSet
      } yield assertTrue(
        candidates.size == outcomes.size,
        loadedOutcomes == outcomes.toSet
      )
    },
    test("a cache rejection with no reason is refused") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        exit <- RecruitmentCandidate.insertIfNew(
          RecruitmentCandidate(runId, pid0, Times.t0, CandidateOutcome.RejectedFromCache, None, None, None)
        ).exit
        message = exit.foldExit(_.squash.getMessage, _ => "")
      } yield assertTrue(message.contains("recruitment_candidate_rejection_reason_check"))
    },
    test("an error with no message is refused") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        exit <- RecruitmentCandidate.insertIfNew(
          RecruitmentCandidate(runId, pid0, Times.t0, CandidateOutcome.Error, None, None, None)
        ).exit
        message = exit.foldExit(_.squash.getMessage, _ => "")
      } yield assertTrue(message.contains("recruitment_candidate_error_message_check"))
    },
    test("RejectionReason enum round-trip for all variants") {
      val reasons  = RejectionReason.values.toList
      val enumPids = reasons.indices.toList.map(i => PlayerId.wrap(300L + i))
      for {
        _          <- seedDb
        _          <- ZIO.foreachDiscard(enumPids)(seedPlayer)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- ZIO.foreachDiscard(reasons.zip(enumPids)) { (reason, pid) =>
          RecruitmentCandidate.insertIfNew(
            RecruitmentCandidate(runId, pid, Times.t0, CandidateOutcome.Rejected, Some(reason), None, None)
          )
        }
        candidates <- RecruitmentCandidate.selectByRun(runId)
      } yield assertTrue(candidates.flatMap(_.rejectionReason).toSet == reasons.toSet)
    },
    test("RecruitmentCandidate selectLatestInvitedByClub returns latest for matching club") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        criteriaId <- seedCriteria(makeCriteria())
        runId1     <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        runId2     <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Times.t1, None, None, None)
        _ <- RecruitmentCandidate
          .insertIfNew(
            RecruitmentCandidate(runId1, pid0, Times.t0, CandidateOutcome.Invited, None, None, None)
          )
        _ <- RecruitmentCandidate
          .insertIfNew(
            RecruitmentCandidate(runId2, pid0, Times.t1, CandidateOutcome.Invited, None, None, None)
          )
        latest <- RecruitmentCandidate.selectLatestInvitedByClub(pid0, clubId)
      } yield assertTrue(
        latest.isDefined,
        latest.get.runId == runId2
      )
    },
    test("RecruitmentCandidate selectLatestInvitedByClub ignores other clubs") {
      val otherClub = Club(sourceClubId, Times.t0, ClubSlug("source-club"), "Source Club", None, None, None)
      for {
        _          <- seedDb
        _          <- Club.upsert(otherClub)
        _          <- seedPlayer(pid0)
        criteriaId <- seedCriteria(makeCriteria())
        otherRunId <- RecruitmentRun.insert(sourceClubId, criteriaId, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- RecruitmentCandidate.insertIfNew(
          RecruitmentCandidate(otherRunId, pid0, Times.t0, CandidateOutcome.Invited, None, None, None)
        )
        forOtherClub <- RecruitmentCandidate.selectLatestInvitedByClub(pid0, sourceClubId)
        forOurClub   <- RecruitmentCandidate.selectLatestInvitedByClub(pid0, clubId)
      } yield assertTrue(
        forOtherClub.isDefined,
        forOurClub.isEmpty
      )
    },
    test("RecruitmentCandidate selectInvitesByClub returns every invite each player had, and only this club's") {
      val otherClub = Club(sourceClubId, Times.t0, ClubSlug("source-club"), "Source Club", None, None, None)
      for {
        _          <- seedDb
        _          <- Club.upsert(otherClub)
        _          <- ZIO.foreachDiscard(List(pid0, pid1, pid2))(seedPlayer(_))
        criteriaId <- seedCriteria(makeCriteria())
        _          <- runInviting(clubId, criteriaId, Times.t0, pid0, pid1)
        _          <- runInviting(clubId, criteriaId, Times.t1, pid0)
        _          <- runInviting(sourceClubId, criteriaId, Times.t2, pid1, pid2)
        invites    <- RecruitmentCandidate.selectInvitesByClub(List(pid0, pid1, pid2), clubId)
        none       <- RecruitmentCandidate.selectInvitesByClub(Nil, clubId)
      } yield assertTrue(
        invites.map(invite => invite.playerId -> invite.evaluatedAt) ==
          List(pid0 -> Times.t0, pid0 -> Times.t1, pid1 -> Times.t0),
        none.isEmpty
      )
    },
    test("defaultDaily round-trips through DB via insert/selectId") {
      val criteria = RecruitmentCriteria.defaultDaily
      for {
        _          <- seedDb
        criteriaId <- RecruitmentCriteria.insert(criteria)
        loaded     <- RecruitmentCriteria.selectId(criteriaId)
      } yield assertTrue(
        loaded.isDefined,
        loaded.get.copy(criteriaId = 0) == criteria
      )
    },
    test("ApiFetchFailure insert and selectRecent") {
      val now = Instant.now()
      val failure = ApiFetchFailure(
        occurredAt = now,
        url = "https://api.chess.com/pub/player/alice/games/2026/03",
        errorType = "UserFacingException",
        errorMessage = Some("HTTP 404"),
        responseBody = None
      )
      for {
        _        <- seedDb
        _        <- ApiFetchFailure.insert(failure)
        recent   <- ApiFetchFailure.selectRecent(now.minus(Duration.ofMinutes(1)))
        tooEarly <- ApiFetchFailure.selectRecent(now.plus(Duration.ofMinutes(1)))
      } yield assertTrue(
        recent.size == 1,
        recent.head.url == failure.url,
        recent.head.errorType == "UserFacingException",
        recent.head.errorMessage.contains("HTTP 404"),
        tooEarly.isEmpty
      )
    },
    test("ApiFetchFailure deduplicates response bodies") {
      val now  = Instant.now()
      val body = """{"code":3024,"message":"An internal error has occurred."}"""
      val failure1 =
        ApiFetchFailure(now, "https://api.chess.com/pub/match/1", "HttpStatusException", Some("404"), Some(body))
      val failure2 =
        ApiFetchFailure(now, "https://api.chess.com/pub/match/2", "HttpStatusException", Some("404"), Some(body))
      for {
        _       <- seedDb
        _       <- ApiFetchFailure.insert(failure1)
        _       <- ApiFetchFailure.insert(failure2)
        recent  <- ApiFetchFailure.selectRecent(now.minus(Duration.ofMinutes(1)))
        bodyRow <- connectZIO(sql"SELECT count(*) FROM api_response_body".query[Long].run().head)
      } yield assertTrue(
        recent.size == 2,
        recent.forall(_.responseBody.contains(body)),
        bodyRow == 1L
      )
    }
  )

  // ==========================================================================
  // Suite: Full workflow (end-to-end)
  // ==========================================================================

  private def suiteFullWorkflow = suite("full workflow")(
    test("recruit end-to-end") {
      val responses = Map(
        s"club/$clubSlug" -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members" -> apiClubMembersJson(
          List(
            ("existing", Times.t0.getEpochSecond)
          )
        ),
        "club/source-club" -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(
          List(
            ("existing", Times.t0.getEpochSecond),
            ("candidate-a", Times.t0.getEpochSecond),
            ("candidate-b", Times.t0.getEpochSecond)
          )
        ),
        "player/existing"    -> apiPlayerJson(199, "existing"),
        "player/candidate-a" -> apiPlayerJson(200, "candidate-a"),
        "player/candidate-b" -> apiPlayerJson(201, "candidate-b")
      )
      val criteria = makeCriteria()

      for {
        _      <- seedDb
        _      <- seedCriteria(criteria)
        client <- fakeChessComClient(responses)
        result <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
        run    <- RecruitmentRun.selectId(result.runId)
        // Verify candidates
        invited <- RecruitmentCandidate.selectInvitedByRun(result.runId)
        // Verify Player/PlayerSnapshot persistence
        playerA <- Player.selectId(pid0)
        playerB <- Player.selectId(pid1)
      } yield assertTrue(
        run.isDefined,
        run.get.completedAt.isDefined,
        run.get.candidatesFound == 2,
        invited.size == 2,
        playerA.isDefined,
        playerB.isDefined
      )
    },
    test("autoConfirm=false leaves candidates Deferred until confirmDeferredByRun flips them") {
      val responses = Map(
        s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members" -> apiClubMembersJson(List(("existing", Times.t0.getEpochSecond))),
        "club/source-club"        -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(
          List(
            ("existing", Times.t0.getEpochSecond),
            ("candidate-a", Times.t0.getEpochSecond),
            ("candidate-b", Times.t0.getEpochSecond)
          )
        ),
        "player/existing"    -> apiPlayerJson(199, "existing"),
        "player/candidate-a" -> apiPlayerJson(200, "candidate-a"),
        "player/candidate-b" -> apiPlayerJson(201, "candidate-b")
      )
      for {
        _      <- seedDb
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClient(responses)
        result <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")), autoConfirm = false)
        // Nothing invited yet; both candidates parked as Deferred, run count still 0.
        invitedBefore  <- RecruitmentCandidate.selectInvitedByRun(result.runId)
        deferredBefore <- RecruitmentCandidate.selectDeferredByRun(result.runId)
        runBefore      <- RecruitmentRun.selectId(result.runId)
        // Confirm flips Deferred -> Invited and reports the count.
        flipped       <- RecruitmentCandidate.confirmDeferredByRun(result.runId)
        _             <- RecruitmentRun.setCandidatesFound(result.runId, flipped)
        invitedAfter  <- RecruitmentCandidate.selectInvitedByRun(result.runId)
        deferredAfter <- RecruitmentCandidate.selectDeferredByRun(result.runId)
        runAfter      <- RecruitmentRun.selectId(result.runId)
      } yield assertTrue(
        invitedBefore.isEmpty,
        deferredBefore.size == 2,
        runBefore.get.candidatesFound == 0,
        flipped == 2,
        invitedAfter.size == 2,
        deferredAfter.isEmpty,
        runAfter.get.candidatesFound == 2
      )
    },
    test("a cumulative run's total lists each of the day's invites once, its own included") {
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        clientA <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        clientB <- fakeChessComClient(cumulativeResponses("candidate-b", 201))
        // Both runs on one day, pinned so the suite running across midnight can't split them.
        runB <- ZIO.withClock(SettableClock(new AtomicReference(noon))) {
          recruitFromSource(clientA, Some(Lookback.Today)) *>
            recruitFromSource(clientB, Some(Lookback.Today))
        }
        total <- loggedTotal
      } yield assertTrue(
        // Run A's find counts towards the target, leaving run B two to find.
        runB.target.contains(2),
        total == List(s"=== Invited by runs since $midnight: 2 ===", "  candidate-a", "  candidate-b")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a cumulative run that crosses midnight lists its own invites under the day it started") {
      val clockRef      = new AtomicReference(Instant.parse("2026-11-18T23:58:00Z"))
      val afterMidnight = Instant.parse("2026-11-19T00:01:00Z")
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        clientA <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        // Run B evaluates its candidate after midnight, so it commits on the next day.
        clientB <- fakeChessComClientOnProfile(
          cumulativeResponses("candidate-b", 201),
          username => ZIO.succeed(if (username == "candidate-b") { clockRef.set(afterMidnight) })
        )
        _ <- ZIO.withClock(SettableClock(clockRef)) {
          recruitFromSource(clientA, Some(Lookback.Today)) *>
            ZIO.succeed(clockRef.set(Instant.parse("2026-11-18T23:59:00Z"))) *>
            recruitFromSource(clientB, Some(Lookback.Today))
        }
        total <- loggedTotal
      } yield assertTrue(
        total == List(s"=== Invited by runs since $midnight: 2 ===", "  candidate-a", "  candidate-b")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a run after midnight with lookback hours counts the invites made before it") {
      val clockRef = new AtomicReference(Instant.parse("2026-11-18T23:50:00Z"))
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        clientA <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        clientB <- fakeChessComClient(cumulativeResponses("candidate-b", 201))
        runB <- ZIO.withClock(SettableClock(clockRef)) {
          recruitFromSource(clientA, None) *>
            ZIO.succeed(clockRef.set(Instant.parse("2026-11-19T08:00:00Z"))) *>
            recruitFromSource(clientB, Some(Lookback.Hours(12)))
        }
        counted <- RecruitmentCandidate.selectCountedBy(runB)
        logged  <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        runB.target.contains(2),
        counted.map(_.playerId) == List(PlayerId(200), PlayerId(201)),
        logged.contains("Already invited since 2026-11-18T20:00:00Z: 1, effective target: 2"),
        logged.contains("=== Invited by runs since 2026-11-18T20:00:00Z: 2 ===")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a cumulative run counts invites made under other criteria towards its target, and lists them") {
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        others  <- seedNamedCriteria(clubId, "other", makeCriteria())
        _       <- seedPlayer(pid2)
        _       <- runInviting(clubId, others, noon.minusSeconds(60), pid2)
        clientA <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        run <- ZIO.withClock(SettableClock(new AtomicReference(noon))) {
          recruitFromSource(clientA, Some(Lookback.Today))
        }
        total <- loggedTotal
      } yield assertTrue(
        run.target.contains(2),
        total == List(
          s"=== Invited by runs since $midnight: 2 ===",
          "  candidate-a",
          s"  player_${PlayerId.unwrap(pid2)}"
        )
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a cumulative run passes over the players it already counts, whom any other run may find again") {
      val both = cumulativeResponses("candidate-a", 200) ++ cumulativeResponses("candidate-b", 201) +
        ("club/source-club/members" -> apiClubMembersJson(
          List("candidate-a", "candidate-b").map(_ -> Times.t0.getEpochSecond)
        ))
      for {
        _            <- seedDb
        _            <- seedCriteria(makeCriteria())
        clientA      <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        clientBoth   <- fakeChessComClient(both)
        _            <- recruitFromSource(clientA, None)
        cumulative   <- recruitFromSource(clientBoth, Some(Lookback.Hours(1)))
        other        <- recruitFromSource(clientBoth, None)
        byCumulative <- RecruitmentCandidate.selectInvitedByRun(cumulative.runId)
        byOther      <- RecruitmentCandidate.selectInvitedByRun(other.runId)
      } yield assertTrue(
        byCumulative.map(_.playerId) == List(PlayerId(201)),
        byOther.map(_.playerId) == List(PlayerId(200), PlayerId(201))
      )
    },
    test("a run whose invites are saved ends normally when its earlier invites can't be listed") {
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        clientA <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        clientB <- fakeChessComClient(cumulativeResponses("candidate-b", 201))
        _       <- recruitFromSource(clientA, None)
        base    <- ZIO.service[PostgresClient]
        (failing, failDs) = FailStatementDataSource.rig(
          base,
          _.startsWith("SELECT p.player_id, p.username, n.player_id IS NOT NULL"),
          Stage.Execute,
          PSQLState.UNIQUE_VIOLATION.getState
        )
        run     <- recruitFromSource(clientB, Some(Lookback.Hours(1))).updateService[PostgresClient](_ => failing)
        invited <- RecruitmentCandidate.selectInvitedByRun(run.runId)
        logged  <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        failDs.fired,
        run.completedAt.isDefined,
        invited.map(_.playerId) == List(PlayerId(201)),
        logged.contains("The run is saved, but its earlier invites can't be listed: injected failure")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a cumulative run stores where its count starts, and any other run stores none") {
      for {
        _      <- seedDb
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        (plain, cumulative) <- ZIO.withClock(SettableClock(new AtomicReference(noon))) {
          runRecruit(client) <*> runRecruit(client, lookbackOption = Some(Lookback.Today))
        }
        storedPlain      <- RecruitmentRun.selectId(plain.runId)
        storedCumulative <- RecruitmentRun.selectId(cumulative.runId)
      } yield assertTrue(
        storedPlain.exists(_.countedFrom.isEmpty),
        storedCumulative.exists(_.countedFrom.contains(midnight)),
        cumulative.countedFrom.contains(midnight)
      )
    },
    test("an unconfirmed run's total leaves out its own finds, and says so") {
      for {
        _       <- seedDb
        _       <- seedCriteria(makeCriteria())
        clientA <- fakeChessComClient(cumulativeResponses("candidate-a", 200))
        clientB <- fakeChessComClient(cumulativeResponses("candidate-b", 201))
        _ <- ZIO.withClock(SettableClock(new AtomicReference(noon))) {
          recruitFromSource(clientA, None) *>
            runRecruit(
              clientB,
              sourceClubs = List(ClubSlug("source-club")),
              autoConfirm = false,
              lookbackOption = Some(Lookback.Today)
            )
        }
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
        total  <- loggedTotal
      } yield assertTrue(
        logged.contains("Found, not yet invited: 1"),
        total == List(s"=== Invited by runs since $midnight, without this run's finds: 1 ===", "  candidate-a")
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a recruit run logs its criteria before evaluating anyone") {
      val responses = Map(
        s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members" -> apiClubMembersJson(List(("existing", Times.t0.getEpochSecond))),
        "club/source-club"        -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(
          List(("existing", Times.t0.getEpochSecond), ("candidate-a", Times.t0.getEpochSecond))
        ),
        "player/existing"    -> apiPlayerJson(199, "existing"),
        "player/candidate-a" -> apiPlayerJson(200, "candidate-a")
      )
      for {
        _      <- seedDb
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClient(responses)
        _      <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
        header           = logged.find(_.startsWith("test-club's criteria \"default\", version of ")).getOrElse("")
        firstCandidateAt = logged.indexWhere(_.contains("candidate-a"))
      } yield assertTrue(
        logged.dropWhile(_ != header).take(2) ==
          List(header, "  excludeSourceAdmins  yes  not an admin of a club being scouted"),
        firstCandidateAt >= 0,
        logged.indexOf(header) < firstCandidateAt
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a run whose criteria were confirmed logs one line naming them instead of the block") {
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(makeCriteria())
        client     <- fakeChessComClient(soloClubResponses)
        _          <- runRecruit(client, confirmedCriteriaIdOption = Some(criteriaId))
        logged     <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        logged.exists(_.startsWith("Criteria as confirmed: test-club's criteria \"default\", version of ")),
        !logged.exists(_.contains("excludeSourceAdmins"))
      )
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default),
    test("a run submitted with criteria that changed after they were confirmed fails before recording a run") {
      for {
        _         <- seedDb
        confirmed <- seedCriteria(makeCriteria().copy(maxClubs = Some(40)))
        // A set between the confirmation and the run moves the name on, a minute after `seedCriteria`'s row.
        edited <- RecruitmentCriteria.insert(makeCriteria().copy(maxClubs = Some(10)))
        _      <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "default", Instant.now().plusSeconds(60), edited))
        client <- fakeChessComClient(soloClubResponses)
        exit   <- runRecruit(client, confirmedCriteriaIdOption = Some(confirmed)).exit
        runs   <- connectZIO(sql"SELECT COUNT(*) FROM recruitment_run".query[Int].run().head)
      } yield assertTrue(
        exit.causeOption.flatMap(_.failureOption).map(_.getMessage).contains(
          "test-club's criteria \"default\" changed after you confirmed them; run again to see them"
        ),
        runs == 0
      )
    },
    test("a run's summary counts each passing candidate once, as invited, found or held") {
      def lines(invited: Int, unconfirmed: Int, held: Int) =
        RecruitmentApp.summaryLines(evaluated = 50, invited, unconfirmed, held, interrupted = false)
      val autoConfirmed = lines(invited = 30, unconfirmed = 0, held = 2)
      val awaiting      = lines(invited = 0, unconfirmed = 30, held = 2)
      val noneHeld      = lines(invited = 30, unconfirmed = 0, held = 0)
      val noneFound     = lines(invited = 0, unconfirmed = 0, held = 0)
      assertTrue(
        autoConfirmed ==
          List("Candidates evaluated: 50", "Invited: 30", "Held for the next run, found past the target: 2"),
        awaiting ==
          List(
            "Candidates evaluated: 50",
            "Found, not yet invited: 30",
            "Held for the next run, found past the target: 2"
          ),
        noneHeld == List("Candidates evaluated: 50", "Invited: 30"),
        noneFound == List("Candidates evaluated: 50", "Invited: 0")
      )
    },
    test("an interrupted run's summary holds candidates without saying they were found past the target") {
      val interrupted =
        RecruitmentApp.summaryLines(evaluated = 20, invited = 0, unconfirmed = 3, held = 1, interrupted = true)
      assertTrue(
        interrupted == List("Candidates evaluated: 20", "Found, not yet invited: 3", "Held for the next run: 1")
      )
    },
    test("a run's summary names its club") {
      for {
        _      <- seedDb
        _      <- seedCriteria(makeCriteria())
        client <- fakeChessComClient(soloClubResponses)
        _      <- runRecruit(client)
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(logged.contains("=== Recruitment Complete: test-club ==="))
    }.provideSomeLayer[PostgresClient & BodyStore & ProgressDisplay](ZTestLogger.default)
  )

  /** The club recruiting, with one member and nothing to scout: enough for a run to start and finish. */
  private val soloClubResponses = Map(
    s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
    s"club/$clubSlug/members" -> apiClubMembersJson(List(("existing", Times.t0.getEpochSecond))),
    "player/existing"         -> apiPlayerJson(199, "existing")
  )
  // ==========================================================================
  // Suite: Report mode
  // ==========================================================================

  private def suiteReport = suite("report mode")(
    test("a run's criteria block is dated by the alias row that points at its criteria") {
      def at(day: String): Instant = Instant.parse(s"${day}T12:00:00Z")
      for {
        _     <- seedDb
        ranOn <- RecruitmentCriteria.insert(makeCriteria().copy(maxClubs = Some(40)))
        later <- RecruitmentCriteria.insert(makeCriteria().copy(maxClubs = Some(10)))
        _     <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "default", at("2026-01-05"), ranOn))
        _     <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "default", at("2026-02-01"), later))
        // Set back to the same row, which no `set` does today: the date is still when the alias first meant it.
        _      <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "default", at("2026-03-01"), ranOn))
        _      <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "strict", at("2026-01-09"), later))
        recap  <- CriteriaRecap.ofId(ranOn)
        recap2 <- CriteriaRecap.ofId(later)
      } yield assertTrue(
        recap.headOption.contains("test-club's criteria \"default\", version of 2026-01-05 12:00 UTC:"),
        recap2.headOption.contains(
          "test-club's criteria \"default\", version of 2026-02-01 12:00 UTC; " +
            "test-club's criteria \"strict\", version of 2026-01-09 12:00 UTC:"
        )
      )
    },
    test("a report counts every player its run invited, though one with no name on record can't be pasted") {
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        _          <- seedPlayer(pid1)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Api, Times.t0, None, None, None)
        _ <- ZIO.foreachDiscard(List(pid0, pid1)) { pid =>
          RecruitmentCandidate.insertIfNew(
            RecruitmentCandidate(runId, pid, Times.t0, CandidateOutcome.Invited, None, None, None)
          )
        }
        _      <- connectZIO(sql"DELETE FROM player_name WHERE player_id = $pid1".update.run())
        run    <- RecruitmentRun.selectId(runId).someOrFail(new NoSuchElementException(s"run $runId"))
        report <- RecruitmentApp.report(run)
      } yield assertTrue(
        report.lines.contains("Evaluated: 2 | Invited: 2"),
        report.usernames == List(s"player_${PlayerId.unwrap(pid0)}")
      )
    },
    test("a report counts the candidates its run left for a later run, as when its finds were declined") {
      for {
        _          <- seedDb
        _          <- ZIO.foreachDiscard(List(pid0, pid1, pid2))(seedPlayer)
        criteriaId <- seedCriteria(makeCriteria())
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Api, Times.t0, None, None, None)
        _ <- ZIO.foreachDiscard(
          List(pid0 -> CandidateOutcome.Invited, pid1 -> CandidateOutcome.Deferred, pid2 -> CandidateOutcome.Deferred)
        ) { (pid, outcome) =>
          RecruitmentCandidate.insertIfNew(RecruitmentCandidate(runId, pid, Times.t0, outcome, None, None, None))
        }
        run    <- RecruitmentRun.selectId(runId).someOrFail(new NoSuchElementException(s"run $runId"))
        report <- RecruitmentApp.report(run)
      } yield assertTrue(report.lines.contains("Evaluated: 3 | Invited: 1 | Held for a later run: 2"))
    },
    test("a report shows the criteria its run used, not the alias's latest") {
      for {
        _     <- seedDb
        ranOn <- seedCriteria(makeCriteria().copy(maxClubs = Some(40)))
        runId <- RecruitmentRun.insert(clubId, ranOn, RunTrigger.Cli, Times.t0, None, None, None)
        _ <- RecruitmentRun.update(
          RecruitmentRun(runId, clubId, ranOn, RunTrigger.Cli, Times.t0, Some(Times.t1), 0, None, None, None)
        )
        // The alias moves on after the run, as a later `set` would move it; `seedCriteria` stamps its row now.
        latest   <- RecruitmentCriteria.insert(makeCriteria().copy(maxClubs = Some(10)))
        _        <- RecruitmentAlias.insert(RecruitmentAlias(clubId, "default", Instant.now().plusSeconds(60), latest))
        aliasNow <- RecruitmentAlias.selectLatest(clubId, "default")
        run      <- RecruitmentRun.selectId(runId).someOrFail(new NoSuchElementException(s"run $runId"))
        report   <- RecruitmentApp.report(run)
      } yield assertTrue(
        aliasNow.exists(_.criteriaId == latest),
        report.lines.drop(2).takeWhile(_.nonEmpty) == List(
          "  maxClubs             40   in at most this many clubs",
          "  excludeSourceAdmins  yes  not an admin of a club being scouted"
        )
      )
    },
    test("a period report ends with everyone invited in the period, below the latest run's own figures") {
      for {
        _          <- seedDb
        _          <- ZIO.foreachDiscard(List(pid0, pid1, pid2))(seedPlayer)
        criteriaId <- seedCriteria(makeCriteria())
        others     <- seedNamedCriteria(clubId, "other", makeCriteria())
        _          <- runInviting(clubId, others, noon.minusSeconds(120), pid0)
        _          <- runInviting(clubId, criteriaId, noon.minusSeconds(60), pid1, pid2)
        plain      <- RecruitmentApp.latestReport(clubId, None, None).someOrFailException
        all        <- periodReportAt(noon, None, Lookback.Today)
        named      <- periodReportAt(noon, Some("other"), Lookback.Today)
      } yield assertTrue(
        plain.lines.contains("Evaluated: 2 | Invited: 2"),
        all.lines == plain.lines ++ List("", "Invited by runs since 2026-11-18 00:00 UTC: 3"),
        all.usernames == List(pid0, pid1, pid2).map(pid => s"player_${PlayerId.unwrap(pid)}"),
        named.lines.contains("Evaluated: 1 | Invited: 1"),
        named.lines.last == "Invited under \"other\" by runs since 2026-11-18 00:00 UTC: 1",
        named.usernames == List(s"player_${PlayerId.unwrap(pid0)}")
      )
    },
    test("a period report counts back from now, so one with no invites lists nobody, even if the latest run has some") {
      val nextMorning = Instant.parse("2026-11-19T08:00:00Z")
      for {
        _          <- seedDb
        _          <- seedPlayer(pid0)
        criteriaId <- seedCriteria(makeCriteria())
        _          <- runInviting(clubId, criteriaId, noon, pid0)
        today      <- periodReportAt(nextMorning, None, Lookback.Today)
        short      <- periodReportAt(nextMorning, None, Lookback.Hours(19))
        long       <- periodReportAt(nextMorning, None, Lookback.Hours(20))
      } yield assertTrue(
        today.lines.contains("Evaluated: 1 | Invited: 1"),
        today.lines.last == "Invited by runs since 2026-11-19 00:00 UTC: 0",
        today.usernames.isEmpty,
        short.usernames.isEmpty,
        long.lines.last == "Invited by runs since 2026-11-18 12:00 UTC: 1",
        long.usernames == List(s"player_${PlayerId.unwrap(pid0)}")
      )
    }
  )

  private def periodReportAt(now: Instant, aliasOption: Option[String], lookback: Lookback) =
    ZIO.withClock(SettableClock(new AtomicReference(now))) {
      RecruitmentApp.latestReport(clubId, aliasOption, Some(lookback)).someOrFailException
    }

  // ==========================================================================
  // Suite: Match ref writing
  // ==========================================================================

  private def suiteMatchRefWriting = suite("match ref writing")(
    test("player ref resolved via DB when club_match_board data exists") {
      val candidatePid = PlayerId(300)
      val responses = Map(
        s"club/$clubSlug"               -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members"       -> apiClubMembersJson(Nil),
        s"player/ref-db-player"         -> apiPlayerJson(candidatePid.value, "ref-db-player"),
        s"player/ref-db-player/matches" -> emptyPlayerMatchesJson
      )
      val criteria = makeCriteria()
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        _          <- seedPlayer(candidatePid)
        _          <- seedPlayer(PlayerId(999))
        _          <- seedMatchWithBoard(refMatchId, Some(clubId), candidatePid, PlayerId(999))
        client     <- fakeChessComClient(responses)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Instant.now(), None, None, None)
        _          <- evalCandidates(client, runId, List(Username("ref-db-player")), criteria)
        ref        <- PlayerMatchRef.selectId(candidatePid)
      } yield assertTrue(
        ref.isDefined,
        ref.get.matchId == refMatchId,
        ref.get.isTeam1,
        ref.get.boardIdx == 1
      )
    },
    test("player ref resolved via API when DB has no match data") {
      val candidatePid = PlayerId(301)
      val matchId      = 8002L
      val responses = Map(
        s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members" -> apiClubMembersJson(Nil),
        s"player/ref-api-player"  -> apiPlayerJson(candidatePid.value, "ref-api-player"),
        s"player/ref-api-player/matches" -> apiPlayerMatchesJsonWithFinished(
          finishedMatches = List((matchId, 3))
        ),
        s"match/$matchId" -> apiDailyMatchJson(
          matchId = matchId,
          team1Club = "alpha-club",
          team2Club = "beta-club",
          team1Players = List(("ref-api-player", 3)),
          team2Players = List(("opponent-x", 3))
        )
      )
      val criteria = makeCriteria()
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        client     <- fakeChessComClient(responses)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Instant.now(), None, None, None)
        _          <- evalCandidates(client, runId, List(Username("ref-api-player")), criteria)
        ref        <- PlayerMatchRef.selectId(candidatePid)
      } yield assertTrue(
        ref.isDefined,
        ref.get.matchId == ClubMatchId(matchId),
        ref.get.isTeam1,
        ref.get.boardIdx == 3
      )
    },
    test("club ref resolved via API during recruitment init") {
      val matchId = 8001L
      val responses = Map(
        s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members" -> apiClubMembersJson(Nil),
        s"club/$clubSlug/matches" -> apiClubMatchesJson(finishedIds = List(matchId)),
        s"match/$matchId" -> apiDailyMatchJson(
          matchId = matchId,
          team1Club = clubSlug.value,
          team2Club = "opponent-club",
          team1Players = List(("player-a", 1)),
          team2Players = List(("player-b", 1))
        ),
        "club/source-club"         -> apiClubJson(sourceClubId.value, "source-club"),
        "club/source-club/members" -> apiClubMembersJson(Nil)
      )
      val criteria = makeCriteria()
      for {
        _      <- seedDb
        _      <- seedCriteria(criteria)
        client <- fakeChessComClient(responses)
        _      <- runRecruit(client, sourceClubs = List(ClubSlug("source-club")))
        ref    <- ClubMatchRef.selectId(clubId)
      } yield assertTrue(
        ref.isDefined,
        ref.get.matchId == ClubMatchId(matchId),
        ref.get.isTeam1
      )
    },
    test("ref failure does not affect recruitment outcome") {
      val candidatePid = PlayerId(302)
      // Provide finished matches but NO match endpoint response → API fallback fails with 404
      val responses = Map(
        s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
        s"club/$clubSlug/members" -> apiClubMembersJson(Nil),
        s"player/ref-fail-player" -> apiPlayerJson(candidatePid.value, "ref-fail-player"),
        s"player/ref-fail-player/matches" -> apiPlayerMatchesJsonWithFinished(
          finishedMatches = List((9999L, 1))
        )
        // match/9999 intentionally missing → 404
      )
      val criteria = makeCriteria()
      for {
        _          <- seedDb
        criteriaId <- seedCriteria(criteria)
        client     <- fakeChessComClient(responses)
        runId      <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, Instant.now(), None, None, None)
        invited    <- evalCandidates(client, runId, List(Username("ref-fail-player")), criteria)
        ref        <- PlayerMatchRef.selectId(candidatePid)
      } yield assertTrue(
        invited.contains(Username("ref-fail-player")),
        ref.isEmpty
      )
    }
  )

  private val midnight = Instant.parse("2026-11-18T00:00:00Z")
  private val noon     = Instant.parse("2026-11-18T12:00:00Z")

  /** A run started at `startedAt` that invited `playerIds` then. */
  private def runInviting(clubId: ClubId, criteriaId: Long, startedAt: Instant, playerIds: PlayerId*) =
    for {
      runId <- RecruitmentRun.insert(clubId, criteriaId, RunTrigger.Cli, startedAt, None, None, None)
      _ <- ZIO.foreachDiscard(playerIds) { playerId =>
        RecruitmentCandidate.insertIfNew(
          RecruitmentCandidate(runId, playerId, startedAt, CandidateOutcome.Invited, None, None, None)
        )
      }
    } yield runId

  private def recruitFromSource(client: ChessComClient, lookbackOption: Option[Lookback]) =
    runRecruit(client, sourceClubs = List(ClubSlug("source-club")), target = Some(3), lookbackOption = lookbackOption)

  /** The heading a cumulative run logs over everyone it counts, then the names under it. */
  private def loggedTotal: UIO[List[String]] =
    ZTestLogger.logOutput.map { entries =>
      val total = entries.map(_.message()).toList.dropWhile(!_.startsWith("=== Invited by runs since"))
      total.take(1) ++ total.drop(1).takeWhile(_.startsWith("  "))
    }

  private def cumulativeResponses(candidate: String, playerId: Long) = Map(
    s"club/$clubSlug"         -> apiClubJson(clubId.value, clubSlug.value),
    s"club/$clubSlug/members" -> apiClubMembersJson(List(("existing", Times.t0.getEpochSecond))),
    "club/source-club"        -> apiClubJson(sourceClubId.value, "source-club"),
    "club/source-club/members" -> apiClubMembersJson(
      List(("existing", Times.t0.getEpochSecond), (candidate, Times.t0.getEpochSecond))
    ),
    "player/existing"    -> apiPlayerJson(199, "existing"),
    s"player/$candidate" -> apiPlayerJson(playerId, candidate)
  )

  // An app clock a test sets by hand. Elapsed time stays live: the client times its exchanges and paces its requests
  // with `nanoTime` and `currentTime`, and a jump there would read as a slow response.
  private final case class SettableClock(ref: AtomicReference[Instant]) extends Clock {
    def instant(implicit trace: Trace): UIO[Instant]                = ZIO.succeed(ref.get)
    def currentDateTime(implicit trace: Trace): UIO[OffsetDateTime] = instant.map(_.atOffset(ZoneOffset.UTC))
    def localDateTime(implicit trace: Trace): UIO[LocalDateTime] =
      instant.map(LocalDateTime.ofInstant(_, ZoneOffset.UTC))
    def javaClock(implicit trace: Trace): UIO[JClock]                    = Clock.ClockLive.javaClock
    def currentTime(unit: => TimeUnit)(implicit trace: Trace): UIO[Long] = Clock.ClockLive.currentTime(unit)
    def currentTime(unit: => ChronoUnit)(implicit trace: Trace, d: DummyImplicit): UIO[Long] =
      Clock.ClockLive.currentTime(unit)
    def nanoTime(implicit trace: Trace): UIO[Long]                         = Clock.ClockLive.nanoTime
    def scheduler(implicit trace: Trace): UIO[Scheduler]                   = Clock.ClockLive.scheduler
    def sleep(duration: => zio.Duration)(implicit trace: Trace): UIO[Unit] = Clock.ClockLive.sleep(duration)
  }
}
