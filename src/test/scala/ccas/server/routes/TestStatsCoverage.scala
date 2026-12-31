package ccas.server.routes

import java.time.{Duration, Instant}

import zio.{RIO, Scope, ZIO}
import zio.test.{assertTrue, Spec, TestAspect, TestClock, ZIOSpecDefault}

import ccas.analysis.apps.{ClubQuery, NamedClub}
import ccas.analysis.apps.stats.StatsCoverage
import ccas.analysis.tables.*
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.misc.enums.{BoardGameWinner, ClubMatchStatus, GameResultDetail, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug}
import ccas.server.ServerTables
import ccas.server.jobs.{JobKind, JobRun, JobRunStatus}
import ccas.utils.client.{ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient, TestDbCleanup}

/** What `GET /api/stats` says of how far History has read a club's matches (#646). */
object TestStatsCoverage extends ZIOSpecDefault {

  private val club  = NamedClub(ClubId(1), ClubSlug("team-alpha"))
  private val other = NamedClub(ClubId(2), ClubSlug("team-beta"))

  // The period asked for, when its games have settled, and a day after that for runs and reads.
  private val since    = Instant.parse("2026-02-01T00:00:00Z")
  private val until    = Instant.parse("2026-03-01T00:00:00Z")
  private val settled  = until.plus(Duration.ofHours(12))
  private val dayAfter = settled.plus(Duration.ofDays(1))
  private val now      = settled.plus(Duration.ofDays(30))

  private val matchId = ClubMatchId(101L)

  private val clear: RIO[PostgresClient, Unit] =
    TestDbCleanup.clearHistoryPendingMatches *> TestDbCleanup.clearMatches *> TestDbCleanup.clearJobRuns

  private val seedClubs: RIO[PostgresClient, Unit] =
    ZIO.foreachDiscard(List(club, other)) { c =>
      Club.upsert(Club(c.clubId, since, c.slug, c.slug.value, None, None, None, None)) *>
        ManagedClub.markManaged(c.clubId, since)
    }

  private def job(status: JobRunStatus, startedAt: Instant): JobRun =
    JobRun(
      id = JobRunId.generate(),
      kind = JobKind.History,
      clubIdOption = Some(club.clubId),
      trigger = RunTrigger.Cli,
      status = status,
      params = None,
      startedAt = startedAt,
      completedAt = Option.when(status != JobRunStatus.Running)(startedAt.plusSeconds(60)),
      error = None
    )

  private def completed(startedAt: Instant): JobRun = job(JobRunStatus.Completed, startedAt)

  private def stored(fetchedAt: Instant): ClubMatch =
    ClubMatch(
      matchId = matchId,
      name = s"Match $matchId",
      status = ClubMatchStatus.InProgress,
      timeClass = TimeClass.Daily,
      startTime = Some(since),
      endTime = None,
      boards = 1,
      team1ClubIdOption = Some(club.clubId),
      team1ScoreX2 = 0,
      team2ClubIdOption = Some(other.clubId),
      team2ScoreX2 = 0,
      fetchedAt = fetchedAt,
      processedBodyHash = None
    )

  private def queue(clubId: ClubId, status: PendingMatchStatus): RIO[PostgresClient, Unit] =
    HistoryPendingMatch.insertBatch(List(HistoryPendingMatch(clubId, matchId))) *>
      HistoryPendingMatch.updateStatus(clubId, matchId, status).unit

  private val board: ClubMatchBoard = ClubMatchBoard(matchId, 1, None, false, None, false, 2, 0)

  /** A game of `board` we won, stored without its end date. */
  private val undatedWin: ClubMatchGame =
    ClubMatchGame(
      matchId = matchId,
      board = 1,
      team1IsWhite = true,
      gameIdOption = None,
      startTime = None,
      endTime = None,
      winner = Some(BoardGameWinner.Team1),
      detail = Some(GameResultDetail.Resigned),
      team1Rating = None,
      team2Rating = None
    )

  private def ask(
    sinceOption: Option[Instant],
    untilOption: Option[Instant]
  ): RIO[Scope & ChessComClient & PostgresClient, StatsCoverage] =
    TestStatsRoutes
      .ask(ClubQuery.BySlug(club.slug), sinceOption.map(_.toString), untilOption.map(_.toString))
      .flatMap(TestStatsRoutes.result)
      .flatMap(answered => ZIO.fromOption(answered.resultOption).orElseFail(IllegalStateException("no figures")))
      .map(_.coverage)

  private val askPeriod  = ask(Some(since), Some(until))
  private val askAllTime = ask(None, None)

  /** The unread matches of the period, with `run` completed and one match of ours queued as `status`, last read at
    * `fetchedAt`.
    */
  private def unreadWhen(run: Instant, status: PendingMatchStatus, fetchedAt: Instant) =
    for {
      _        <- clear
      _        <- JobRun.insert(completed(run))
      _        <- ClubMatch.upsert(stored(fetchedAt))
      _        <- queue(club.clubId, status)
      coverage <- askPeriod
    } yield coverage.unreadMatches

  override def spec: Spec[Any, Throwable] = (suite("TestStatsCoverage")(
    test("a period is covered once a completed run started 12 hours after its end, and not a second sooner") {
      for {
        _       <- JobRun.insert(completed(settled.minusSeconds(1)))
        tooSoon <- askPeriod
        _       <- JobRun.insert(completed(settled))
        onTime  <- askPeriod
      } yield assertTrue(!tooSoon.covered, !tooSoon.reachesEnd, onTime.covered)
    },
    test("a failed, cancelled or running History job covers nothing, nor does another club's or another kind of job") {
      val none = List(
        job(JobRunStatus.Failed, dayAfter),
        job(JobRunStatus.Cancelled, dayAfter),
        job(JobRunStatus.Running, dayAfter),
        completed(dayAfter).copy(clubIdOption = Some(other.clubId)),
        completed(dayAfter).copy(kind = JobKind.Membership)
      )
      for {
        _       <- ZIO.foreachDiscard(none)(JobRun.insert)
        period  <- askPeriod
        allTime <- askAllTime
      } yield assertTrue(
        !period.covered,
        !allTime.covered,
        period.lastRunStartedAtOption.isEmpty,
        allTime.completeToOption.isEmpty
      )
    },
    test("a queued match last read 12 hours after the period's end is not unread, whatever its status") {
      val statuses = List(PendingMatchStatus.New, PendingMatchStatus.ApiError, PendingMatchStatus.Unidentified)
      for {
        onTime  <- ZIO.foreach(statuses)(unreadWhen(dayAfter, _, fetchedAt = settled))
        tooSoon <- ZIO.foreach(statuses)(unreadWhen(dayAfter, _, fetchedAt = settled.minusSeconds(1)))
      } yield assertTrue(onTime.forall(_.isEmpty), tooSoon.forall(_ == List(matchId)))
    },
    test("a match queued again by a cancelled run is not unread if the last completed run read it") {
      for {
        _          <- JobRun.insert(completed(dayAfter))
        _          <- JobRun.insert(job(JobRunStatus.Cancelled, dayAfter.plus(Duration.ofDays(1))))
        _          <- queue(club.clubId, PendingMatchStatus.New)
        _          <- ClubMatch.upsert(stored(dayAfter))
        readByRun  <- askAllTime
        _          <- ClubMatch.upsert(stored(dayAfter.minusSeconds(1)))
        readBefore <- askAllTime
      } yield assertTrue(readByRun.covered, readBefore.unreadMatches == List(matchId), !readBefore.covered)
    },
    test("in a period the last completed run stops short of, only a match that run did not read is unread") {
      val short = until.minus(Duration.ofDays(5))
      for {
        readByRun  <- unreadWhen(short, PendingMatchStatus.New, fetchedAt = short)
        readBefore <- unreadWhen(short, PendingMatchStatus.New, fetchedAt = short.minusSeconds(1))
      } yield assertTrue(readByRun.isEmpty, readBefore == List(matchId))
    },
    test("a match read from its boards is not unread, and one that failed since the period's end is") {
      for {
        boards <- unreadWhen(dayAfter, PendingMatchStatus.BoardsRead, fetchedAt = since)
        failed <- unreadWhen(dayAfter, PendingMatchStatus.ApiError, fetchedAt = since)
      } yield assertTrue(boards.isEmpty, failed == List(matchId))
    },
    test("a queued match never stored, or stored without the club on either side, is unread") {
      val sides = List((Some(club.clubId), None), (None, Some(club.clubId)), (None, Some(other.clubId)))
      for {
        _           <- JobRun.insert(completed(dayAfter))
        _           <- queue(club.clubId, PendingMatchStatus.Unidentified)
        neverStored <- askPeriod
        bySide <- ZIO.foreach(sides) { case (team1, team2) =>
          TestDbCleanup.clearMatches *>
            ClubMatch.upsert(stored(dayAfter).copy(team1ClubIdOption = team1, team2ClubIdOption = team2)) *>
            askPeriod.map(_.unreadMatches)
        }
        // Still stored without the club, so its boards are in no figures, though they were read.
        _          <- queue(club.clubId, PendingMatchStatus.BoardsRead)
        boardsRead <- askPeriod
      } yield assertTrue(
        neverStored.unreadMatches == List(matchId),
        bySide == List(Nil, Nil, List(matchId)),
        boardsRead.unreadMatches == List(matchId)
      )
    },
    test("a queued match stored as finished is not unread, however long ago it was read") {
      for {
        _        <- JobRun.insert(completed(dayAfter))
        _        <- queue(club.clubId, PendingMatchStatus.New)
        _        <- ClubMatch.upsert(stored(since).copy(status = ClubMatchStatus.Finished, endTime = Some(since)))
        coverage <- askAllTime
      } yield assertTrue(coverage.covered)
    },
    test("a queued match that starts once the period has ended is not unread for it, but is all-time") {
      def ask(startTimeOption: Option[Instant]) =
        ClubMatch.upsert(
          stored(since).copy(status = ClubMatchStatus.Registration, startTime = startTimeOption)
        ) *> (askPeriod <*> askAllTime).map((period, allTime) => (period.unreadMatches, allTime.unreadMatches))
      for {
        _       <- JobRun.insert(completed(dayAfter))
        _       <- queue(club.clubId, PendingMatchStatus.ApiError)
        after   <- ask(Some(until))
        before  <- ask(Some(until.minusSeconds(1)))
        unknown <- ask(None)
      } yield assertTrue(
        after == (Nil, List(matchId)),
        before == (List(matchId), List(matchId)),
        unknown == (List(matchId), List(matchId))
      )
    },
    test("a running match with a result but no end date for it is unread for a period it could be in, not all-time") {
      for {
        _       <- JobRun.insert(completed(dayAfter))
        _       <- ClubMatch.upsert(stored(dayAfter))
        _       <- ClubMatchBoard.insertBatch(List(board))
        _       <- ClubMatchGame.insertBatch(List(undatedWin))
        undated <- askPeriod
        allTime <- askAllTime
        _       <- ClubMatch.upsert(stored(dayAfter).copy(startTime = Some(until)))
        tooLate <- askPeriod
        _       <- TestDbCleanup.clearMatches *> ClubMatch.upsert(stored(dayAfter))
        _       <- ClubMatchBoard.insertBatch(List(board))
        _       <- ClubMatchGame.insertBatch(List(undatedWin.copy(endTime = Some(since.getEpochSecond))))
        dated   <- askPeriod
      } yield assertTrue(undated.unreadMatches == List(matchId), allTime.covered, tooLate.covered, dated.covered)
    },
    test("a finished match with an undated result leaves a period it ran across uncovered, not all-time") {
      val finished = stored(dayAfter).copy(status = ClubMatchStatus.Finished, endTime = Some(until))
      for {
        _       <- JobRun.insert(completed(dayAfter))
        _       <- ClubMatch.upsert(finished)
        _       <- ClubMatchBoard.insertBatch(List(board))
        _       <- ClubMatchGame.insertBatch(List(undatedWin))
        across  <- askPeriod
        allTime <- askAllTime
        _       <- ClubMatch.upsert(finished.copy(endTime = Some(until.minusSeconds(1))))
        inside  <- askPeriod
      } yield assertTrue(
        across.undatedMatches == List(matchId),
        across.unreadMatches.isEmpty,
        across.reachesEnd,
        !across.covered,
        allTime.covered,
        inside.covered
      )
    },
    test("a match only another club has queued is never unread") {
      for {
        _        <- JobRun.insert(completed(dayAfter))
        _        <- queue(other.clubId, PendingMatchStatus.New)
        coverage <- askPeriod
      } yield assertTrue(coverage.covered)
    },
    test("all-time is complete to 12 hours before the last completed run started") {
      for {
        _        <- ZIO.foreachDiscard(List(dayAfter, settled, until))(startedAt => JobRun.insert(completed(startedAt)))
        coverage <- askAllTime
      } yield assertTrue(
        coverage.covered,
        coverage.completeToOption.contains(dayAfter.minus(Duration.ofHours(12)))
      )
    },
    test("the club's History job in progress is named, and no other club's or kind's") {
      val running = job(JobRunStatus.Running, dayAfter)
      for {
        _ <- JobRun.insert(
          job(JobRunStatus.Running, dayAfter).copy(clubIdOption = Some(other.clubId))
        )
        _     <- JobRun.insert(job(JobRunStatus.Running, dayAfter).copy(kind = JobKind.Membership))
        none  <- askPeriod
        _     <- JobRun.insert(running)
        named <- askPeriod
      } yield assertTrue(
        none.runningJobIdOption.isEmpty,
        named.runningJobIdOption.contains(JobRunId.unwrap(running.id))
      )
    }
  ) @@ TestAspect.before(clear *> TestClock.setTime(now))).provideShared(
    FreshSchemaLayer(schema = "test_stats_coverage", onInit = ServerTables.ensureTables *> seedClubs),
    TestChessComClientSupport.dummyLayer,
    Scope.default
  ) @@ TestAspect.sequential
}
