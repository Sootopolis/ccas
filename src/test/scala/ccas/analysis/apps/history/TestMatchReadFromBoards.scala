package ccas.analysis.apps.history

import java.time.Duration
import java.util.concurrent.TimeUnit

import zio.{durationInt, ZIO}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import MatchFixture.{brokenPage, clearMatches, clubId, clubSlug, end1, fetchedAt, missingPage, playerNamed}

import ccas.analysis.apps.TestTimes.t0
import ccas.analysis.tables.*
import ccas.api.misc.enums.ClubMatchStatus
import ccas.api.misc.subtypes.{ClubMatchId, Username}
import ccas.utils.sql.{FreshSchemaLayer, HoldDataSource, PostgresClient}
import ccas.utils.sql.PostgresClient.withTransaction

/** What History takes from a match's boards while the match's own page fails (#682). */
object TestMatchReadFromBoards extends ZIOSpecDefault {

  /** Processes our club's queue with the match page answering `page` and its boards `boardPage`. */
  private def process(page: Response)(boardPage: Int => ZIO[PostgresClient, Throwable, Response]) =
    MatchFixture.process(page, profile = _ => missingPage)(boardPage)

  private def messagesFor(matchId: ClubMatchId) =
    ZTestLogger.logOutput.map(_.map(_.message()).filter(_.contains(s"Match $matchId: ")))

  override def spec: Spec[Any, Throwable] = (suite("a match read from its boards while its page fails")(
    test("takes new results from its boards, stays queued as BoardsRead and keeps its club_match row") {
      val fixture = MatchFixture(ClubMatchId(6821), boards = 1)
      for {
        _        <- fixture.seed(Set.empty)
        run      <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        results  <- fixture.storedGames(1)
        board    <- fixture.storedBoard(1)
        row      <- ClubMatch.selectId(fixture.matchId)
        status   <- fixture.pendingStatus
        read     <- run.ctx.matchesReadFromBoards.get
        failed   <- run.ctx.matchesFailed.get
        counted  <- run.ctx.matchesProcessed.get
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        results == fixture.wonBoth(1),
        board.contains(fixture.board(1).copy(team1ScoreX2 = 4)),
        row.contains(fixture.row),
        status.contains(PendingMatchStatus.BoardsRead),
        (read, failed, counted) == (1, 0, 0),
        messages.exists(_.contains("read 1 board instead"))
      )
    },
    test("requests only the boards missing a finished game or an end date") {
      val fixture = MatchFixture(ClubMatchId(6822), boards = 3)
      val undated = Set(fixture.won(2, true, Some(end1)), fixture.won(2, false, None))
      for {
        _       <- fixture.seed(fixture.wonBoth(1) ++ undated)
        run     <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        dated   <- fixture.storedGames(2)
        started <- fixture.storedGames(3)
      } yield assertTrue(
        run.boardsRequested == List(2, 3),
        dated == fixture.wonBoth(2),
        started == fixture.wonBoth(3)
      )
    },
    test("reads no board when the page is reported not found, rate limited or failing with a 500") {
      def outcome(id: Long, page: Response) = {
        val fixture = MatchFixture(ClubMatchId(id), boards = 1)
        for {
          _      <- fixture.seed(Set.empty)
          run    <- process(page)(n => ZIO.succeed(fixture.bothWon(n)))
          status <- fixture.pendingStatus
          row    <- ClubMatch.selectId(fixture.matchId)
        } yield (run.boardsRequested, status, row.map(_.status))
      }
      for {
        missing <- outcome(6823, missingPage)
        limited <- outcome(6824, Response.status(Status.TooManyRequests))
        failing <- outcome(6825, Response.status(Status.InternalServerError))
      } yield assertTrue(
        missing == (Nil, None, Some(ClubMatchStatus.Aborted)),
        limited == (Nil, Some(PendingMatchStatus.ApiError), Some(ClubMatchStatus.InProgress)),
        failing == (Nil, Some(PendingMatchStatus.ApiError), Some(ClubMatchStatus.InProgress))
      )
    },
    test("counts as failed when no boards are stored") {
      val fixture = MatchFixture(ClubMatchId(6826), boards = 0)
      for {
        _      <- fixture.seed(Set.empty)
        run    <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        status <- fixture.pendingStatus
        read   <- run.ctx.matchesReadFromBoards.get
        failed <- run.ctx.matchesFailed.get
      } yield assertTrue(status.contains(PendingMatchStatus.ApiError), (read, failed) == (0, 1))
    },
    test("a board reported not found leaves the match running and failed, with the other boards' results saved") {
      val fixture = MatchFixture(ClubMatchId(6827), boards = 2)
      for {
        _        <- fixture.seed(Set.empty)
        run      <- process(brokenPage)(n => ZIO.succeed(if (n == 1) missingPage else fixture.bothWon(n)))
        unread   <- fixture.storedGames(1)
        saved    <- fixture.storedGames(2)
        row      <- ClubMatch.selectId(fixture.matchId)
        status   <- fixture.pendingStatus
        read     <- run.ctx.matchesReadFromBoards.get
        failed   <- run.ctx.matchesFailed.get
        aborted  <- run.ctx.matchesAborted.get
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        unread == fixture.running(1),
        saved == fixture.wonBoth(2),
        row.contains(fixture.row),
        status.contains(PendingMatchStatus.ApiError),
        (read, failed, aborted) == (0, 1, 0),
        messages.exists(m => m.contains("board 1 (") && !m.contains("board 2 ("))
      )
    },
    test("a renamed player's result goes to the player stored, by the opponent's name or by a former one") {
      val fixture = MatchFixture(ClubMatchId(6828), boards = 2)
      val since   = t0.plus(Duration.ofDays(1))
      for {
        _ <- fixture.seed(Set.empty)
        // Board 1 shows a name we have never seen. Board 2 shows our player's former name, and an unseen opponent's.
        _      <- Player.updateCurrentState(playerNamed(fixture.oursId(2), Username("ours-renamed"), since))
        former <- PlayerName.selectPlayers(List(fixture.oursId(2)))
        _ <- process(brokenPage) { n =>
          ZIO.succeed {
            if (n == 1) { fixture.bothWon(1, Username("never-seen-1"), fixture.theirs(1)) }
            else { fixture.bothWon(2, fixture.ours(2), Username("never-seen-2")) }
          }
        }
        byOpponent <- fixture.storedGames(1)
        byFormer   <- fixture.storedGames(2)
        board1     <- fixture.storedBoard(1)
      } yield assertTrue(
        former.map(_.username) == List(fixture.ours(2), Username("ours-renamed")),
        byOpponent == fixture.wonBoth(1),
        byFormer == fixture.wonBoth(2),
        board1.flatMap(_.team1PlayerIdOption).contains(fixture.oursId(1))
      )
    },
    test("a board naming neither stored player changes nothing and counts as unread") {
      val fixture = MatchFixture(ClubMatchId(6829), boards = 1)
      for {
        _ <- fixture.seed(Set.empty)
        _ <- process(brokenPage)(_ => ZIO.succeed(fixture.bothWon(1, Username("stranger-1"), Username("stranger-2"))))
        games  <- fixture.storedGames(1)
        board  <- fixture.storedBoard(1)
        status <- fixture.pendingStatus
      } yield assertTrue(
        games == fixture.running(1),
        board.contains(fixture.board(1)),
        status.contains(PendingMatchStatus.ApiError)
      )
    },
    test("a read of the match page that lands while the boards are fetched is kept, and the match counts as failed") {
      val fixture = MatchFixture(ClubMatchId(6830), boards = 1)
      // Told apart from the board's page, on which we won both games.
      val newer = fixture.board(1).copy(team1FairPlay = true, team2ScoreX2 = 4)
      for {
        _ <- fixture.seed(Set.empty)
        run <- process(brokenPage) { n =>
          ClubMatch.upsert(fixture.row.copy(fetchedAt = fetchedAt.plusSeconds(60))) *>
            ClubMatchBoard.updateResult(newer).as(fixture.bothWon(n))
        }
        board    <- fixture.storedBoard(1)
        games    <- fixture.storedGames(1)
        status   <- fixture.pendingStatus
        read     <- run.ctx.matchesReadFromBoards.get
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        board.contains(newer),
        games == fixture.running(1),
        (status, read) == (Some(PendingMatchStatus.ApiError), 0),
        messages.exists(_.contains("another run read it")) && !messages.exists(_.contains("read 1 board instead"))
      )
    },
    test("a read of the match page that starts while the boards are being saved waits, and is kept") {
      val fixture = MatchFixture(ClubMatchId(6834), boards = 1)
      val newer   = fixture.board(1).copy(team1FairPlay = true, team2ScoreX2 = 4)
      val pageRead = withTransaction {
        ClubMatch.upsert(fixture.row.copy(fetchedAt = fetchedAt.plusSeconds(60))) *> ClubMatchBoard.updateResult(newer)
      }
      for {
        _    <- fixture.seed(Set.empty)
        base <- ZIO.service[PostgresClient]
        (holding, holdDs) = HoldDataSource.rig(base, _.contains("FOR UPDATE"), HoldDataSource.At.AfterExecute)
        boardsRead <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
          .updateService[PostgresClient](_ => holding)
          .fork
        held <- ZIO.attemptBlocking(holdDs.reached.await(30, TimeUnit.SECONDS))
        // Time enough to finish, were it not made to wait for the save's lock.
        reading <- pageRead.fork
        early   <- reading.await.timeout(500.millis).ensuring(ZIO.succeed(holdDs.release.countDown()))
        _       <- boardsRead.join *> reading.join
        board   <- fixture.storedBoard(1)
      } yield assertTrue(held, early.isEmpty, board.contains(newer))
    },
    test("leaves the queue once its page answers with the same scores, without requesting its boards again") {
      val fixture = MatchFixture(ClubMatchId(6831), boards = 1)
      for {
        _        <- fixture.seed(Set.empty)
        _        <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        _        <- HistoryPendingMatch.resetStatuses(clubId)
        answered <- process(fixture.page(wonOn = Set(1), removed = Nil))(n => ZIO.succeed(fixture.bothWon(n)))
        status   <- fixture.pendingStatus
        row      <- ClubMatch.selectId(fixture.matchId)
        results  <- fixture.storedGames(1)
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        !messages.exists(_.contains("shows no result")),
        answered.boardsRequested.isEmpty,
        status.isEmpty,
        row.exists(r => r.team1ScoreX2 == 4 && r.fetchedAt.isAfter(fetchedAt)),
        results == fixture.wonBoth(1)
      )
    },
    test("a stored result the recovered match page does not have yet is kept, with a warning") {
      val fixture = MatchFixture(ClubMatchId(6836), boards = 1)
      for {
        _        <- fixture.seed(Set.empty)
        _        <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        _        <- HistoryPendingMatch.resetStatuses(clubId)
        answered <- process(fixture.page(wonOn = Set.empty, removed = Nil))(n => ZIO.succeed(fixture.bothWon(n)))
        results  <- fixture.storedGames(1)
        board    <- fixture.storedBoard(1)
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        answered.boardsRequested.isEmpty,
        results == fixture.wonBoth(1),
        board.contains(fixture.board(1).copy(team1ScoreX2 = 4)),
        messages.count(_.contains("no result for a game stored as finished on board 1; kept")) == 1
      )
    },
    test("a match read from all its boards logs how many, not which") {
      val fixture = MatchFixture(ClubMatchId(6837), boards = 2)
      for {
        _        <- fixture.seed(Set.empty)
        _        <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(messages.count(_.contains("; read 2 boards instead;")) == 1)
    },
    test("a removal that its board's score could not show is stored once the match page answers") {
      val fixture = MatchFixture(ClubMatchId(6835), boards = 1)
      for {
        _      <- fixture.seed(Set.empty)
        _      <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        before <- fixture.storedBoard(1)
        _      <- HistoryPendingMatch.resetStatuses(clubId)
        _ <- process(fixture.page(wonOn = Set(1), removed = List(fixture.theirs(1)))) { n =>
          ZIO.succeed(fixture.bothWon(n))
        }
        after  <- fixture.storedBoard(1)
        status <- fixture.pendingStatus
      } yield assertTrue(
        before.contains(fixture.board(1).copy(team1ScoreX2 = 4)),
        after.contains(fixture.board(1).copy(team1ScoreX2 = 4, team2FairPlay = true)),
        status.isEmpty
      )
    },
    test("the run's summary counts matches read from their boards apart from failed ones") {
      val read     = MatchFixture(ClubMatchId(6832), boards = 1)
      val noBoards = MatchFixture(ClubMatchId(6833), boards = 0)
      for {
        _ <- read.seed(Set.empty) *> noBoards.seed(Set.empty)
        _ <- MatchFixture.runHistory(brokenPage, HistoryTestSupport.plainRun(clubSlug)) { n =>
          ZIO.succeed(read.bothWon(n))
        }
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(
        logged.exists(_.contains("failed: 1 | read from boards: 1 |")),
        logged.contains("Boards requested: 1")
      )
    }
  ) @@ TestAspect.before(clearMatches)).provideShared(
    FreshSchemaLayer("test_match_read_from_boards", Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock
}
