package ccas.analysis.apps.history

import java.time.{Duration, Instant}
import java.util.concurrent.TimeUnit

import com.augustnagro.magnum.sql
import zio.{durationInt, Ref, ZEnvironment, ZIO}
import zio.http.*
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault, ZTestLogger}

import ccas.analysis.apps.TestTimes.t0
import ccas.analysis.apps.history.HistoryUtils.ProcessingContext
import ccas.analysis.apps.recruitment.RecruitmentTestSupport.{
  apiClubJson,
  apiClubMembersJson,
  emptyClubMatchesJson,
  emptyPlayerMatchesJson
}
import ccas.analysis.tables.*
import ccas.api.misc.enums.{BoardGameWinner, ClubMatchStatus, GameResultDetail, PlayerStatusCategory, TimeClass}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.ProgressDisplay
import ccas.utils.client.{ChessComClient, TestChessComClientSupport}
import ccas.utils.sql.{FreshSchemaLayer, HoldDataSource, PostgresClient, TestDbCleanup}
import ccas.utils.sql.PostgresClient.{connectZIO, withTransaction}

/** What History takes from a match's boards while the match's own page fails (#682). */
object TestMatchReadFromBoards extends ZIOSpecDefault {

  private val clubId       = ClubId(682)
  private val clubSlug     = ClubSlug("boards-test-club")
  private val opponentId   = ClubId(683)
  private val opponentSlug = ClubSlug("boards-test-opponent")

  private val fetchedAt = t0.plus(Duration.ofDays(1))
  private val end1      = t0.plus(Duration.ofDays(2)).getEpochSecond
  private val end2      = t0.plus(Duration.ofDays(3)).getEpochSecond

  private val brokenPage  = Response.json(TestChessComClientSupport.internalErrorBody).status(Status.NotFound)
  private val missingPage = Response.json(TestChessComClientSupport.reportedNotFoundBody).status(Status.NotFound)

  /** A running match with `boards` boards, each between a player of ours, as team 1, and an opponent. */
  private final case class Fixture(matchId: ClubMatchId, boards: Int) {
    private val base = ClubMatchId.unwrap(matchId)

    def ours(board: Int): Username        = Username(s"ours-$base-$board")
    def theirs(board: Int): Username      = Username(s"theirs-$base-$board")
    def oursId(board: Int): PlayerId      = PlayerId(base * 100 + board * 2)
    def theirsId(board: Int): PlayerId    = PlayerId(base * 100 + board * 2 + 1)
    def oursIsWhiteId(board: Int): Long   = base * 100 + board * 2
    def theirsIsWhiteId(board: Int): Long = base * 100 + board * 2 + 1

    val row: ClubMatch = ClubMatch(
      matchId = matchId,
      name = s"Match $matchId",
      status = ClubMatchStatus.InProgress,
      timeClass = TimeClass.Daily,
      startTime = Some(t0),
      endTime = None,
      boards = boards.toShort,
      team1ClubIdOption = Some(clubId),
      team1ScoreX2 = 0,
      team2ClubIdOption = Some(opponentId),
      team2ScoreX2 = 0,
      fetchedAt = fetchedAt,
      processedBodyHash = None
    )

    def board(number: Int): ClubMatchBoard = ClubMatchBoard(
      matchId = matchId,
      board = number.toShort,
      team1PlayerIdOption = Some(oursId(number)),
      team1FairPlay = false,
      team2PlayerIdOption = Some(theirsId(number)),
      team2FairPlay = false,
      team1ScoreX2 = 0,
      team2ScoreX2 = 0
    )

    def game(board: Int, oursIsWhite: Boolean): ClubMatchGame = ClubMatchGame(
      matchId = matchId,
      board = board.toShort,
      team1IsWhite = oursIsWhite,
      gameIdOption = Some(if (oursIsWhite) oursIsWhiteId(board) else theirsIsWhiteId(board)),
      startTime = Some(t0.getEpochSecond),
      endTime = None,
      winner = None,
      detail = None,
      team1Rating = None,
      team2Rating = None
    )

    def won(board: Int, oursIsWhite: Boolean, endTime: Option[Long]): ClubMatchGame =
      game(board, oursIsWhite).copy(
        endTime = endTime,
        winner = Some(BoardGameWinner.Team1),
        detail = Some(GameResultDetail.Resigned)
      )

    /** The match as stored, queued for our club, every game still running except those in `games`. */
    def seed(games: List[ClubMatchGame]): ZIO[PostgresClient, Throwable, Unit] = {
      val numbers = (1 to boards).toList
      val players = numbers.flatMap(n => List(oursId(n) -> ours(n), theirsId(n) -> theirs(n)))
      val running = for {
        number      <- numbers
        oursIsWhite <- List(true, false)
        if !games.exists(g => g.board == number.toShort && g.team1IsWhite == oursIsWhite)
      } yield game(number, oursIsWhite)
      for {
        _ <- Club.upsert(Club(clubId, t0, clubSlug, "Ours", None, None, None))
        _ <- Club.upsert(Club(opponentId, t0, opponentSlug, "Theirs", None, None, None))
        _ <- ZIO.foreachDiscard(players)((id, name) => Player.insertIfNew(playerNamed(id, name, t0)))
        _ <- ClubMatch.upsert(row)
        _ <- ClubMatchBoard.insertBatch(numbers.map(board))
        _ <- ClubMatchGame.insertBatch(games ++ running)
        _ <- HistoryPendingMatch.insertBatch(List(HistoryPendingMatch(clubId, matchId, isLive = false)))
      } yield ()
    }

    /** A board's page on which we won both games, under these names. */
    def bothWon(board: Int, ourName: Username, theirName: Username): Response = {
      def finished(id: Long, white: Username, black: Username, whiteWon: Boolean, end: Long) = {
        def side(name: Username, won: Boolean) =
          s"""{"username": "$name", "rating": 1500, "result": "${if (won) "win" else "resigned"}",
             "@id": "https://api.chess.com/pub/player/$name"}"""
        s"""{"white": ${side(white, whiteWon)}, "black": ${side(black, !whiteWon)},
           "url": "https://www.chess.com/game/daily/$id", "fen": "", "start_time": ${t0.getEpochSecond},
           "end_time": $end, "time_control": "1/259200", "rated": true}"""
      }
      val asWhite = finished(oursIsWhiteId(board), ourName, theirName, whiteWon = true, end1)
      val asBlack = finished(theirsIsWhiteId(board), theirName, ourName, whiteWon = false, end2)
      Response.json(s"""{"board_scores": {"$ourName": 2, "$theirName": 0}, "games": [$asWhite, $asBlack]}""")
    }

    def bothWon(board: Int): Response = bothWon(board, ours(board), theirs(board))

    /** The match's own page once it answers, with both games of every board won by us, whoever of theirs is `removed`. */
    def page(removed: List[Username]): Response = matchPage(finished = true, removed)

    /** The match's own page while it has no results yet. */
    def pageWithoutResults: Response = matchPage(finished = false, removed = Nil)

    private def matchPage(finished: Boolean, removed: List[Username]): Response = {
      def team(slug: ClubSlug, score: Int, name: Int => Username, result: String, removed: List[Username]) = {
        val removals = removed.map(name => s""""$name"""")
        val players = (1 to boards).map { n =>
          s"""{"username": "${name(n)}", "stats": "https://api.chess.com/pub/player/${name(n)}/stats",
             ${if (finished) s""""played_as_white": "$result", "played_as_black": "$result",""" else ""}
             "board": "https://api.chess.com/pub/match/$matchId/$n"}"""
        }
        s"""{"@id": "https://api.chess.com/pub/club/$slug", "name": "$slug", "url": "https://www.chess.com/club/$slug",
           "score": $score, "players": [${players.mkString(",")}], "fair_play_removals": [${removals.mkString(",")}]}"""
      }
      Response.json(
        s"""{"@id": "https://api.chess.com/pub/match/$matchId", "name": "Match $matchId",
           "url": "https://www.chess.com/club/matches/$matchId", "start_time": ${t0.getEpochSecond},
           "status": "in_progress", "boards": $boards,
           "settings": {"rules": "chess", "time_class": "daily", "time_control": "1/259200", "min_required_games": 0},
           "teams": {"team1": ${team(clubSlug, boards * 2, ours, "win", Nil)},
                     "team2": ${team(opponentSlug, 0, theirs, "resigned", removed)}}}"""
      )
    }

    def storedBoard(number: Int): ZIO[PostgresClient, Throwable, Option[ClubMatchBoard]] =
      ClubMatchBoard.selectMatch(matchId).map(_.find(_.board == number.toShort))

    def storedGames(number: Int): ZIO[PostgresClient, Throwable, Set[ClubMatchGame]] =
      ClubMatchGame.selectMatch(matchId).map(_.filter(_.board == number.toShort).toSet)

    /** Each game of a board as (we had White, game id, end, winner). */
    def results(number: Int) =
      storedGames(number).map(_.map(g => (g.team1IsWhite, g.gameIdOption, g.endTime, g.winner)))

    /** What [[results]] gives for a board stored from [[bothWon]]. */
    def bothWonResults(number: Int) = Set(
      (true, Some(oursIsWhiteId(number)), Some(end1), Some(BoardGameWinner.Team1)),
      (false, Some(theirsIsWhiteId(number)), Some(end2), Some(BoardGameWinner.Team1))
    )

    def pendingStatus: ZIO[PostgresClient, Throwable, Option[PendingMatchStatus]] =
      HistoryPendingMatch.selectClub(clubId).map(_.find(_.matchId == matchId).map(_.status))
  }

  private def playerNamed(id: PlayerId, name: Username, since: Instant) =
    Player(id, since, name, PlayerStatusCategory.Active, None, since)

  private final case class Run(ctx: ProcessingContext, boardsRequested: List[Int])

  /** Processes our club's queue with the match page answering `page` and its boards `boardPage`. */
  private def process(page: Response)(boardPage: Int => ZIO[PostgresClient, Throwable, Response]) =
    ZIO.scoped {
      for {
        env      <- ZIO.environment[PostgresClient]
        requests <- Ref.make(List.empty[Int])
        routes = Routes(
          Method.GET / "pub" / "match" / long("matchId") -> handler((_: Long, _: Request) => page),
          Method.GET / "pub" / "match" / long("matchId") / int("board") -> handler { (_: Long, board: Int, _: Request) =>
            requests.update(_ :+ board) *> boardPage(board).provideEnvironment(env).orDie
          }
        )
        // `makeClient`, for its short retries: `fakeClient` backs off for seconds.
        (client, _, _) <- TestChessComClientSupport.makeClient(
          handler = request => ZIO.scoped(routes.runZIO(request)),
          cooldown = 10.millis,
          retryBase = 1.milli,
          max429Retries = 1
        )
        ctx <- ProcessingContext.make(client, clubId, clubSlug, Map.empty, Set.empty)
        _ <- HistoryProcessing.processWaves(ctx, Set.empty)
          .provideSomeEnvironment[PostgresClient](_.add[ProgressDisplay](ProgressDisplay.make(enabled = false)))
        requested <- requests.get
      } yield Run(ctx, requested.sorted)
    }

  // A run takes up every match its club has queued or stored as running, so each test starts without any.
  private val clearMatches =
    connectZIO(sql"DELETE FROM history_pending_match".update.run()) *> TestDbCleanup.clearMatches

  private def messagesFor(matchId: ClubMatchId) =
    ZTestLogger.logOutput.map(_.map(_.message()).filter(_.contains(s"Match $matchId: ")))

  override def spec: Spec[Any, Throwable] = (suite("a match read from its boards while its page fails")(
    test("takes new results from its boards, stays queued as BoardsRead and keeps its club_match row") {
      val fixture = Fixture(ClubMatchId(6821), boards = 1)
      for {
        _        <- fixture.seed(Nil)
        run      <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        results  <- fixture.results(1)
        board    <- fixture.storedBoard(1)
        row      <- ClubMatch.selectId(fixture.matchId)
        status   <- fixture.pendingStatus
        read     <- run.ctx.matchesReadFromBoards.get
        failed   <- run.ctx.matchesFailed.get
        counted  <- run.ctx.matchesProcessed.get
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        results == fixture.bothWonResults(1),
        board.contains(fixture.board(1).copy(team1ScoreX2 = 4)),
        row.contains(fixture.row),
        status.contains(PendingMatchStatus.BoardsRead),
        (read, failed, counted) == (1, 0, 0),
        messages.exists(_.contains("read board 1 instead"))
      )
    },
    test("requests only the boards missing a finished game or an end date") {
      val fixture = Fixture(ClubMatchId(6822), boards = 3)
      val settled = List(fixture.won(1, true, Some(end1)), fixture.won(1, false, Some(end2)))
      val undated = List(fixture.won(2, true, Some(end1)), fixture.won(2, false, None))
      for {
        _       <- fixture.seed(settled ++ undated)
        run     <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        dated   <- fixture.results(2)
        started <- fixture.results(3)
      } yield assertTrue(
        run.boardsRequested == List(2, 3),
        dated == fixture.bothWonResults(2),
        started == fixture.bothWonResults(3)
      )
    },
    test("reads no board when the page is reported not found, rate limited or failing with a 500") {
      def outcome(id: Long, page: Response) = {
        val fixture = Fixture(ClubMatchId(id), boards = 1)
        for {
          _      <- fixture.seed(Nil)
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
      val fixture = Fixture(ClubMatchId(6826), boards = 0)
      for {
        _      <- fixture.seed(Nil)
        run    <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        status <- fixture.pendingStatus
        read   <- run.ctx.matchesReadFromBoards.get
        failed <- run.ctx.matchesFailed.get
      } yield assertTrue(status.contains(PendingMatchStatus.ApiError), (read, failed) == (0, 1))
    },
    test("a board reported not found leaves the match running and failed, with the other boards' results saved") {
      val fixture = Fixture(ClubMatchId(6827), boards = 2)
      for {
        _        <- fixture.seed(Nil)
        run      <- process(brokenPage)(n => ZIO.succeed(if (n == 1) missingPage else fixture.bothWon(n)))
        unread   <- fixture.storedGames(1)
        saved    <- fixture.results(2)
        row      <- ClubMatch.selectId(fixture.matchId)
        status   <- fixture.pendingStatus
        read     <- run.ctx.matchesReadFromBoards.get
        failed   <- run.ctx.matchesFailed.get
        aborted  <- run.ctx.matchesAborted.get
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        unread == Set(fixture.game(1, true), fixture.game(1, false)),
        saved == fixture.bothWonResults(2),
        row.contains(fixture.row),
        status.contains(PendingMatchStatus.ApiError),
        (read, failed, aborted) == (0, 1, 0),
        messages.exists(m => m.contains("board 1 (") && !m.contains("board 2 ("))
      )
    },
    test("a renamed player's result goes to the player stored, by the opponent's name or by a former one") {
      val fixture = Fixture(ClubMatchId(6828), boards = 2)
      val since   = t0.plus(Duration.ofDays(1))
      for {
        _ <- fixture.seed(Nil)
        // Board 1 shows a name we have never seen. Board 2 shows our player's former name, and an unseen opponent's.
        _      <- Player.updateCurrentState(playerNamed(fixture.oursId(2), Username("ours-renamed"), since))
        former <- PlayerName.selectPlayers(List(fixture.oursId(2)))
        _ <- process(brokenPage) { n =>
          ZIO.succeed {
            if (n == 1) { fixture.bothWon(1, Username("never-seen-1"), fixture.theirs(1)) }
            else { fixture.bothWon(2, fixture.ours(2), Username("never-seen-2")) }
          }
        }
        byOpponent <- fixture.results(1)
        byFormer   <- fixture.results(2)
        board1     <- fixture.storedBoard(1)
      } yield assertTrue(
        former.map(_.username) == List(fixture.ours(2), Username("ours-renamed")),
        byOpponent == fixture.bothWonResults(1),
        byFormer == fixture.bothWonResults(2),
        board1.flatMap(_.team1PlayerIdOption).contains(fixture.oursId(1))
      )
    },
    test("a board naming neither stored player changes nothing and counts as unread") {
      val fixture = Fixture(ClubMatchId(6829), boards = 1)
      for {
        _ <- fixture.seed(Nil)
        _ <- process(brokenPage)(_ => ZIO.succeed(fixture.bothWon(1, Username("stranger-1"), Username("stranger-2"))))
        games  <- fixture.storedGames(1)
        board  <- fixture.storedBoard(1)
        status <- fixture.pendingStatus
      } yield assertTrue(
        games == Set(fixture.game(1, true), fixture.game(1, false)),
        board.contains(fixture.board(1)),
        status.contains(PendingMatchStatus.ApiError)
      )
    },
    test("a read of the match page that lands while the boards are fetched is kept, and the match counts as failed") {
      val fixture = Fixture(ClubMatchId(6830), boards = 1)
      // Told apart from the board's page, on which we won both games.
      val newer = fixture.board(1).copy(team1FairPlay = true, team2ScoreX2 = 4)
      for {
        _ <- fixture.seed(Nil)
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
        games == Set(fixture.game(1, true), fixture.game(1, false)),
        (status, read) == (Some(PendingMatchStatus.ApiError), 0),
        messages.exists(_.contains("another run read it")) && !messages.exists(_.contains("read board 1 instead"))
      )
    },
    test("a read of the match page that starts while the boards are being saved waits, and is kept") {
      val fixture = Fixture(ClubMatchId(6834), boards = 1)
      val newer   = fixture.board(1).copy(team1FairPlay = true, team2ScoreX2 = 4)
      val pageRead = withTransaction {
        ClubMatch.upsert(fixture.row.copy(fetchedAt = fetchedAt.plusSeconds(60))) *> ClubMatchBoard.updateResult(newer)
      }
      for {
        _    <- fixture.seed(Nil)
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
      val fixture = Fixture(ClubMatchId(6831), boards = 1)
      for {
        _        <- fixture.seed(Nil)
        _        <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        _        <- HistoryPendingMatch.resetStatuses(clubId)
        answered <- process(fixture.page(removed = Nil))(n => ZIO.succeed(fixture.bothWon(n)))
        status   <- fixture.pendingStatus
        row      <- ClubMatch.selectId(fixture.matchId)
        results  <- fixture.results(1)
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        !messages.exists(_.contains("shows no result")),
        answered.boardsRequested.isEmpty,
        status.isEmpty,
        row.exists(r => r.team1ScoreX2 == 4 && r.fetchedAt.isAfter(fetchedAt)),
        results == fixture.bothWonResults(1)
      )
    },
    test("a stored result the recovered match page does not have yet is dropped with a warning") {
      val fixture = Fixture(ClubMatchId(6836), boards = 1)
      for {
        _        <- fixture.seed(Nil)
        _        <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        _        <- HistoryPendingMatch.resetStatuses(clubId)
        _        <- process(fixture.pageWithoutResults)(n => ZIO.succeed(fixture.bothWon(n)))
        winners  <- fixture.results(1).map(_.map(_._4))
        messages <- messagesFor(fixture.matchId)
      } yield assertTrue(
        winners == Set(None),
        messages.count(_.contains("no result for a game stored as finished on board 1;")) == 1
      )
    },
    test("a removal that its board's score could not show is stored once the match page answers") {
      val fixture = Fixture(ClubMatchId(6835), boards = 1)
      for {
        _      <- fixture.seed(Nil)
        _      <- process(brokenPage)(n => ZIO.succeed(fixture.bothWon(n)))
        before <- fixture.storedBoard(1)
        _      <- HistoryPendingMatch.resetStatuses(clubId)
        _      <- process(fixture.page(removed = List(fixture.theirs(1))))(n => ZIO.succeed(fixture.bothWon(n)))
        after  <- fixture.storedBoard(1)
        status <- fixture.pendingStatus
      } yield assertTrue(
        before.contains(fixture.board(1).copy(team1ScoreX2 = 4)),
        after.contains(fixture.board(1).copy(team1ScoreX2 = 4, team2FairPlay = true)),
        status.isEmpty
      )
    },
    test("the run's summary counts matches read from their boards apart from failed ones") {
      val read     = Fixture(ClubMatchId(6832), boards = 1)
      val noBoards = Fixture(ClubMatchId(6833), boards = 0)
      val routes = Routes(
        Method.GET / "pub" / "club" / string("slug") / "members" -> handler { (_: String, _: Request) =>
          Response.json(apiClubMembersJson(Nil))
        },
        Method.GET / "pub" / "club" / string("slug") / "matches" -> handler { (_: String, _: Request) =>
          Response.json(emptyClubMatchesJson)
        },
        Method.GET / "pub" / "match" / long("matchId") -> handler((_: Long, _: Request) => brokenPage),
        Method.GET / "pub" / "match" / long("matchId") / int("board") -> handler { (_: Long, n: Int, _: Request) =>
          read.bothWon(n)
        },
        Method.GET / "pub" / "player" / string("name") / "matches" -> handler { (_: String, _: Request) =>
          Response.json(emptyPlayerMatchesJson)
        },
        Method.GET / "pub" / "club" / string("slug") -> handler { (name: String, _: Request) =>
          Response.json(apiClubJson(ClubId.unwrap(clubId), name))
        }
      )
      for {
        _       <- read.seed(Nil) *> noBoards.seed(Nil)
        client  <- TestChessComClientSupport.fakeClient(routes)
        display <- ZIO.succeed(ProgressDisplay.make(enabled = false))
        _ <- HistoryTestSupport.plainRun(clubSlug)
          .provideSomeEnvironment[PostgresClient] { env =>
            env ++ ZEnvironment[ChessComClient, ProgressDisplay](client, display)
          }
        logged <- ZTestLogger.logOutput.map(_.map(_.message()))
      } yield assertTrue(logged.exists(_.contains("failed: 1 | read from boards: 1 |")))
    }
  ) @@ TestAspect.before(clearMatches)).provideShared(
    FreshSchemaLayer("test_match_read_from_boards", Tables.ensureTables)
  ) @@ TestAspect.sequential @@ TestAspect.withLiveClock
}
