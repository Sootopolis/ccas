package ccas.analysis.apps.stats

import java.util.Locale

import zio.ZIO
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.analysis.apps.stats.StatsUtils.{MemberContribution, PlayerBoardStats}
import ccas.api.misc.subtypes.PlayerId

object TestStatsReport extends ZIOSpecDefault {
  override def spec: Spec[Any, Nothing] = suite("StatsReport")(
    suiteContribution,
    suitePlayerOfPeriod,
    suiteTable
  )

  private def mc(name: String, rawPtsX2: Int, fpPtsX2: Int, games: Int = 4): MemberContribution = {
    val wins     = rawPtsX2 / 2
    val draws    = rawPtsX2 % 2
    val losses   = games - wins - draws
    val fpWins   = fpPtsX2 / 2
    val fpDraws  = fpPtsX2  % 2
    val fpLosses = games - fpWins - fpDraws
    MemberContribution(
      playerId = PlayerId.wrap(name.hashCode.toLong.abs),
      displayName = name,
      raw = PlayerBoardStats(games, games, wins, draws, losses, rawPtsX2),
      fairPlay = PlayerBoardStats(games, games, fpWins, fpDraws, fpLosses, fpPtsX2)
    )
  }

  private val alice = mc(name = "alice", rawPtsX2 = 6, fpPtsX2 = 4)
  private val bob   = mc(name = "bob", rawPtsX2 = 8, fpPtsX2 = 8)
  private val carol = mc(name = "carol", rawPtsX2 = 6, fpPtsX2 = 6)

  private def allTimeCsv(players: List[MemberContribution]): String = StatsReport.allTime(players, None, None).csv

  private def periodCsv(players: List[MemberContribution], minGames: Int): String =
    StatsReport.period(players, Some(minGames), None).csv

  private def lines(csv: String): Array[String] = csv.split("\n")

  // ==========================================================================
  // Suite: allTime as CSV
  // ==========================================================================

  private def suiteContribution = suite("allTime as CSV")(
    testEmptyInputProducesHeaderOnly,
    testHeaderRowHasExpectedColumns,
    testRowsOrderedByRawPointsDescending,
    testTiesBrokenByUsername,
    testNameHoldingACommaIsQuoted,
    testRankColumnIsSequential,
    testTotalRowPresent,
    testPointsFormattedWithoutDecimalWhenWhole,
    testPointsFormattedWithOneDecimalWhenHalf,
    testTotalRowSumsValuesCorrectly,
    testScorePercentShowsZeroForAllLosses,
    testScorePercentShowsHundredForAllWins,
    testScorePercentShowsFiftyForHalfWins
  )

  private def testEmptyInputProducesHeaderOnly = test("empty input produces header only") {
    val csv = allTimeCsv(Nil)
    assertTrue(lines(csv).length == 1, csv.startsWith("#,Username,"))
  }

  private def testHeaderRowHasExpectedColumns = test("header row has expected columns") {
    val csv    = allTimeCsv(List(alice))
    val header = lines(csv).head
    assertTrue(header == "#,Username,Boards,Games,W,D,L,Points,Score%,FP_W,FP_D,FP_L,FP_Points,FP_Score%")
  }

  private def testRowsOrderedByRawPointsDescending = test("rows ordered by raw points descending") {
    val csv       = allTimeCsv(List(alice, bob, carol))
    val dataLines = lines(csv).drop(1).dropRight(1) // skip header and TOTAL
    val names     = dataLines.map(_.split(",").apply(1))
    assertTrue(names.toList == List("bob", "alice", "carol"))
  }

  private def testTiesBrokenByUsername = test("ties broken by username") {
    // alice and carol both have rawPtsX2=6; alice should come first
    val csv       = allTimeCsv(List(carol, alice))
    val dataLines = lines(csv).drop(1).dropRight(1)
    val names     = dataLines.map(_.split(",").apply(1))
    assertTrue(names.toList == List("alice", "carol"))
  }

  // A player holding no name displays as `<unknown player #N, was X>` (#254), so a name can carry a comma.
  private def testNameHoldingACommaIsQuoted = test("a name holding a comma is quoted, keeping every column in place") {
    val nameless = mc(name = "<unknown player #2, was carol>", rawPtsX2 = 8, fpPtsX2 = 8)
    val row      = lines(allTimeCsv(List(nameless)))(1)
    assertTrue(row == "1,\"<unknown player #2, was carol>\",4,4,4,0,0,4,100.0%,4,0,0,4,100.0%")
  }

  private def testRankColumnIsSequential = test("rank column is sequential") {
    val csv       = allTimeCsv(List(alice, bob, carol))
    val dataLines = lines(csv).drop(1).dropRight(1)
    val ranks     = dataLines.map(_.split(",").apply(0))
    assertTrue(ranks.toList == List("1", "2", "3"))
  }

  private def testTotalRowPresent = test("TOTAL row present with empty rank") {
    val csv       = allTimeCsv(List(alice, bob))
    val totalLine = lines(csv).last
    val fields    = totalLine.split(",", -1)
    assertTrue(fields(0) == "", fields(1) == "TOTAL")
  }

  private def testPointsFormattedWithoutDecimalWhenWhole = test("points formatted without decimal when whole") {
    val whole    = mc(name = "dave", rawPtsX2 = 4, fpPtsX2 = 4, games = 2) // 2.0 points
    val csv      = allTimeCsv(List(whole))
    val dataLine = lines(csv)(1)
    val points   = dataLine.split(",").apply(7)
    assertTrue(points == "2")
  }

  private def testPointsFormattedWithOneDecimalWhenHalf = test("points formatted with one decimal when half") {
    val half     = mc(name = "eve", rawPtsX2 = 5, fpPtsX2 = 5, games = 4) // 2.5 points
    val csv      = allTimeCsv(List(half))
    val dataLine = lines(csv)(1)
    val points   = dataLine.split(",").apply(7)
    assertTrue(points == "2.5")
  }

  private def testTotalRowSumsValuesCorrectly = test("TOTAL row sums values correctly") {
    val csv       = allTimeCsv(List(alice, bob, carol))
    val totalLine = lines(csv).last
    val fields    = totalLine.split(",", -1)
    // alice: 4 games, bob: 4 games, carol: 4 games = 12 total games
    // alice raw: 6 pts, bob raw: 8 pts, carol raw: 6 pts = 20 ptsx2 = 10 points
    assertTrue(
      fields(3) == "12", // total games
      fields(7) == "10"  // total raw points (20 / 2 = 10)
    )
  }

  private def testScorePercentShowsZeroForAllLosses = test("score% shows 0.0% for all losses") {
    val allLosses = mc(name = "loser", rawPtsX2 = 0, fpPtsX2 = 0, games = 4)
    val csv       = allTimeCsv(List(allLosses))
    val dataLine  = lines(csv)(1)
    val scoreRate = dataLine.split(",").apply(8)
    assertTrue(scoreRate == "0.0%")
  }

  private def testScorePercentShowsHundredForAllWins = test("score% shows 100.0% for all wins") {
    val allWins   = mc(name = "winner", rawPtsX2 = 8, fpPtsX2 = 8, games = 4) // 4/4 = 100%
    val csv       = allTimeCsv(List(allWins))
    val dataLine  = lines(csv)(1)
    val scoreRate = dataLine.split(",").apply(8)
    assertTrue(scoreRate == "100.0%")
  }

  private def testScorePercentShowsFiftyForHalfWins = test("score% shows 50.0% for half wins") {
    val half      = mc(name = "half", rawPtsX2 = 4, fpPtsX2 = 4, games = 4) // 2/4 = 50%
    val csv       = allTimeCsv(List(half))
    val dataLine  = lines(csv)(1)
    val scoreRate = dataLine.split(",").apply(8)
    assertTrue(scoreRate == "50.0%")
  }

  // ==========================================================================
  // Suite: period as CSV
  // ==========================================================================

  private def suitePlayerOfPeriod = suite("period as CSV")(
    testFiltersByMinGames,
    testOrderedByRawPointsDescending,
    testPlayerOfPeriodHeaderRow,
    testNoTotalRow,
    testEmptyWhenNoPlayersMeetThreshold
  )

  private def testFiltersByMinGames = test("filters by minGames") {
    val few = mc(name = "fay", rawPtsX2 = 4, fpPtsX2 = 4, games = 2)
    val csv = periodCsv(List(alice, few), minGames = 3)
    assertTrue(lines(csv).length == 2) // header + alice only
  }

  private def testOrderedByRawPointsDescending = test("ordered by raw points descending") {
    val csv       = periodCsv(List(alice, bob, carol), minGames = 1)
    val dataLines = lines(csv).drop(1)
    val names     = dataLines.map(_.split(",").apply(1))
    assertTrue(names.toList == List("bob", "alice", "carol"))
  }

  private def testPlayerOfPeriodHeaderRow = test("header row has expected columns") {
    val csv    = periodCsv(List(alice), minGames = 1)
    val header = lines(csv).head
    assertTrue(header == "#,Username,Games,W,D,L,Points,Score%")
  }

  private def testNoTotalRow = test("no TOTAL row") {
    val csv      = periodCsv(List(alice, bob), minGames = 1)
    val lastLine = lines(csv).last
    assertTrue(!lastLine.contains("TOTAL"))
  }

  private def testEmptyWhenNoPlayersMeetThreshold = test("empty when no players meet threshold") {
    val csv = periodCsv(List(alice), minGames = 100)
    assertTrue(lines(csv).length == 1) // header only
  }

  // ==========================================================================
  // Suite: the terminal's table, and what both forms share
  // ==========================================================================

  private def suiteTable = suite("table")(
    testPeriodTable,
    testTableAndCsvAgree,
    testMinGamesAndTotal,
    testMinGamesDefaults,
    testLimitSaysWhatItHides,
    testNobodyToShow,
    testDecimalPointInAnyRegion
  )

  private def testPeriodTable = test("the period table lines up its columns under the club, the dates and the counts") {
    val few   = mc(name = "fay", rawPtsX2 = 4, fpPtsX2 = 4, games = 2)
    val dan   = mc(name = "dan", rawPtsX2 = 19, fpPtsX2 = 19, games = 12)
    val table = StatsReport.period(List(alice, few, dan), minGames = Some(4), limit = None)
    assertTrue(
      table.lines("team-alpha, 2026-11-01 to 2026-12-01") == List(
        "team-alpha, 2026-11-01 to 2026-12-01",
        "3 players, 2 with at least 4 games",
        "",
        "#  Username  Games  W  D  L  Points  Score%",
        "1  dan          12  9  1  2     9.5   79.2%",
        "2  alice         4  3  0  1       3   75.0%"
      )
    )
  }

  private def testTableAndCsvAgree = test("the table and the CSV have the same columns and rows") {
    val players = List(alice, bob, carol)
    val tables =
      List(StatsReport.allTime(players, None, Some(2)), StatsReport.period(players, None, Some(2)))
    def cells(line: String): List[String] = line.trim.split(" +").toList
    assertTrue(tables.forall { table =>
      val printed = table.lines("title").drop(3).filterNot(_.startsWith("…"))
      printed.map(cells) == lines(table.csv).toList.map(_.split(",").toList.filter(_.nonEmpty))
    })
  }

  private def testMinGamesAndTotal =
    test("--min-games leaves out players below it, and TOTAL sums everyone left, beyond the limit too") {
      val few   = mc(name = "fay", rawPtsX2 = 4, fpPtsX2 = 4, games = 2)
      val table = StatsReport.allTime(List(alice, bob, carol, few), minGames = Some(4), limit = Some(1))
      val total = table.totalOption.getOrElse(Nil)
      assertTrue(
        table.rows.map(_(1)) == List("bob"),
        table.players == 4,
        table.eligible == 3,
        total(3) == "12", // alice, bob and carol's 4 games each
        total(7) == "10"
      )
    }

  private def testMinGamesDefaults =
    test("a player with no counted game is listed all-time but not for a period, unless --min-games is 0") {
      val idle = mc(name = "ida", rawPtsX2 = 0, fpPtsX2 = 0, games = 0)
      assertTrue(
        StatsReport.allTime(List(idle), None, None).rows.size == 1,
        StatsReport.period(List(idle), None, None).rows.isEmpty,
        StatsReport.period(List(idle), Some(0), None).rows.size == 1
      )
    }

  private def testLimitSaysWhatItHides =
    test("a limited table says how many players it left out, and a full one doesn't") {
      val players                  = List(alice, bob, carol)
      def last(limit: Option[Int]) = StatsReport.period(players, None, limit).lines("title").last
      assertTrue(
        last(Some(1)) == "… 2 more; raise --limit, or use --csv for all",
        last(Some(3)).startsWith("3  carol"),
        last(None).startsWith("3  carol")
      )
    }

  private def testDecimalPointInAnyRegion = test("figures use a decimal point whatever the machine's region") {
    val half = mc(name = "eve", rawPtsX2 = 5, fpPtsX2 = 5, games = 8)
    val csv = ZIO.acquireReleaseWith(ZIO.succeed {
      val original = Locale.getDefault
      Locale.setDefault(Locale.GERMANY)
      original
    })(original => ZIO.succeed(Locale.setDefault(original)))(_ => ZIO.succeed(periodCsv(List(half), minGames = 1)))
    csv.map(text => assertTrue(lines(text)(1).endsWith(",2.5,31.3%")))
  }

  private def testNobodyToShow = test("with nobody to rank, the table is just its counts") {
    assertTrue(
      StatsReport.allTime(Nil, None, Some(20)).lines("title") == List("title", "0 players"),
      StatsReport.period(Nil, None, Some(20)).lines("title") == List("title", "0 players"),
      StatsReport.period(List(alice), Some(5), Some(20)).lines("title") ==
        List("title", "1 player, 0 with at least 5 games")
    )
  }
}
