package ccas.analysis.apps.stats

import java.util.Locale

import ccas.analysis.apps.stats.StatsUtils.{MemberContribution, PlayerBoardStats}

/** Players ranked by raw points, as cells, so the terminal's table and the CSV can't differ in what they show.
  *
  * @param players
  *   everyone with a board, whether or not they have `minGames` games.
  * @param eligible
  *   those with at least `minGames` games: the ones ranked, and the ones the total counts, shown or not.
  */
final case class StatsTable(
  headings: List[StatsTable.Heading],
  rows: List[List[String]],
  totalOption: Option[List[String]],
  players: Int,
  eligible: Int,
  minGames: Int
) {

  private def header: List[String] = headings.map(_.name)

  def csv: String = (header :: rows ++ totalOption).map(_.map(StatsTable.csvField).mkString(",") + "\n").mkString

  /** The table for a terminal under `title`, saying how many players a limit left out. */
  def lines(title: String): List[String] = {
    val enough =
      Option.when(minGames > 0 && players > 0)(
        s", ${StatsTable.grouped(eligible)} with at least ${StatsTable.counted(minGames, "game", "games")}"
      )
    val counts = StatsTable.counted(players, "player", "players") + enough.getOrElse("")
    val hidden = eligible - rows.size
    val more   = Option.when(hidden > 0)(s"… ${StatsTable.grouped(hidden)} more; raise --limit, or use --csv for all")
    val table = if (rows.isEmpty) { Nil }
    else { "" :: aligned(header :: rows ++ totalOption) }
    title :: counts :: table ++ more
  }

  private def aligned(cells: List[List[String]]): List[String] = {
    val widths = cells.transpose.map(_.map(_.length).max)
    val layout = headings.zip(widths).map { (heading, width) =>
      if (heading.isNumber) { s"%${width}s" }
      else { s"%-${width}s" }
    }
    cells.map(row => layout.mkString("  ").format(row*))
  }
}

object StatsTable {

  /** A column's name, and whether it holds numbers, which line up on the right. */
  final case class Heading(name: String, isNumber: Boolean)

  private[ccas] def counted(n: Int, one: String, many: String): String =
    if (n == 1) { s"1 $one" }
    else { s"${grouped(n)} $many" }

  private def grouped(n: Int): String = "%,d".formatLocal(Locale.ROOT, n)

  // RFC 4180 quoting: a display name can hold a comma (`Player.selectDisplayNames`, for a player holding no name).
  private def csvField(field: String): String =
    if (field.exists(c => c == ',' || c == '"' || c == '\n' || c == '\r')) { "\"" + field.replace("\"", "\"\"") + "\"" }
    else { field }
}

/** Lays out players' stats as a [[StatsTable]]. */
object StatsReport {

  /** How many players the terminal's table shows unless told otherwise. */
  val DefaultLimit = 20

  /** The fewest games that rank a player all-time unless told otherwise. */
  val DefaultMinGamesAllTime = 0

  /** The fewest games that rank a player over a period unless told otherwise. */
  val DefaultMinGamesPeriod = 1

  private final case class Line(rank: String, name: String, raw: PlayerBoardStats, fairPlay: PlayerBoardStats)
  private final case class Column(heading: StatsTable.Heading, cell: Line => String)

  private def number(name: String)(cell: Line => String): Column =
    Column(StatsTable.Heading(name, isNumber = true), cell)

  private val player = List(number("#")(_.rank), Column(StatsTable.Heading("Username", isNumber = false), _.name))

  private val rawResults = List(
    number("Games")(_.raw.games.toString),
    number("W")(_.raw.wins.toString),
    number("D")(_.raw.draws.toString),
    number("L")(_.raw.losses.toString),
    number("Points")(line => formatPoints(line.raw.points)),
    number("Score%")(line => formatPercent(line.raw.scoreRate))
  )

  private val fairPlayResults = List(
    number("FP_W")(_.fairPlay.wins.toString),
    number("FP_D")(_.fairPlay.draws.toString),
    number("FP_L")(_.fairPlay.losses.toString),
    number("FP_Points")(line => formatPoints(line.fairPlay.points)),
    number("FP_Score%")(line => formatPercent(line.fairPlay.scoreRate))
  )

  private val allTimeColumns = (player :+ number("Boards")(_.raw.boards.toString)) ++ rawResults ++ fairPlayResults
  private val periodColumns  = player ++ rawResults

  /** Raw and fairplay-adjusted stats, with a total. Absent `minGames`, everyone with a board is ranked. */
  def allTime(contributions: List[MemberContribution], minGames: Option[Int], limit: Option[Int]): StatsTable =
    table(allTimeColumns, contributions, minGames.getOrElse(DefaultMinGamesAllTime), limit, withTotal = true)

  /** Raw stats alone, for picking a player of the period. Absent `minGames`, one counted game is enough. */
  def period(contributions: List[MemberContribution], minGames: Option[Int], limit: Option[Int]): StatsTable =
    table(periodColumns, contributions, minGames.getOrElse(DefaultMinGamesPeriod), limit, withTotal = false)

  private def table(
    columns: List[Column],
    contributions: List[MemberContribution],
    minGames: Int,
    limit: Option[Int],
    withTotal: Boolean
  ): StatsTable = {
    val eligible = contributions
      .filter(_.raw.games >= minGames)
      .sortBy(mc => (-mc.raw.pointsX2, mc.displayName.toLowerCase))
    val ranked = eligible.zipWithIndex.map { case (mc, index) =>
      Line((index + 1).toString, mc.displayName, mc.raw, mc.fairPlay)
    }
    def cells(line: Line): List[String] = columns.map(_.cell(line))
    StatsTable(
      headings = columns.map(_.heading),
      rows = limit.fold(ranked)(ranked.take).map(cells),
      totalOption = Option.when(withTotal && eligible.nonEmpty)(cells(total(eligible))),
      players = contributions.size,
      eligible = eligible.size,
      minGames = minGames
    )
  }

  private def total(contributions: List[MemberContribution]): Line =
    Line(
      rank = "",
      name = "TOTAL",
      raw = contributions.map(_.raw).foldLeft(PlayerBoardStats.empty)(_ + _),
      fairPlay = contributions.map(_.fairPlay).foldLeft(PlayerBoardStats.empty)(_ + _)
    )

  // `Locale.ROOT`, not the machine's region: a decimal comma would reach a spreadsheet or script as text.
  private def formatPoints(points: Double): String = {
    val decimals = if (points == points.toLong.toDouble) { "%.0f" }
    else { "%.1f" }
    decimals.formatLocal(Locale.ROOT, points)
  }

  private def formatPercent(rate: Double): String = "%.1f%%".formatLocal(Locale.ROOT, rate * 100)
}
