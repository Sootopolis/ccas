package ccas.analysis.apps.recruitment

import java.time.{Instant, LocalDate, YearMonth, ZoneOffset}
import java.time.temporal.ChronoUnit

import zio.{RIO, ZIO}

import ccas.analysis.apps.withPlayerRenameRecovery
import ccas.analysis.tables.PlayerRecruitmentCache.StatsWindowDays
import ccas.analysis.tables.RecruitmentCriteria
import ccas.api.misc.enums.GameResultDetail
import ccas.api.misc.subtypes.{PlayerId, Username}
import ccas.api.player.ApiPlayerArchive
import ccas.api.player.ApiPlayerArchive.ApiPlayerArchiveGame
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient

private[recruitment] object RecruitmentStatsHelpers {

  /** Reads the games, `recentArchivesOption`'s included, as `username`'s — or as the fresh handle when a month's fetch
    * recovered a rename — and returns the handle it used.
    */
  def fetchTmStats(
    client: ChessComClient,
    username: Username,
    playerIdHint: PlayerId,
    criteria: RecruitmentCriteria,
    now: Instant,
    recentArchivesOption: Option[List[ApiPlayerArchive]]
  ): RIO[PostgresClient, TmStatsResult] = {
    val needsTmStats = criteria.dailyMinTmGamesFinished.isDefined || criteria.dailyMaxTmTimeoutPercent.isDefined
    if (!needsTmStats) {
      ZIO.succeed(
        TmStatsResult(
          gamesFinished = 0,
          timeoutPct = None,
          lastTimeoutAt = None,
          opponentUsernames = Set.empty,
          username = username
        )
      )
    } else {
      val cutoff = now.minus(StatsWindowDays, ChronoUnit.DAYS)
      val fetchArchives = recentArchivesOption match {
        case Some(cached) => ZIO.succeed((username, cached))
        case None         => recentArchives(client, username, playerIdHint, now)
      }

      fetchArchives.map { (effectiveUname, archives) =>
        val tmGames         = teamMatchGames(archives, cutoff)
        val tmGamesFinished = tmGames.size
        val tmTimeouts      = tmGames.filter(g => g.sideOf(effectiveUname).result == GameResultDetail.Timeout)
        val tmTimeoutPct    = Option.when(tmGamesFinished > 0)(tmTimeouts.size.toDouble / tmGamesFinished * 100.0)
        val lastTmTimeoutAt = tmTimeouts
          .sortBy(_.endTime)(using Ordering[Long].reverse)
          .headOption
          .map(g => Instant.ofEpochSecond(g.endTime))
        val opponentUsernames = candidateOpponents(List(effectiveUname -> tmGames), criteria)
        TmStatsResult(tmGamesFinished, tmTimeoutPct, lastTmTimeoutAt, opponentUsernames, effectiveUname)
      }
    }
  }

  /** The player's archives covering the last 90 days, and the name they answered under: not `username` if the player has
    * been renamed since. They are not cached, as a run rarely reads the archives an earlier one did.
    */
  def recentArchives(
    client: ChessComClient,
    username: Username,
    playerId: PlayerId,
    now: Instant
  ): RIO[PostgresClient, (Username, List[ApiPlayerArchive])] = {
    def fetchMonth(uname: Username, ym: YearMonth): RIO[PostgresClient, (Username, ApiPlayerArchive)] =
      client.getUncached[ApiPlayerArchive](ApiPlayerArchive.getUrl(uname, ym.getYear, ym.getMonthValue)).map((uname, _))

    val months = recentArchiveMonths(now, StatsWindowDays)
    for {
      fetched <- ZIO.foreachPar(months) { ym =>
        fetchMonth(username, ym)
          .withPlayerRenameRecovery(client, username, playerId)(uname => fetchMonth(uname, ym))
      }
      // Each month recovers on its own, so any that did answered under the current handle.
      currentName = fetched.collectFirst { case (uname, _) if uname != username => uname }.getOrElse(username)
      // A month that still answered under the old handle names the player by it, and read under the current one its
      // games would give the opponent's result as theirs. So it is asked for again.
      archives <- ZIO.foreachPar(months.zip(fetched)) { case (ym, (uname, archive)) =>
        if (uname == currentName) { ZIO.succeed(archive) }
        else { fetchMonth(currentName, ym).map((_, renamed) => renamed) }
      }
    } yield (currentName, archives)
  }

  /** The daily team-match games in `archives` that ended at `cutoff` or later. */
  def teamMatchGames(archives: List[ApiPlayerArchive], cutoff: Instant): List[ApiPlayerArchiveGame] =
    archives.flatMap(_.playedDailyGames(cutoff)).filter(_.`match`.isDefined)

  /** The opponents to consider in the games of each player named: any met in a game they did not lose by timeout, less those whose
    * rating in their latest game, whoever it was against, was outside the criteria's limits. That is their latest game of
    * standard chess, or, for one met only at a variant, their latest of all.
    */
  def candidateOpponents(
    gamesByPlayer: List[(Username, List[ApiPlayerArchiveGame])],
    criteria: RecruitmentCriteria
  ): Set[Username] = {
    val met = gamesByPlayer.flatMap((username, games) => games.map(game => game -> game.opponentOf(username)))
    // The last rating listed for a name wins, so the standard ones go after the variants'.
    val latestRatings = met.sortBy((game, _) => (game.hasStandardRatings, game.endTime))
      .map((_, opponent) => opponent.username -> opponent.rating).toMap
    met.collect { case (_, opponent) if opponent.result != GameResultDetail.Timeout => opponent.username }.toSet
      .filter(latestRatings.get(_).forall(criteria.admitsDailyElo))
  }

  def extractLastDailyTimeout(archives: List[ApiPlayerArchive], username: Username): Option[Instant] =
    archives.flatMap(_.games)
      .filter(_.timeClass == "daily")
      .filter(g => g.sideOf(username).result == GameResultDetail.Timeout)
      .sortBy(_.endTime)(using Ordering[Long].reverse)
      .headOption
      .map(g => Instant.ofEpochSecond(g.endTime))

  def mergeOptionalInstants(a: Option[Instant], b: Option[Instant]): Option[Instant] =
    (a, b) match {
      case (Some(x), Some(y)) => Some(if (x.isAfter(y)) x else y)
      case (Some(x), None)    => Some(x)
      case (None, Some(y))    => Some(y)
      case (None, None)       => None
    }

  def recentArchiveMonths(now: Instant, days: Int): List[YearMonth] = {
    val today      = LocalDate.ofInstant(now, ZoneOffset.UTC)
    val cutoff     = today.minusDays(days)
    val startMonth = YearMonth.from(cutoff)
    val endMonth   = YearMonth.from(today)
    Iterator.iterate(startMonth)(_.plusMonths(1)).takeWhile(!_.isAfter(endMonth)).toList
  }
}
