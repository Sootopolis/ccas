package ccas.analysis.apps.ref

import zio.{RIO, Task, URIO, ZIO}
import zio.http.URL

import ccas.analysis.tables.ClubMatchRef
import ccas.api.club.{ApiClub, ApiClubMatches}
import ccas.api.clubmatch.{ApiDailyMatch, ApiLiveMatch, TeamMatchTeams}
import ccas.api.misc.subtypes.ClubMatchId
import ccas.utils.client.{ChessComClient, FetchResult}
import ccas.utils.errors.safeMessage
import ccas.utils.sql.PostgresClient

/** Shared helpers for match-ref resolution, used by MatchRef, ClubData, Recruitment and rename recovery. */
private[analysis] object RefHelpers {

  case class ParsedMatch(matchId: ClubMatchId, isLive: Boolean, matchUrl: URL)

  def parseMatchUrl(atId: URL): ParsedMatch = {
    val matchId = ClubMatchId.fromUrl(atId)
    val isLive  = atId.path.segments.contains("live")
    val matchUrl = if (isLive) { ApiLiveMatch.getUrl(matchId) }
    else { ApiDailyMatch.getUrl(matchId) }
    ParsedMatch(matchId, isLive, matchUrl)
  }

  /** Value-based: the daily/live match dispatch, projected down to the shared `TeamMatchTeams` trait, without
    * deciding what absence means. Lets each caller pick its own fold.
    */
  def fetchTeamMatchTeamsResult(
    client: ChessComClient,
    matchId: ClubMatchId,
    isLive: Boolean
  ): Task[FetchResult[TeamMatchTeams]] =
    if (isLive) { client.getResult[ApiLiveMatch](ApiLiveMatch.getUrl(matchId)).map(_.map(_.teams)) }
    else { client.getResult[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)).map(_.map(_.teams)) }

  /** `Option`-shaped for callers whose answer to absence is always "give up quietly, try nothing else." */
  def fetchTeamMatchTeamsOptional(
    client: ChessComClient,
    matchId: ClubMatchId,
    isLive: Boolean
  ): Task[Option[TeamMatchTeams]] =
    if (isLive) { client.getOptional[ApiLiveMatch](ApiLiveMatch.getUrl(matchId)).map(_.map(_.teams)) }
    else { client.getOptional[ApiDailyMatch](ApiDailyMatch.getUrl(matchId)).map(_.map(_.teams)) }

  /** The club's ref to the match `teams` played, or `None` if neither team is the club. */
  def clubRef(club: ApiClub, parsed: ParsedMatch, teams: TeamMatchTeams): Option[ClubMatchRef] =
    teams.findClubIsTeam1(club).map(ClubMatchRef(club.clubId, parsed.matchId, parsed.isLive, _))

  /** Gives a club that has finished matches but no match ref one, from a match we store or else from the first finished
    * one on `matches`, its list. Best effort: a failure short of an outage is logged, and MatchRef picks up a club left
    * without.
    */
  def storeClubRefIfMissing(
    client: ChessComClient,
    club: ApiClub,
    matches: ApiClubMatches
  ): URIO[PostgresClient, Unit] =
    ZIO.foreachDiscard(matches.finished.headOption) { m =>
      ZIO.whenZIODiscard(ClubMatchRef.findOrInfer(club.clubId).map(_.isEmpty)) {
        storeClubRef(client, club, parseMatchUrl(m.`@id`))
      }
    }.catchAll { error =>
      ZIO.logDebug(s"Opportunistic ref failed for ${club.canonicalSlug}: ${error.safeMessage}")
    }

  private def storeClubRef(client: ChessComClient, club: ApiClub, parsed: ParsedMatch): RIO[PostgresClient, Unit] =
    for {
      teamsOption <- fetchTeamMatchTeamsOptional(client, parsed.matchId, parsed.isLive)
      _           <- ZIO.foreachDiscard(teamsOption.flatMap(clubRef(club, parsed, _)))(ClubMatchRef.upsert)
    } yield ()
}
