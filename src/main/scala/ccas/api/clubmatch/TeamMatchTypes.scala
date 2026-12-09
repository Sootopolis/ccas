package ccas.api.clubmatch

import zio.Chunk
import zio.http.URL

import ccas.api.misc.subtypes.{ClubSlug, Username}

/** Shared traits for team match structures (daily and live). */

trait TeamMatchTeams {
  val team1: TeamMatchTeam
  val team2: TeamMatchTeam

  def findPlayerIsTeam1(username: Username): Option[Boolean] =
    if (team1.players.exists(_.username == username)) { Some(true) }
    else if (team2.players.exists(_.username == username)) { Some(false) }
    else { None }

  def findClubIsTeam1(slug: ClubSlug): Option[Boolean] =
    if (ClubSlug.fromUrlOption(team1.`@id`).contains(slug)) { Some(true) }
    else if (ClubSlug.fromUrlOption(team2.`@id`).contains(slug)) { Some(false) }
    else { None }
}

trait TeamMatchTeam {
  val `@id`: URL
  val players: Chunk[TeamMatchPlayer]
}

trait TeamMatchPlayer {
  val username: Username
}

trait TeamMatchPlayerStarted extends TeamMatchPlayer {
  val board: URL
}
