package ccas.analysis.apps.recruitment

import java.time.{Instant, ZoneOffset}

import zio.{Clock, IO, RIO, ZIO}

import ccas.analysis.apps.{NamedClub, PlayerUpdater, ProfileRead, UsernameRenameResolver}
import ccas.analysis.tables.*
import ccas.api.misc.subtypes.Username
import ccas.utils.client.ChessComClient
import ccas.utils.errors.{BadRequestException, NotFoundException}
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

object BlacklistApp {

  /** When an entry added at `now` for `months` expires. Fewer than 1 month is refused: the entry would expire on
    * arrival and, as the upsert overwrites `expires_at`, lift an existing indefinite one (#555).
    */
  def expiresAfter(months: Option[Int], now: Instant): IO[BadRequestException, Option[Instant]] =
    BadRequestException
      .requireAtLeast("months", 1, months)
      .as(months.map(m => now.atZone(ZoneOffset.UTC).plusMonths(m.toLong).toInstant))

  /** Blacklists each player for a club already resolved, answering with the usernames as blacklisted — a renamed
    * player under their current name.
    */
  def addToBlacklist(
    club: NamedClub,
    usernames: List[Username],
    reason: Option[String],
    expiresAt: Option[Instant]
  ): RIO[ChessComClient & PostgresClient, List[Username]] =
    for {
      client <- ZIO.service[ChessComClient]
      blacklisted <- ZIO.foreach(usernames) { username =>
        for {
          // A name no account answers to now is taken as its former holder's: the operator most likely means them,
          // and the answer names who was blacklisted (#634).
          read <- UsernameRenameResolver.fetchOrRecover(client, username)
          apiPlayer = read.apiPlayer
          now <- Clock.instant
          // Single transaction: reconcile (handles rename archival or fresh insert) + blacklist upsert.
          _ <- withTransaction {
            PlayerUpdater.reconcile(apiPlayer) *> RecruitmentBlacklist.upsert(
              RecruitmentBlacklist(club.clubId, apiPlayer.playerId, now, expiresAt, reason)
            )
          }
          _ <- read match {
            case ProfileRead.UnderName(answered) =>
              ZIO.whenDiscard(answered.username != username) {
                ZIO.logInfo(s"  Renamed: input '$username' resolved to '${answered.username}'")
              }
            case ProfileRead.OfFormerHolder(formerHolder) =>
              ZIO.logInfo(
                s"  No account is '$username' now; taking the only player our records show held it, now " +
                  s"'${formerHolder.username}'"
              )
          }
          _ <- ZIO.logInfo(
            s"Blacklisted ${apiPlayer.username} (player_id=${apiPlayer.playerId}) for club ${club.slug}"
          )
        } yield apiPlayer.username
      }
    } yield blacklisted

  /** Answers whether the player was blacklisted for the club. */
  def removeFromBlacklist(club: NamedClub, username: Username): RIO[PostgresClient, Boolean] =
    for {
      playerId <- PlayerName.selectCurrentHolder(username).someOrFail(NotFoundException(s"Player not found: $username"))
      rows     <- RecruitmentBlacklist.delete(club.clubId, playerId)
      _ <- ZIO.logInfo(
        if (rows > 0) s"Removed $username from blacklist for ${club.slug}"
        else s"$username was not blacklisted for ${club.slug}"
      )
    } yield rows > 0
}
