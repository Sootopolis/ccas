package ccas.analysis.apps

import zio.{Clock, RIO, ZIO}
import zio.json.JsonCodec

import ccas.analysis.tables.{Club, ManagedClub, ManagedClubView}
import ccas.api.club.ApiClub
import ccas.api.misc.subtypes.ClubId
import ccas.utils.errors.NotFoundException
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.withTransaction

/** A club as an operator is shown it before managing it: its display name, since a slug often says little of it, and
  * whether it is managed already.
  */
final case class ClubCandidate(name: String, managed: Boolean) derives JsonCodec

/** Synchronous CRUD for the [[ManagedClub]] marker — the explicit "I manage this club" act. Invoked from
  * `ManagedClubRoutes` (and so `ccas club add|remove|list`), which resolves the club first. A club whose name was put to
  * Chess.com arrives with the profile it answered, as `profileOption`, since it may not be stored yet (#180).
  */
object ManagedClubApp {

  /** What to show an operator deciding whether to manage the club. Stores nothing, so declining it leaves no trace. */
  def candidate(clubId: ClubId, profileOption: Option[ApiClub]): RIO[PostgresClient, ClubCandidate] =
    for {
      name <- profileOption match {
        case Some(apiClub) => ZIO.succeed(apiClub.name)
        case None =>
          Club
            .selectId(clubId)
            .someOrFail(NotFoundException(s"Club not found: ${ClubQuery.ById(clubId).describe}"))
            .map(_.name)
      }
      managedOption <- ManagedClub.selectByClubId(clubId)
    } yield ClubCandidate(name = name, managed = managedOption.isDefined)

  /** Marks a club managed, answering whether it was not already. Idempotent. A profile is stored with the marker or not
    * at all. It is stored by its id, so a club that had lost its name gets it back, managed already or not.
    */
  def mark(clubId: ClubId, profileOption: Option[ApiClub]): RIO[PostgresClient, Boolean] =
    withTransaction {
      for {
        _    <- ZIO.foreachDiscard(profileOption)(apiClub => Club.upsert(Club.fromApi(apiClub)))
        now  <- Clock.instant
        rows <- ManagedClub.markManaged(clubId, now)
      } yield rows > 0
    }

  /** Clears a club's managed marker, answering whether it had one. The database deletes the club's schedules with it
    * (`job_schedule.club_id`), so a running scheduler needs a recheck.
    */
  def unmark(clubId: ClubId): RIO[PostgresClient, Boolean] =
    ManagedClub.delete(clubId).map(_ > 0)

  def list: RIO[PostgresClient, List[ManagedClubView]] =
    ManagedClub.selectAllWithClub
}
