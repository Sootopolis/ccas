package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.analysis.tables.RunTrigger.given
import ccas.analysis.tables.subtypes.{JobRunId, MembershipRunId}
import ccas.api.misc.subtypes.ClubId
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

/** `namesReadAt` is when this run's save read its players' names, by the database's clock as `player_name` windows are,
  * which `completedAt` is not. A later report names the renames since (ADR 0021).
  */
final case class MembershipRun(
  runId: MembershipRunId,
  clubId: ClubId,
  trigger: RunTrigger,
  startedAt: Instant,
  completedAt: Option[Instant],
  @SqlName("job_run_id") jobRunIdOption: Option[JobRunId],
  namesReadAt: Option[Instant]
) derives DbCodec

object MembershipRun {
  private val selectCols = SqlLiteral("run_id, club_id, trigger, started_at, completed_at, job_run_id, names_read_at")

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS membership_run (
              run_id        BIGSERIAL PRIMARY KEY,
              club_id       BIGINT NOT NULL,
              trigger       TEXT NOT NULL,
              started_at    TIMESTAMPTZ NOT NULL,
              completed_at  TIMESTAMPTZ,
              job_run_id    TEXT,
              names_read_at TIMESTAMPTZ,
              FOREIGN KEY (club_id) REFERENCES club (club_id) ON DELETE RESTRICT
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_membership_run_club_started
            ON membership_run (club_id, started_at DESC)""".update.run()
    }

  /** The latest run to start of those that persisted what they saw, whatever started them: a run that failed persisted
    * nothing. Its start is the earliest its roster can have been fetched.
    */
  def selectLatestCompleted(clubId: ClubId): ZIO[PostgresClient, SQLException, Option[MembershipRun]] =
    connectZIO {
      sql"""SELECT $selectCols FROM membership_run WHERE club_id = $clubId AND completed_at IS NOT NULL
            ORDER BY started_at DESC LIMIT 1""".query[MembershipRun].run().headOption
    }

  /** The completed run that reported its changes last: one another job ran as a step of its own does not, so the next
    * report still names what it found. Last to complete rather than to start, since a run that another saved during
    * fetches again and saves after it (#312).
    */
  def selectLatestReported(clubId: ClubId): ZIO[PostgresClient, SQLException, Option[MembershipRun]] =
    connectZIO {
      sql"""SELECT $selectCols FROM membership_run
            WHERE club_id = $clubId AND completed_at IS NOT NULL AND trigger <> ${RunTrigger.Dependency}
            ORDER BY completed_at DESC LIMIT 1"""
        .query[MembershipRun].run().headOption
    }

  def insert(
    clubId: ClubId,
    trigger: RunTrigger,
    startedAt: Instant,
    jobRunIdOption: Option[JobRunId]
  ): ZIO[PostgresClient, SQLException, MembershipRunId] =
    connectZIO {
      sql"""INSERT INTO membership_run (club_id, trigger, started_at, job_run_id)
            VALUES ($clubId, $trigger, $startedAt, $jobRunIdOption)
            RETURNING run_id""".query[MembershipRunId].run().headOption
    }.someOrFail(new SQLException("INSERT RETURNING produced no rows"))

  // `names_read_at` is compared with name windows, so it takes the clock `NameLock.acquire` dates those by.
  // scalafix:off DisableSyntax.sqlClock
  /** Completes the run and returns its `namesReadAt`. Call it once the run's own names are written and before any are
    * read for its report, in the same transaction.
    */
  def complete(runId: MembershipRunId, completedAt: Instant): ZIO[PostgresClient, SQLException, Instant] =
    connectZIO {
      sql"""UPDATE membership_run SET completed_at = $completedAt, names_read_at = clock_timestamp()
            WHERE run_id = $runId
            RETURNING names_read_at""".query[Instant].run().headOption
    }.someOrFail(new SQLException(s"No membership run $runId to complete"))
  // scalafix:on DisableSyntax.sqlClock
}
