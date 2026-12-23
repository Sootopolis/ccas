package ccas.server.jobs

import java.sql.SQLException
import java.time.Instant

import com.augustnagro.magnum.*
import zio.ZIO
import zio.json.JsonCodec

import ccas.analysis.tables.RunTrigger
import ccas.analysis.tables.RunTrigger.given
import ccas.analysis.tables.subtypes.JobRunId
import ccas.api.misc.subtypes.ClubId
import ccas.server.jobs.JobKind.given
import ccas.server.jobs.JobRunStatus.given
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)
final case class JobRun(
  @Id id: JobRunId,
  kind: JobKind,
  @SqlName("club_id") clubIdOption: Option[ClubId],
  trigger: RunTrigger,
  status: JobRunStatus,
  params: Option[String],
  startedAt: Instant,
  completedAt: Option[Instant],
  error: Option[String]
) derives DbCodec

/** How a job ended, as its `job_run` row records it. */
final case class JobOutcome(status: JobRunStatus, completedAt: Instant, error: Option[String]) derives JsonCodec

object JobRun {

  private val selectCols = SqlLiteral("id, kind, club_id, trigger, status, params, started_at, completed_at, error")

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS job_run (
              id             TEXT PRIMARY KEY,
              kind           TEXT NOT NULL,
              club_id        BIGINT REFERENCES club (club_id) ON DELETE RESTRICT,
              trigger        TEXT NOT NULL,
              status         TEXT NOT NULL,
              params         TEXT,
              started_at     TIMESTAMPTZ NOT NULL,
              completed_at   TIMESTAMPTZ,
              error          TEXT
            )""".update.run()
      sql"""CREATE UNIQUE INDEX IF NOT EXISTS idx_job_run_running_unique
            ON job_run (kind, COALESCE(club_id, -1)) WHERE status = 'Running'""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_job_run_started_at
            ON job_run (started_at DESC)""".update.run()
    }

  def selectId(id: JobRunId): ZIO[PostgresClient, SQLException, Option[JobRun]] =
    connectZIO {
      sql"SELECT $selectCols FROM job_run WHERE id = $id"
        .query[JobRun].run().headOption
    }

  def selectRunningForUpdate(
    kind: JobKind,
    clubIdOption: Option[ClubId]
  ): ZIO[PostgresClient, SQLException, Option[JobRun]] =
    connectZIO {
      val running = JobRunStatus.Running
      clubIdOption match {
        case Some(cid) =>
          sql"SELECT $selectCols FROM job_run WHERE kind = $kind AND club_id = $cid AND status = $running FOR UPDATE"
            .query[JobRun].run().headOption
        case None =>
          sql"SELECT $selectCols FROM job_run WHERE kind = $kind AND club_id IS NULL AND status = $running FOR UPDATE"
            .query[JobRun].run().headOption
      }
    }

  /** The club's running job of `kind`, if any. */
  def selectRunning(kind: JobKind, clubId: ClubId): ZIO[PostgresClient, SQLException, Option[JobRun]] =
    connectZIO {
      val running = JobRunStatus.Running
      sql"SELECT $selectCols FROM job_run WHERE kind = $kind AND club_id = $clubId AND status = $running"
        .query[JobRun].run().headOption
    }

  /** The latest started of the club's jobs of `kind` that ran to completion. */
  def selectLastCompleted(kind: JobKind, clubId: ClubId): ZIO[PostgresClient, SQLException, Option[JobRun]] =
    connectZIO {
      val completed = JobRunStatus.Completed
      sql"""SELECT $selectCols FROM job_run
            WHERE kind = $kind AND club_id = $clubId AND status = $completed
            ORDER BY started_at DESC LIMIT 1"""
        .query[JobRun].run().headOption
    }

  def selectRecent(limit: Int): ZIO[PostgresClient, SQLException, List[JobRun]] =
    connectZIO {
      sql"SELECT $selectCols FROM job_run ORDER BY started_at DESC LIMIT $limit"
        .query[JobRun].run().toList
    }

  def insert(jobRun: JobRun): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""INSERT INTO job_run (id, kind, club_id, trigger, status, params, started_at, completed_at, error)
             VALUES (${jobRun.id}, ${jobRun.kind}, ${jobRun.clubIdOption}, ${jobRun.trigger}, ${jobRun.status},
                     ${jobRun.params}, ${jobRun.startedAt}, ${jobRun.completedAt}, ${jobRun.error})
          """.update.run()
    }

  // `WHERE status = Running` makes a repeated write a no-op, so a boot can record a saved outcome without knowing
  // whether it landed before the server stopped (ADR 0033).
  def recordOutcome(id: JobRunId, outcome: JobOutcome): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      val running = JobRunStatus.Running
      sql"""UPDATE job_run SET status = ${outcome.status}, completed_at = ${outcome.completedAt}, error = ${outcome.error}
             WHERE id = $id AND status = $running""".update.run()
    }

  // `completedAt` is supplied by the caller (from `Clock.instant`) rather than the database's clock so every job
  // timestamp comes from the one testable app clock — consistent with `startedAt` / `recordOutcome`, and skew-free
  // against the DB host.
  def markOrphansAsFailed(completedAt: Instant): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      val failed  = JobRunStatus.Failed
      val running = JobRunStatus.Running
      sql"""UPDATE job_run SET status = $failed, completed_at = $completedAt, error = 'Service restarted'
            WHERE status = $running""".update.run()
    }
}
