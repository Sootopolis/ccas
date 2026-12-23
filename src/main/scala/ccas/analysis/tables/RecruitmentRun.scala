package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.analysis.tables.RunTrigger.given
import ccas.analysis.tables.subtypes.{JobRunId, RecruitmentRunId}
import ccas.api.misc.subtypes.ClubId
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

final case class RecruitmentRun(
  runId: RecruitmentRunId,
  clubId: ClubId,
  criteriaId: Long,
  trigger: RunTrigger,
  startedAt: Instant,
  completedAt: Option[Instant],
  candidatesFound: Int,
  // The run's effective target (invite budget). Read by `selectDeferredByRun` / `confirmDeferredByRun` to cap the
  // interactive confirm at target, leaving any chunk-overshoot excess Deferred to carry forward. NULL only for legacy
  // rows created before this column existed (treated as "no cap").
  target: Option[Int],
  @SqlName("job_run_id") jobRunIdOption: Option[JobRunId],
  /** Where a cumulative run's count of earlier invites starts, None for a run that counts only its own. Stored so that
    * the names the run delivers cover the period it counted ([[RecruitmentCandidate.selectCountedBy]]).
    */
  countedFrom: Option[Instant]
) derives DbCodec

object RecruitmentRun {

  private val selectCols = SqlLiteral(
    "run_id, club_id, criteria_id, trigger, started_at, completed_at, candidates_found, target, job_run_id, " +
      "counted_from"
  )

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS recruitment_run (
              run_id            BIGSERIAL PRIMARY KEY,
              club_id           BIGINT NOT NULL,
              criteria_id       BIGINT NOT NULL,
              trigger           TEXT NOT NULL,
              started_at        TIMESTAMPTZ NOT NULL,
              completed_at      TIMESTAMPTZ,
              candidates_found  INT NOT NULL,
              target            INT,
              job_run_id        TEXT,
              counted_from      TIMESTAMPTZ,
              FOREIGN KEY (club_id) REFERENCES club (club_id) ON DELETE RESTRICT,
              FOREIGN KEY (criteria_id) REFERENCES recruitment_criteria (criteria_id) ON DELETE RESTRICT
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_recruitment_run_club_started
            ON recruitment_run (club_id, started_at DESC)""".update.run()
    }

  def selectId(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, Option[RecruitmentRun]] =
    connectZIO {
      sql"SELECT $selectCols FROM recruitment_run WHERE run_id = $runId".query[RecruitmentRun].run().headOption
    }

  /** The club's latest run or, with `aliasOption`, its latest under any version of the criteria of that name. */
  def selectLatest(
    clubId: ClubId,
    aliasOption: Option[String]
  ): ZIO[PostgresClient, SQLException, Option[RecruitmentRun]] =
    connectZIO {
      sql"""SELECT $selectCols FROM recruitment_run
            WHERE club_id = $clubId
              AND ($aliasOption::text IS NULL OR criteria_id IN (
                SELECT criteria_id FROM recruitment_alias WHERE club_id = $clubId AND alias = $aliasOption
              ))
            ORDER BY started_at DESC LIMIT 1"""
        .query[RecruitmentRun].run().headOption
    }

  // One recruit job inserts exactly one run, so at most one row matches; ORDER BY + LIMIT 1 is defensive belt-and-braces.
  def selectByJobRunId(jobRunIdOption: JobRunId): ZIO[PostgresClient, SQLException, Option[RecruitmentRun]] =
    connectZIO {
      sql"SELECT $selectCols FROM recruitment_run WHERE job_run_id = $jobRunIdOption ORDER BY started_at DESC LIMIT 1"
        .query[RecruitmentRun].run().headOption
    }

  def insert(
    clubId: ClubId,
    criteriaId: Long,
    trigger: RunTrigger,
    startedAt: Instant,
    target: Option[Int],
    jobRunIdOption: Option[JobRunId],
    countedFrom: Option[Instant]
  ): ZIO[PostgresClient, SQLException, RecruitmentRunId] =
    connectZIO {
      sql"""INSERT INTO recruitment_run
              (club_id, criteria_id, trigger, started_at, candidates_found, target, job_run_id, counted_from)
            VALUES ($clubId, $criteriaId, $trigger, $startedAt, 0, $target, $jobRunIdOption, $countedFrom)
            RETURNING run_id""".query[RecruitmentRunId].run().headOption
    }.someOrFail(new SQLException("INSERT RETURNING produced no rows"))

  def update(item: RecruitmentRun): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""UPDATE recruitment_run SET completed_at = ${item.completedAt}, candidates_found = ${item.candidatesFound}
            WHERE run_id = ${item.runId}""".update.run()
    }

  // Set candidates_found without touching completed_at — used when a deferred-confirm run is confirmed after the fact
  // (the scout left it at 0; confirming flips its Deferred candidates to Invited and records how many). Rows affected.
  def setCandidatesFound(runId: RecruitmentRunId, count: Int): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"UPDATE recruitment_run SET candidates_found = $count WHERE run_id = $runId".update.run()
    }
}
