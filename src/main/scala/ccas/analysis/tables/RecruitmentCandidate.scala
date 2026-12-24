package ccas.analysis.tables

import java.sql.SQLException
import java.time.Instant

import scala.annotation.unused

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.analysis.tables.CandidateOutcome.given
import ccas.analysis.tables.CandidateSource.given
import ccas.analysis.tables.RejectionReason.given
import ccas.analysis.tables.subtypes.RecruitmentRunId
import ccas.api.misc.subtypes.{ClubId, PlayerId}
import ccas.utils.sql.DbCodecs.given
import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.{connectZIO, transactZIO}

final case class RecruitmentCandidate(
  runId: RecruitmentRunId,
  playerId: PlayerId,
  evaluatedAt: Instant,
  outcome: CandidateOutcome,
  rejectionReason: Option[RejectionReason],
  errorMessage: Option[String],
  /** None on rows from before #709. */
  source: Option[CandidateSource]
) derives DbCodec

/** How many of a run's candidates one check rejected with one outcome. `reasonOption` is empty only on `Rejected` rows
  * from before #430.
  */
final case class RejectionCount(reasonOption: Option[RejectionReason], outcome: CandidateOutcome, count: Int)
    derives DbCodec

/** How many of a run's candidates came from one source, and how many of those passed every check. */
final case class SourceCount(source: CandidateSource, evaluated: Int, passed: Int) derives DbCodec

object RecruitmentCandidate {
  private val selectCols = SqlLiteral(
    "run_id, player_id, evaluated_at, outcome, rejection_reason, error_message, source"
  )

  private val selectColsRc = SqlLiteral(
    "rc.run_id, rc.player_id, rc.evaluated_at, rc.outcome, rc.rejection_reason, rc.error_message, rc.source"
  )

  def createTable: ZIO[PostgresClient, SQLException, Int] =
    transactZIO {
      sql"""CREATE TABLE IF NOT EXISTS recruitment_candidate (
              run_id            BIGINT NOT NULL,
              player_id         BIGINT NOT NULL,
              evaluated_at      TIMESTAMPTZ NOT NULL,
              outcome           TEXT NOT NULL CHECK (outcome IN ('Invited', 'Rejected', 'Error', 'Deferred', 'RejectedFromCache')),
              rejection_reason  TEXT,
              error_message     TEXT,
              source            TEXT,
              -- `Rejected` rows from before #430 have no reason, so a `Rejected` row may lack one; a cache rejection must
              -- have one, and no other row may.
              CONSTRAINT recruitment_candidate_rejection_reason_check CHECK (CASE outcome
                WHEN 'Rejected' THEN TRUE
                WHEN 'RejectedFromCache' THEN rejection_reason IS NOT NULL
                ELSE rejection_reason IS NULL
              END),
              CONSTRAINT recruitment_candidate_error_message_check CHECK ((outcome = 'Error') = (error_message IS NOT NULL)),
              PRIMARY KEY (run_id, player_id),
              FOREIGN KEY (run_id) REFERENCES recruitment_run (run_id) ON DELETE RESTRICT,
              FOREIGN KEY (player_id) REFERENCES player (player_id) ON DELETE RESTRICT
            )""".update.run()
      sql"""CREATE INDEX IF NOT EXISTS idx_rc_player_outcome_eval
            ON recruitment_candidate (player_id, outcome, evaluated_at DESC)""".update.run()
    }

  @unused // tests' read-back: production reads a run one outcome at a time
  def selectByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    connectZIO {
      sql"SELECT $selectCols FROM recruitment_candidate WHERE run_id = $runId".query[RecruitmentCandidate].run().toList
    }

  def selectInvitedByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    connectZIO {
      sql"""SELECT $selectCols FROM recruitment_candidate WHERE run_id = $runId AND outcome = ${CandidateOutcome.Invited}
            ORDER BY player_id"""
        .query[RecruitmentCandidate].run().toList
    }

  def selectLatestInvitedByClub(
    playerId: PlayerId,
    clubId: ClubId
  ): ZIO[PostgresClient, SQLException, Option[RecruitmentCandidate]] =
    connectZIO {
      sql"""SELECT $selectColsRc FROM recruitment_candidate rc
            JOIN recruitment_run rr ON rc.run_id = rr.run_id
            WHERE rc.player_id = $playerId AND rr.club_id = $clubId AND rc.outcome = ${CandidateOutcome.Invited}
            ORDER BY rc.evaluated_at DESC LIMIT 1""".query[RecruitmentCandidate].run().headOption
    }

  /** Every invite the club has sent any of `playerIds`. */
  def selectInvitesByClub(
    playerIds: Iterable[PlayerId],
    clubId: ClubId
  ): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    if (playerIds.isEmpty) { ZIO.succeed(Nil) }
    else {
      connectZIO {
        val ids = playerIds.toList
        sql"""SELECT $selectColsRc FROM recruitment_candidate rc
              JOIN recruitment_run rr ON rc.run_id = rr.run_id
              WHERE rc.player_id = ANY($ids) AND rr.club_id = $clubId AND rc.outcome = ${CandidateOutcome.Invited}
              ORDER BY rc.player_id, rc.evaluated_at""".query[RecruitmentCandidate].run().toList
      }
    }

  /** The players the club has invited since `after`, itself left out. */
  def selectInvitedIdsAfter(clubId: ClubId, after: Instant): ZIO[PostgresClient, SQLException, Set[PlayerId]] =
    connectZIO {
      sql"""SELECT DISTINCT rc.player_id FROM recruitment_candidate rc
            JOIN recruitment_run rr ON rc.run_id = rr.run_id
            WHERE rr.club_id = $clubId AND rc.outcome = ${CandidateOutcome.Invited} AND rc.evaluated_at > $after"""
        .query[PlayerId].run().toSet
    }

  /** The players rejected since `after`, itself left out, under any version of the club's criteria of that name. A
    * rejection on cached figures alone does not count, nor does one for finding no one by the name, which checked nobody
    * (#719).
    */
  def selectRejectedIdsAfter(
    clubId: ClubId,
    alias: String,
    after: Instant
  ): ZIO[PostgresClient, SQLException, Set[PlayerId]] =
    connectZIO {
      sql"""SELECT DISTINCT rc.player_id FROM recruitment_candidate rc
            JOIN recruitment_run rr ON rc.run_id = rr.run_id
            WHERE rr.club_id = $clubId
              AND rr.criteria_id IN (
                SELECT criteria_id FROM recruitment_alias WHERE club_id = $clubId AND alias = $alias
              )
              AND rc.outcome = ${CandidateOutcome.Rejected} AND rc.evaluated_at > $after
              AND rc.rejection_reason IS DISTINCT FROM ${RejectionReason.NameNotFound}""".query[PlayerId].run().toSet
    }

  /** Everyone invited by the club's runs that started from `from` to `to`, both included. With `aliasOption`, only by
    * those under the criteria of that name, whichever version each run used.
    */
  def selectInvitedSince(
    clubId: ClubId,
    aliasOption: Option[String],
    from: Instant,
    to: Instant
  ): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    connectZIO {
      // Spans several runs, so a player invited in more than one has multiple rows. DISTINCT ON keeps one per
      // player — the latest invite wins — and leads ORDER BY with player_id so the output stays ascending.
      sql"""SELECT DISTINCT ON (rc.player_id) $selectColsRc FROM recruitment_candidate rc
            JOIN recruitment_run rr ON rc.run_id = rr.run_id
            WHERE rr.club_id = $clubId
              AND ($aliasOption::text IS NULL OR rr.criteria_id IN (
                SELECT criteria_id FROM recruitment_alias WHERE club_id = $clubId AND alias = $aliasOption
              ))
              AND rr.started_at >= $from AND rr.started_at <= $to
              AND rc.outcome = ${CandidateOutcome.Invited}
            ORDER BY rc.player_id, rc.evaluated_at DESC, rc.run_id DESC"""
        .query[RecruitmentCandidate].run().toList
    }

  /** The invites `run` counts, as they stand now: its own and, for a cumulative run, those [[selectInvitedSince]] finds
    * from `countedFrom` to its start, including any confirmed only after this run set its target. Those are counted
    * whatever criteria they passed, since the operator enters every name on the same invitation page (#714).
    */
  def selectCountedBy(run: RecruitmentRun): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    run.countedFrom match {
      case Some(from) => selectInvitedSince(run.clubId, aliasOption = None, from = from, to = run.startedAt)
      case None       => selectInvitedByRun(run.runId)
    }

  def selectCountByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"SELECT COUNT(*) FROM recruitment_candidate WHERE run_id = $runId"
        .query[Int].run().headOption
    }.someOrFail(new SQLException("COUNT query produced no rows"))

  /** How many of a run's `Deferred` rows are not among `foundIds`: the candidates it holds for the next run. */
  def selectHeldCountByRun(runId: RecruitmentRunId, foundIds: List[PlayerId]): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""SELECT COUNT(*) FROM recruitment_candidate
            WHERE run_id = $runId AND outcome = ${CandidateOutcome.Deferred} AND player_id <> ALL($foundIds)"""
        .query[Int].run().headOption
    }.someOrFail(new SQLException("COUNT query produced no rows"))

  def selectRejectionCountsByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, List[RejectionCount]] =
    connectZIO {
      sql"""SELECT rejection_reason, outcome, COUNT(*) FROM recruitment_candidate
            WHERE run_id = $runId AND outcome IN (${CandidateOutcome.Rejected}, ${CandidateOutcome.RejectedFromCache})
            GROUP BY rejection_reason, outcome"""
        .query[RejectionCount].run().toList
    }

  /** A run's candidates by source, leaving out any without one. */
  def selectSourceCountsByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, List[SourceCount]] =
    connectZIO {
      sql"""SELECT source, COUNT(*),
              COUNT(*) FILTER (WHERE outcome IN (${CandidateOutcome.Invited}, ${CandidateOutcome.Deferred}))
            FROM recruitment_candidate WHERE run_id = $runId AND source IS NOT NULL
            GROUP BY source""".query[SourceCount].run().toList
    }

  // The run's still-deferred candidates the operator will confirm, for the interactive `ccas recruit` confirm prompt (a
  // deferred-confirm run leaves everything Deferred; the operator reviews these before any are marked Invited). Capped
  // at the run's remaining budget — `target` minus those already Invited this run — so a chunk overshoot isn't
  // shown/confirmed above target and a re-fetch after a partial confirm shows only what's still confirmable. The excess
  // stays Deferred and carries to the next run. Legacy runs (NULL target) fall through to `LIMIT NULL` (no cap). Ordered
  // by player_id to match `selectInvitedByRun` and `confirmDeferredByRun`.
  def selectDeferredByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    connectZIO {
      sql"""SELECT $selectCols FROM recruitment_candidate WHERE run_id = $runId AND outcome = ${CandidateOutcome.Deferred}
            ORDER BY player_id
            LIMIT (SELECT CASE WHEN rr.target IS NULL THEN NULL
                               ELSE GREATEST(rr.target - (SELECT COUNT(*) FROM recruitment_candidate
                                                          WHERE run_id = $runId AND outcome = ${CandidateOutcome.Invited}), 0)
                          END
                   FROM recruitment_run rr WHERE rr.run_id = $runId)"""
        .query[RecruitmentCandidate].run().toList
    }

  // Confirm a deferred-confirm run: flip its remaining-budget Deferred candidates (lowest player_ids first) to Invited.
  // Matches `selectDeferredByRun`'s cap+order so the operator invites exactly what the prompt showed. The cap is
  // `target - already-invited-this-run`, so a re-POST after a full confirm flips 0 (idempotent, per the endpoint's
  // contract) rather than sweeping up the still-Deferred overshoot; that excess carries to the next run. Legacy runs
  // (NULL target) flip all Deferred. Returns rows affected (0 if already confirmed or nothing found), so the caller can
  // update `recruitment_run.candidates_found`.
  def confirmDeferredByRun(runId: RecruitmentRunId): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""UPDATE recruitment_candidate SET outcome = ${CandidateOutcome.Invited}
            WHERE run_id = $runId AND player_id IN (
              SELECT player_id FROM recruitment_candidate
              WHERE run_id = $runId AND outcome = ${CandidateOutcome.Deferred}
              ORDER BY player_id
              LIMIT (SELECT CASE WHEN rr.target IS NULL THEN NULL
                                 ELSE GREATEST(rr.target - (SELECT COUNT(*) FROM recruitment_candidate
                                                            WHERE run_id = $runId AND outcome = ${CandidateOutcome.Invited}), 0)
                            END
                     FROM recruitment_run rr WHERE rr.run_id = $runId)
            ) AND outcome = ${CandidateOutcome.Deferred}""".update.run()
    }

  /** Returns deferred candidates for a club that a later run has not invited or rejected, from cache or not. */
  def selectDeferredByClub(clubId: ClubId): ZIO[PostgresClient, SQLException, List[RecruitmentCandidate]] =
    connectZIO {
      sql"""SELECT $selectColsRc FROM recruitment_candidate rc
            JOIN recruitment_run rr ON rc.run_id = rr.run_id
            WHERE rr.club_id = $clubId AND rc.outcome = ${CandidateOutcome.Deferred}
              AND NOT EXISTS (
                SELECT 1 FROM recruitment_candidate rc2
                JOIN recruitment_run rr2 ON rc2.run_id = rr2.run_id
                WHERE rr2.club_id = $clubId AND rc2.player_id = rc.player_id
                  AND rc2.outcome IN (${CandidateOutcome.Invited}, ${CandidateOutcome.Rejected}, ${CandidateOutcome.RejectedFromCache})
                  AND rc2.evaluated_at > rc.evaluated_at
              )
            ORDER BY rc.evaluated_at DESC"""
        .query[RecruitmentCandidate].run().toList
    }

  /** Writes nothing when the run already holds a row for the player: 0 means another evaluation claimed them first. */
  def insertIfNew(item: RecruitmentCandidate): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""INSERT INTO recruitment_candidate
              (run_id, player_id, evaluated_at, outcome, rejection_reason, error_message, source)
            VALUES (${item.runId}, ${item.playerId}, ${item.evaluatedAt}, ${item.outcome}, ${item.rejectionReason},
              ${item.errorMessage}, ${item.source})
            ON CONFLICT (run_id, player_id) DO NOTHING""".update.run()
    }

  /** Puts `item` in place of the run's row for the player if that one says only that no name led to them: 0 when it says
    * anything else, or there is none.
    */
  def replaceNameNotFound(item: RecruitmentCandidate): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""UPDATE recruitment_candidate
            SET evaluated_at = ${item.evaluatedAt}, outcome = ${item.outcome}, rejection_reason = ${item.rejectionReason},
              error_message = ${item.errorMessage}, source = ${item.source}
            WHERE run_id = ${item.runId} AND player_id = ${item.playerId}
              AND rejection_reason = ${RejectionReason.NameNotFound}""".update.run()
    }

  def updateOutcome(
    runId: RecruitmentRunId,
    playerId: PlayerId,
    outcome: CandidateOutcome
  ): ZIO[PostgresClient, SQLException, Int] =
    connectZIO {
      sql"""UPDATE recruitment_candidate SET outcome = $outcome
            WHERE run_id = $runId AND player_id = $playerId""".update.run()
    }
}
