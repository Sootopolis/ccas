package ccas.analysis.apps.history

import zio.RIO

import ccas.analysis.tables.RunTrigger
import ccas.api.misc.subtypes.ClubSlug
import ccas.utils.ProgressDisplay
import ccas.utils.client.ChessComClient
import ccas.utils.sql.PostgresClient

object HistoryTestSupport {

  /** `ccas history` with no options, for `clubSlug`, outside any job: what a test means by "a History run". */
  def plainRun(clubSlug: ClubSlug): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    run(clubSlug, full = false, refreshMinHours = None)

  /** `ccas history --full` for `clubSlug`, outside any job. */
  def fullRun(clubSlug: ClubSlug): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    run(clubSlug, full = true, refreshMinHours = None)

  /** `ccas history --refresh` for `clubSlug`, outside any job. */
  def refreshRun(clubSlug: ClubSlug): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    run(clubSlug, full = false, refreshMinHours = Some(0))

  private def run(
    clubSlug: ClubSlug,
    full: Boolean,
    refreshMinHours: Option[Int]
  ): RIO[ProgressDisplay & ChessComClient & PostgresClient, Unit] =
    HistoryApp.discover(
      clubSlug = clubSlug,
      expectedClubIdOption = None,
      full = full,
      includeFinished = false,
      refreshMinHours = refreshMinHours,
      trigger = RunTrigger.Api,
      jobRunIdOption = None
    )
}
