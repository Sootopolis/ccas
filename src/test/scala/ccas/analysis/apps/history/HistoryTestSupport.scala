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
    HistoryApp.discover(
      clubSlug = clubSlug,
      expectedClubIdOption = None,
      full = false,
      includeFinished = false,
      refreshMinHours = None,
      trigger = RunTrigger.Api,
      jobRunIdOption = None
    )
}
