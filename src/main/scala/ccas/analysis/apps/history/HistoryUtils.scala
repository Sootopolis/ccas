package ccas.analysis.apps.history

import zio.{Promise, Ref, ZIO}

import ccas.api.clubmatch.{ApiDailyMatch, ApiLiveMatch}
import ccas.api.misc.subtypes.{ClubId, ClubMatchId, ClubSlug, PlayerId, Username}
import ccas.utils.client.ChessComClient

private[history] object HistoryUtils {

  final case class DiscoveredPlayer(playerId: PlayerId, username: Username)

  /** `skipped`: members queried by an earlier run, or holding no name to query under. */
  final case class MemberSeedResult(seeded: Int, queried: Int, failed: Int, skipped: Int)

  object MemberSeedResult {
    val empty: MemberSeedResult = MemberSeedResult(seeded = 0, queried = 0, failed = 0, skipped = 0)
  }

  final case class RunStats(
    membersQueried: Int = 0,
    membersSkipped: Int = 0,
    membersFailed: Int = 0,
    matchesSeeded: Int = 0,
    matchesProcessed: Int,
    matchesFailed: Int,
    matchesReadFromBoards: Int,
    matchesAborted: Int,
    matchesUnidentified: Int,
    matchesBoardsUpdated: Int,
    matchesRefreshed: Int = 0,
    playersDiscovered: Int,
    playersKnown: Int,
    playersFailed: Int,
    waveCount: Int,
    pendingRemaining: Int = 0,
    refreshMatchUnchanged: Int,
    seedClubMatchesUnchanged: Int,
    seedPlayerMatchesUnchanged: Int
  ) {

    /** These stats with Phase 2's seeding totals. */
    def withSeeding(memberSeed: MemberSeedResult, seedClub: Int, seedStale: Int): RunStats =
      copy(
        membersQueried = memberSeed.queried,
        membersSkipped = memberSeed.skipped,
        membersFailed = memberSeed.failed,
        matchesSeeded = seedClub + memberSeed.seeded + seedStale
      )
  }

  /** Shared mutable state for concurrent Phase 3 processing: API response caches (deduplicated via Promises), a player
    * lookup map, the players whose match lists need no crawl from the waves (the run's starting set, those earlier runs
    * queried, and those queued), and counters for statistics.
    */
  class ProcessingContext(
    val client: ChessComClient,
    val clubId: ClubId,
    val clubSlug: ClubSlug,
    val matchCache: Ref[Map[ClubMatchId, Promise[Throwable, ApiDailyMatch]]],
    val liveMatchCache: Ref[Map[ClubMatchId, Promise[Throwable, ApiLiveMatch]]],
    val discoveryCache: Ref[Map[String, Promise[Throwable, Option[DiscoveredPlayer]]]],
    val clubCache: Ref[Map[String, Promise[Throwable, Option[ClubId]]]],
    val knownPlayers: Ref[Map[String, PlayerId]],
    val crawledPlayers: Ref[Set[PlayerId]],
    val newPlayers: Ref[Set[DiscoveredPlayer]],
    val wavesStarted: Ref[Int],
    val matchesProcessed: Ref[Int],
    val matchesFailed: Ref[Int],
    val matchesReadFromBoards: Ref[Int],
    val matchesAborted: Ref[Int],
    val matchesUnidentified: Ref[Int],
    val playersDiscovered: Ref[Int],
    val playersKnown: Ref[Int],
    val playersFailed: Ref[Int],
    val matchesBoardsUpdated: Ref[Int],
    val refreshMatchUnchanged: Ref[Int],
    val seedClubMatchesUnchanged: Ref[Int],
    val seedPlayerMatchesUnchanged: Ref[Int]
  )

  object ProcessingContext {
    def make(
      client: ChessComClient,
      clubId: ClubId,
      clubSlug: ClubSlug,
      initialKnownPlayers: Map[String, PlayerId],
      initialCrawledPlayers: Set[PlayerId]
    ): ZIO[Any, Nothing, ProcessingContext] =
      for {
        matchCache                 <- Ref.make(Map.empty[ClubMatchId, Promise[Throwable, ApiDailyMatch]])
        liveMatchCache             <- Ref.make(Map.empty[ClubMatchId, Promise[Throwable, ApiLiveMatch]])
        discoveryCache             <- Ref.make(Map.empty[String, Promise[Throwable, Option[DiscoveredPlayer]]])
        clubCache                  <- Ref.make(Map.empty[String, Promise[Throwable, Option[ClubId]]])
        knownPlayers               <- Ref.make(initialKnownPlayers)
        crawledPlayers             <- Ref.make(initialCrawledPlayers)
        newPlayers                 <- Ref.make(Set.empty[DiscoveredPlayer])
        wavesStarted               <- Ref.make(0)
        matchesProcessed           <- Ref.make(0)
        matchesFailed              <- Ref.make(0)
        matchesReadFromBoards      <- Ref.make(0)
        matchesAborted             <- Ref.make(0)
        matchesUnidentified        <- Ref.make(0)
        playersDiscovered          <- Ref.make(0)
        playersKnown               <- Ref.make(0)
        playersFailed              <- Ref.make(0)
        matchesBoardsUpdated       <- Ref.make(0)
        refreshMatchUnchanged      <- Ref.make(0)
        seedClubMatchesUnchanged   <- Ref.make(0)
        seedPlayerMatchesUnchanged <- Ref.make(0)
      } yield new ProcessingContext(
        client,
        clubId,
        clubSlug,
        matchCache,
        liveMatchCache,
        discoveryCache,
        clubCache,
        knownPlayers,
        crawledPlayers,
        newPlayers,
        wavesStarted,
        matchesProcessed,
        matchesFailed,
        matchesReadFromBoards,
        matchesAborted,
        matchesUnidentified,
        playersDiscovered,
        playersKnown,
        playersFailed,
        matchesBoardsUpdated,
        refreshMatchUnchanged,
        seedClubMatchesUnchanged,
        seedPlayerMatchesUnchanged
      )
  }
}
