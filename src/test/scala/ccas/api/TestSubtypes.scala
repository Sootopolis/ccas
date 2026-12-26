package ccas.api

import scala.util.Try

import zio.http.URL
import zio.json.{DecoderOps, EncoderOps}
import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.api.misc.subtypes.*

object TestSubtypes extends ZIOSpecDefault {
  override def spec: Spec[Any, Nothing] = suite("TestSubtypes")(
    suiteElo,
    suitePlayerId,
    suiteUsername,
    suiteClubId,
    suiteClubSlug,
    suiteClubMatchId,
    suiteTournamentSlug,
    suiteCountryCode
  )

  // --- CountryCode (StringCompanion, normalises to capitals, known codes only) ---

  private def suiteCountryCode = suite("CountryCode")(
    test("a country code is read in either case and held in capitals") {
      assertTrue(
        CountryCode.parse("gb").map(_.value) == Right("GB"),
        "\"gb\"".fromJson[CountryCode].map(_.toJson) == Right("\"GB\"")
      )
    },
    test("a code Chess.com doesn't use is refused, however well formed") {
      assertTrue(
        CountryCode.parse("uk") == Left("'UK' is not a country code Chess.com uses"),
        List("EN", "GBR", "G", "", "G B").forall(CountryCode.parse(_).isLeft),
        "\"UK\"".fromJson[CountryCode].isLeft
      )
    },
    test("Chess.com's own codes, which ISO 3166 lacks, are accepted") {
      assertTrue(List("XE", "XS", "XW", "EU", "XO", "XT", "XX").forall(CountryCode.parse(_).isRight))
    }
  )

  // --- Elo (ShortCompanion) ---

  private def suiteElo = suite("Elo")(
    test("accepts zero") {
      assertTrue("0".fromJson[Elo] == Right(Elo(0)))
    },
    test("accepts positive") {
      assertTrue("2800".fromJson[Elo] == Right(Elo(2800)))
    },
    test("rejects negative") {
      assertTrue("-1".fromJson[Elo].isLeft)
    },
    test("JSON roundtrip") {
      val elo = Elo(1500)
      assertTrue(elo.toJson.fromJson[Elo] == Right(elo))
    }
  )

  // --- PlayerId (LongCompanion) ---

  private def suitePlayerId = suite("PlayerId")(
    test("accepts zero") {
      assertTrue("0".fromJson[PlayerId] == Right(PlayerId(0)))
    },
    test("rejects negative") {
      assertTrue("-1".fromJson[PlayerId].isLeft)
    },
    test("JSON roundtrip") {
      val pid = PlayerId(12345678L)
      assertTrue(pid.toJson.fromJson[PlayerId] == Right(pid))
    }
  )

  // --- Username (StringKeyCompanion, normalises to lowercase) ---

  private def suiteUsername = suite("Username")(
    test("normalises to lowercase") {
      assertTrue(Username("AlIcE") == Username("alice"))
    },
    test("rejects empty string") {
      assertTrue("\"\"".fromJson[Username].isLeft)
    },
    test("JSON decode normalises") {
      assertTrue("\"BOB\"".fromJson[Username] == Right(Username("bob")))
    },
    test("JSON roundtrip") {
      val u = Username("charlie")
      assertTrue(u.toJson.fromJson[Username] == Right(u))
    }
  )

  // --- ClubId (LongCompanion) ---

  private def suiteClubId = suite("ClubId")(
    test("accepts zero") {
      assertTrue("0".fromJson[ClubId] == Right(ClubId(0)))
    },
    test("rejects negative") {
      assertTrue("-1".fromJson[ClubId].isLeft)
    }
  )

  // --- ClubSlug (StringKeyCompanion, normalises to lowercase) ---

  private def suiteClubSlug = suite("ClubSlug")(
    test("normalises to lowercase") {
      assertTrue(ClubSlug("My-Club") == ClubSlug("my-club"))
    },
    test("rejects empty string") {
      assertTrue("\"\"".fromJson[ClubSlug].isLeft)
    },
    test("JSON roundtrip") {
      val s = ClubSlug("devon-chess")
      assertTrue(s.toJson.fromJson[ClubSlug] == Right(s))
    },
    test("fromUrl takes the last path segment, and throws on a URL that names no club") {
      val named   = URL.decode("https://api.chess.com/pub/club/devon-chess").toOption.get
      val unnamed = URL.decode("https://api.chess.com").toOption.get
      assertTrue(
        ClubSlug.fromUrl(named) == ClubSlug("devon-chess"),
        Try(ClubSlug.fromUrl(unnamed)).isFailure
      )
    },
    test("fromUrlOption answers None for a URL that names no club, rather than an empty slug") {
      val unnamed = URL.decode("https://api.chess.com").toOption.get
      assertTrue(ClubSlug.fromUrlOption(unnamed).isEmpty)
    }
  )

  // --- ClubMatchId (LongCompanion + fromUrl) ---

  private def suiteClubMatchId = suite("ClubMatchId")(
    test("accepts zero") {
      assertTrue("0".fromJson[ClubMatchId] == Right(ClubMatchId(0)))
    },
    test("rejects negative") {
      assertTrue("-1".fromJson[ClubMatchId].isLeft)
    },
    test("fromUrl extracts ID from last path segment") {
      val url = URL.decode("https://api.chess.com/pub/match/1650919").toOption.get
      assertTrue(ClubMatchId.fromUrl(url) == ClubMatchId(1650919))
    }
  )

  // --- TournamentSlug (StringCompanion + fromUrl, normalises to lowercase) ---

  private def suiteTournamentSlug = suite("TournamentSlug")(
    test("normalises to lowercase") {
      assertTrue(TournamentSlug("My-Tourney") == TournamentSlug("my-tourney"))
    },
    test("rejects empty string") {
      assertTrue("\"\"".fromJson[TournamentSlug].isLeft)
    },
    test("fromUrl extracts slug from last path segment") {
      val url = URL.decode("https://api.chess.com/pub/tournament/tourney-abc").toOption.get
      assertTrue(TournamentSlug.fromUrl(url) == TournamentSlug("tourney-abc"))
    }
  )
}
