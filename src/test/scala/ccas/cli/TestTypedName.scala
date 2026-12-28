package ccas.cli

import zio.test.{assertTrue, Spec, ZIOSpecDefault}

import ccas.api.club.ApiClub
import ccas.api.misc.subtypes.{ClubSlug, Username}
import ccas.api.player.ApiPlayer

/** Tests how the CLI reads a typed club or player: by name, or by the address of a Chess.com page (#750). */
object TestTypedName extends ZIOSpecDefault {

  private val devon = ClubSlug("devon-chess")
  private val alice = Username("alice")

  /** The addresses not read as `expected`, which a passing case leaves empty. */
  private def misread[A](read: String => Either[String, A], expected: A)(addresses: String*): List[String] =
    addresses.toList.filterNot(read(_).contains(expected))

  override def spec: Spec[Any, Any] = suite("TestTypedName")(
    test("a club's page address names the club, whatever its scheme, host prefix, case, query or trailing slash") {
      val wrong = misread(TypedName.club, devon)(
        "https://www.chess.com/club/devon-chess",
        "https://www.chess.com/club/devon-chess/",
        "https://www.chess.com/club/devon-chess?ref_id=1&x=/club/other",
        "https://www.chess.com/club/devon-chess#members",
        "https://www.chess.com/club/devon-chess?ref=a|b^c%",
        "http://www.chess.com/club/devon-chess",
        "https://chess.com/club/devon-chess",
        "www.chess.com/club/devon-chess",
        "chess.com/club/devon-chess",
        "www.chess.com/club/devon-chess?from=https://www.chess.com/clubs",
        "HTTPS://WWW.Chess.com/Club/Devon-Chess",
        "  https://www.chess.com/club/devon-chess  ",
        "https://www.chess.com/club/devon-chess%20"
      )
      assertTrue(wrong.isEmpty)
    },
    test("a player's profile address names the player") {
      val wrong = misread(TypedName.player, alice)(
        "https://www.chess.com/member/alice",
        "https://www.chess.com/member/Alice/",
        "chess.com/member/alice?tab=games"
      )
      assertTrue(wrong.isEmpty)
    },
    test("a name with no slash is taken as typed, trimmed") {
      assertTrue(
        TypedName.club(" Devon-Chess ").contains(devon),
        TypedName.club("2048").contains(ClubSlug("2048")),
        TypedName.club("-e-e-").contains(ClubSlug("-e-e-")),
        TypedName.player(" Alice ").contains(alice),
        TypedName.player("-al_ice-").contains(Username("-al_ice-"))
      )
    },
    // `"$X"` with X unset. Read as a name, it would be sent as one (#568).
    test("a blank names no club and no player") {
      assertTrue(
        List("", "  ").forall(TypedName.club(_) == Left("club slug must not be blank")),
        List("", "  ").forall(TypedName.player(_) == Left("username must not be blank"))
      )
    },
    test("the address the CLI prints for a club or player reads back as that name") {
      assertTrue(
        TypedName.club(ApiClub.getProfileUrl(devon).encode).contains(devon),
        TypedName.player(ApiPlayer.getProfileUrl(alice).encode).contains(alice)
      )
    },
    test("a player's page given for a club, and a club's for a player, is refused by what it is") {
      assertTrue(
        TypedName.club("https://www.chess.com/member/alice") == Left(
          "'https://www.chess.com/member/alice' is a player's page, not a club's, which is " +
            "https://www.chess.com/club/<slug>"
        ),
        TypedName.player("https://www.chess.com/club/devon-chess") == Left(
          "'https://www.chess.com/club/devon-chess' is a club's page, not a player's, which is " +
            "https://www.chess.com/member/<username>"
        )
      )
    },
    // The word after `/club/` is the kind of page there, not a club, so reading it would name the wrong one.
    test("a page under a club's or a player's is refused, naming the address to give") {
      val clubs = List(
        "https://www.chess.com/club/members/devon-chess",
        "https://www.chess.com/club/matches/devon-chess",
        "https://www.chess.com/club/matches/1650919",
        "https://www.chess.com/club/devon-chess/members"
      ).filterNot { address =>
        TypedName.club(address) == Left(
          s"'$address' is neither a club's slug nor a club's own page, https://www.chess.com/club/<slug>"
        )
      }
      val stats = "https://www.chess.com/member/alice/stats"
      assertTrue(
        clubs.isEmpty,
        TypedName.player(stats) == Left(
          s"'$stats' is neither a username nor a player's own page, https://www.chess.com/member/<username>"
        )
      )
    },
    test("another site's address, the API's, and text that is no address are refused") {
      val refused = List(
        "https://lichess.org/team/devon-chess",
        "https://www.chess.com.example.org/club/devon-chess",
        "https://api.chess.com/pub/club/devon-chess",
        "https://www.chess.com/tournament/devon-chess",
        "https://www.chess.com/club",
        "https://www.chess.com/club/%20",
        "https://www.chess.com/member/%20",
        "https://www.chess.com/",
        "https://www.chess.com/club/devon chess",
        "club/devon-chess",
        "devon-chess/",
        "/",
        "://"
      )
      val clubs =
        refused.filterNot(TypedName.club(_).left.exists(_.contains("is neither a club's slug nor a club's own page")))
      val players = refused.filterNot(TypedName.player(_).left.exists(_.contains("is neither a username nor a")))
      assertTrue(clubs.isEmpty, players.isEmpty)
    }
  )
}
