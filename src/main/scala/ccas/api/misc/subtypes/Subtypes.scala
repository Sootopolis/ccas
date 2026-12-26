package ccas.api.misc.subtypes

import java.util.Locale

import zio.http.URL

import ccas.utils.opaque.{LongCompanion, ShortCompanion, StringCompanion, StringKeyCompanion}

type Elo = Elo.Type

object Elo extends ShortCompanion {
  override protected def validateRaw(raw: Short): Either[String, Short] =
    Either.cond(raw >= 0, raw, s"$name must be >= 0")
}

type PlayerId = PlayerId.Type

object PlayerId extends LongCompanion {
  override protected def validateRaw(raw: Long): Either[String, Long] =
    Either.cond(raw >= 0L, raw, s"$name must be >= 0")
}

type Username = Username.Type

object Username extends StringKeyCompanion {
  override protected def normalise(raw: String): String = raw.toLowerCase
  override protected def validateRaw(raw: String): Either[String, String] =
    Either.cond(raw.nonEmpty, raw, s"$name must not be empty")
}

type ClubId = ClubId.Type

object ClubId extends LongCompanion {
  override protected def validateRaw(raw: Long): Either[String, Long] =
    Either.cond(raw >= 0L, raw, s"$name must be >= 0")
}

type ClubSlug = ClubSlug.Type

object ClubSlug extends StringKeyCompanion {
  override protected def normalise(raw: String): String = raw.toLowerCase
  override protected def validateRaw(raw: String): Either[String, String] =
    Either.cond(raw.nonEmpty, raw, s"$name must not be empty")

  /** The club a `@id` names, for a caller that must have one: a URL carrying no slug is a malformed response, the
    * same class of fault as a body that fails to decode, so it throws as [[ClubMatchId.fromUrl]] does.
    */
  def fromUrl(url: URL): ClubSlug = fromUrlOption(url).getOrElse(
    throw new IllegalArgumentException(s"$name.fromUrl($url): no slug in the path")
  )

  /** [[fromUrl]] for a caller comparing against a slug it already has, where a URL naming no club is simply not the
    * one being looked for.
    */
  def fromUrlOption(url: URL): Option[ClubSlug] =
    url.path.segments.lastOption.flatMap(segment => validated(segment).toOption)
}

type ClubMatchId = ClubMatchId.Type

object ClubMatchId extends LongCompanion {
  override protected def validateRaw(raw: Long): Either[String, Long] =
    Either.cond(raw >= 0L, raw, s"$name must be >= 0")

  def fromUrl(url: URL): ClubMatchId = validated(url.path.segments.last.toLong).fold(
    msg => throw new IllegalArgumentException(s"$name.fromUrl($url): $msg"),
    identity
  )
}

type TournamentSlug = TournamentSlug.Type

object TournamentSlug extends StringCompanion {
  override protected def normalise(raw: String): String = raw.toLowerCase
  override protected def validateRaw(raw: String): Either[String, String] =
    Either.cond(raw.nonEmpty, raw, s"$name must not be empty")

  def fromUrl(url: URL): TournamentSlug = validated(url.path.segments.last).fold(
    msg => throw new IllegalArgumentException(s"$name.fromUrl($url): $msg"),
    identity
  )
}

type CountryCode = CountryCode.Type

/** A country as Chess.com codes it, which is not quite ISO 3166: see docs/chess-com-api.md, "Country codes are
  * Chess.com's own". Before removing a code, check that no stored criteria hold it, since reading them would fail.
  */
object CountryCode extends StringCompanion {
  private val Known: Set[String] =
    """AD AE AF AG AI AL AM AO AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BM BN
      |BO BR BS BT BW BY BZ CA CD CF CG CH CI CL CM CN CO CR CU CV CW CY CZ DE DJ DK
      |DM DO DZ EC EE EG EH ER ES ET EU FI FJ FK FM FO FR GA GB GD GE GF GG GH GI GL
      |GM GN GP GQ GR GS GT GU GW GY HK HN HR HT HU ID IE IL IM IN IQ IR IS IT JE JM
      |JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC
      |MD ME MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NG NI NL
      |NO NP NR NU NZ OM PA PE PF PG PH PK PL PM PR PS PT PW PY QA RE RO RS RU RW SA
      |SB SC SD SE SG SI SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TG TH TJ TL TM TN
      |TO TR TT TV TW TZ UA UG US UY UZ VA VC VE VG VI VN VU WS XA XB XC XE XG XK XO
      |XP XS XT XW XX YE YT ZA ZM ZW""".stripMargin.split("\\s+").toSet

  override protected def normalise(raw: String): String = raw.toUpperCase(Locale.ROOT)
  override protected def validateRaw(raw: String): Either[String, String] =
    Either.cond(Known.contains(raw), raw, s"'$raw' is not a country code Chess.com uses")

  /** The code an operator typed, in either case, or why it is none. */
  def parse(typed: String): Either[String, CountryCode] = validated(typed)
}
