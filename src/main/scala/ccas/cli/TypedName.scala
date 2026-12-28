package ccas.cli

import zio.http.URL

import ccas.api.misc.Hosts
import ccas.api.misc.subtypes.{ClubSlug, Username}

/** Reads a club or player as an operator names one: by its name, or by the address of its page on Chess.com, pasted
  * from a browser (#750). No name has a slash in it and every page's address does, so a slash tells them apart.
  */
private[cli] object TypedName {

  /** Whose own page an address is. */
  private enum Page {
    case OfClub(slug: String)
    case OfPlayer(username: String)
  }

  private val ClubPage   = s"${Hosts.website.addPath("club").encode}/<slug>"
  private val PlayerPage = s"${Hosts.website.addPath("member").encode}/<username>"

  /** The club `typed` names, or why it names none. */
  def club(typed: String): Either[String, ClubSlug] =
    read(
      typed,
      blank = "club slug must not be blank",
      wrongPage = s"not a club's, which is $ClubPage",
      noPage = s"neither a club's slug nor a club's own page, $ClubPage"
    ) { case Page.OfClub(slug) => slug }.map(ClubSlug(_))

  /** The player `typed` names, or why it names none. */
  def player(typed: String): Either[String, Username] =
    read(
      typed,
      blank = "username must not be blank",
      wrongPage = s"not a player's, which is $PlayerPage",
      noPage = s"neither a username nor a player's own page, $PlayerPage"
    ) { case Page.OfPlayer(username) => username }.map(Username(_))

  // `wanted` takes the name from a page of the kind asked for; the texts say what is wrong with anything else.
  private def read(typed: String, blank: String, wrongPage: String, noPage: String)(
    wanted: PartialFunction[Page, String]
  ): Either[String, String] = {
    val text = typed.trim
    if (text.isEmpty) { Left(blank) }
    else if (!text.contains('/')) { Right(text) }
    else {
      val pageOption = pageAt(text)
      pageOption.collect(wanted).toRight(pageOption match {
        case Some(Page.OfClub(_))   => s"'$text' is a club's page, $wrongPage"
        case Some(Page.OfPlayer(_)) => s"'$text' is a player's page, $wrongPage"
        case None                   => s"'$text' is $noPage"
      })
    }
  }

  private def pageAt(address: String): Option[Page] = {
    // What follows a `?` or `#` names no page, and `URL.decode` refuses some characters browsers leave in it.
    val page = address.takeWhile(char => char != '?' && char != '#')
    // Some browsers hide the scheme, so an address may be typed or pasted without one.
    val absolute = if (page.takeWhile(_ != '/').endsWith(":")) { page }
    else { s"https://$page" }
    URL.decode(absolute).toOption.filter(isWebsite).flatMap { url =>
      // In any case, as the names themselves are read, and without the spaces a sloppy copy leaves as `%20`.
      url.path.segments.toList.map(_.trim.toLowerCase).filter(_.nonEmpty) match {
        // Nothing longer: a club's member list is `/club/members/<slug>`, and a match `/club/matches/<id>`.
        case List("club", slug)       => Some(Page.OfClub(slug))
        case List("member", username) => Some(Page.OfPlayer(username))
        case _                        => None
      }
    }
  }

  private def isWebsite(url: URL): Boolean =
    url.host.exists(host => Hosts.website.host.contains(s"www.${host.toLowerCase.stripPrefix("www.")}"))
}
