package ccas.utils.json

import zio.http.URL

/** An answer from `url` that did not decode. `reason` is the decoder's own words, for a caller that names the page
  * itself; `responseBody` is the text that failed, kept so `api_fetch_failure` can record what did not parse.
  */
class JsonDecodingException(val url: URL, val reason: String, val responseBody: Option[String])
    extends Exception(s"unreadable answer from ${url.encode}: $reason")
