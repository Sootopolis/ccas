package ccas.utils.errors

import java.time.Instant

import zio.{IO, ZIO}
import zio.http.Status
import zio.json.{DeriveJsonCodec, EncoderOps, JsonCodec}

final case class ErrorResponse(error: String)

object ErrorResponse {
  given JsonCodec[ErrorResponse] = DeriveJsonCodec.gen
}

/** Marker for errors whose `getMessage` and response body are intentionally safe to surface to users.
  *
  * HTTP routes render instances via `RouteHelpers.renderError` using `status` and `renderBody`. CLI apps use the
  * inherited `getMessage` only, so the JSON body is built only when a route asks for it.
  */
sealed trait UserFacingError extends Throwable {
  def status: Status
  final def renderBody: String = ErrorResponse(getMessage).toJson
}

final class BadRequestException(msg: String) extends Exception(msg) with UserFacingError {
  val status = Status.BadRequest
}

object BadRequestException {

  /** Refuses a request field `key` set below `min`; an absent one passes. */
  def requireAtLeast(key: String, min: Int, valueOption: Option[Int]): IO[BadRequestException, Unit] =
    ZIO.foreachDiscard(valueOption.filter(_ < min)) { value =>
      ZIO.fail(BadRequestException(s"'$key' must be at least $min (got $value)"))
    }

  /** Refuses a request's `since` and `until` unless they run forwards. */
  def requireForwards(since: Instant, until: Instant): IO[BadRequestException, Unit] =
    ZIO.whenDiscard(!since.isBefore(until)) {
      ZIO.fail(BadRequestException(s"'since' must be before 'until' (got $since .. $until)"))
    }
}

final class NotFoundException(msg: String) extends Exception(msg) with UserFacingError {
  val status = Status.NotFound
}

final class ConflictException(msg: String) extends Exception(msg) with UserFacingError {
  val status = Status.Conflict
}

/** Chess.com gave no usable answer to a request that can't do without one. */
final class BadGatewayException(msg: String) extends Exception(msg) with UserFacingError {
  val status = Status.BadGateway
}
