package ccas.server.routes

import zio.ZIO
import zio.http.*
import zio.json.{jsonField, jsonHintNames, DeriveJsonCodec, JsonCodec, SnakeCase}

import ccas.analysis.tables.AppSetting
import ccas.analysis.tables.AppSetting.Key
import ccas.server.routes.RouteHelpers.*
import ccas.utils.ShellWord
import ccas.utils.errors.BadRequestException
import ccas.utils.sql.PostgresClient

/** The settings in `app_setting`, behind `ccas settings`. A write names a declared [[Key]] and a value that key reads,
  * or is refused before anything is stored (#616).
  */
object SettingRoutes {

  // --- Request/response types ---

  /** What a key's stored row, or its absence, means. */
  @jsonHintNames(SnakeCase)
  enum SettingState derives JsonCodec {
    case Default    // no row: the setting reads its default
    case Stored     // a row the setting reads
    case Unreadable // a row the setting can't read, so it reads its default
    case Unknown    // a row under a key no setting declares, which nothing reads
  }

  /** `default` is absent exactly for an unknown key, and `value` exactly when no row is stored. */
  private[ccas] case class SettingView(
    key: String,
    @jsonField("value") valueOption: Option[String],
    @jsonField("default") defaultOption: Option[String],
    state: SettingState
  )
  object SettingView {
    given JsonCodec[SettingView] = DeriveJsonCodec.gen

    def known(k: Key[?], storedOption: Option[String]): SettingView = {
      val state = storedOption match {
        case None => SettingState.Default
        case Some(raw) =>
          if (k.parse(raw).isDefined) { SettingState.Stored }
          else { SettingState.Unreadable }
      }
      SettingView(k.key, valueOption = storedOption, defaultOption = Some(k.renderedDefault), state)
    }

    def unknown(row: AppSetting): SettingView =
      SettingView(row.key, valueOption = Some(row.value), defaultOption = None, SettingState.Unknown)
  }

  private[ccas] case class SetSettingRequest(value: String)
  object SetSettingRequest {
    given JsonCodec[SetSettingRequest] = DeriveJsonCodec.gen
  }

  private[ccas] case class UnsetSettingResponse(removed: Boolean)
  object UnsetSettingResponse {
    given JsonCodec[UnsetSettingResponse] = DeriveJsonCodec.gen
  }

  /** The `ccas settings unset` an operator pastes to remove the row under `key`, a typo's included, from the server at
    * `serverOption`, or the default one when that is absent.
    */
  def unsetCommand(serverOption: Option[String], key: String): String = {
    val server = serverOption.fold("")(url => s" --server ${ShellWord.quote(url)}")
    // After `--`, a key that starts with a dash isn't read as an option.
    val marker = if (key.startsWith("-")) { "-- " }
    else { "" }
    s"ccas settings unset$server $marker${ShellWord.quote(key)}"
  }

  // --- Helpers ---

  /** Every declared setting in declaration order, then each stored row no setting declares. */
  private def views(rows: List[AppSetting]): List[SettingView] = {
    val stored = rows.map(row => row.key -> row.value).toMap
    Key.values.toList.map(k => SettingView.known(k, stored.get(k.key))) ++
      AppSetting.unknown(rows).map(SettingView.unknown)
  }

  private def unknownKey(key: String): BadRequestException =
    BadRequestException(s"unknown setting '$key'; the settings are ${Key.names.mkString(", ")}")

  // --- Routes ---

  val routes: Routes[PostgresClient, Nothing] = Routes(
    Method.GET / "api" / "settings" -> handler { (_: Request) =>
      AppSetting.rows.map(rows => jsonResponse(Status.Ok, views(rows)))
    },
    Method.PUT / "api" / "settings" / string("key") -> handler { (key: String, req: Request) =>
      for {
        k    <- ZIO.fromOption(Key.byName(key)).orElseFail(unknownKey(key))
        body <- parseJsonBody[SetSettingRequest](req)
        refusal = BadRequestException(s"${k.key} takes ${k.expects}, not '${body.value}'")
        stored <- ZIO.fromOption(k.canonical(body.value)).orElseFail(refusal)
        _      <- AppSetting.setParsed(k, stored).someOrFail(refusal)
      } yield jsonResponse(Status.Ok, SettingView.known(k, Some(stored)))
    },
    // Any key, so a row #604's warning names can be removed by the key it was stored under.
    Method.DELETE / "api" / "settings" / string("key") -> handler { (key: String, _: Request) =>
      AppSetting.unset(key).map(removed => jsonResponse(Status.Ok, UnsetSettingResponse(removed > 0)))
    }
  ).handleErrorRequestCauseZIO(renderError)
}
