package ccas.cli

import zio.{Console, Task, ZIO}

import ccas.server.routes.SettingRoutes
import ccas.server.routes.SettingRoutes.{SetSettingRequest, SettingState, SettingView, UnsetSettingResponse}

/** `ccas settings`: the server's database-owned settings, which it checks before storing one (#616). */
object SettingsCommand {

  def list(api: CcasApiClient, nonDefaultServerOption: Option[String]): Task[Int] =
    for {
      views <- api.getJson[List[SettingView]]("/api/settings")
      _     <- ZIO.foreachDiscard(listLines(views, nonDefaultServerOption))(Console.printLine(_))
    } yield 0

  def set(api: CcasApiClient, key: String, value: String): Task[Int] =
    for {
      view <- api.putJson[SetSettingRequest, SettingView](path(key), SetSettingRequest(value))
      default = view.defaultOption.fold("")(d => s" (default $d)")
      _ <- Console.printLine(s"${view.key} = ${view.valueOption.getOrElse(value)}$default")
    } yield 0

  def unset(api: CcasApiClient, key: String): Task[Int] =
    for {
      response <- api.deleteJson[UnsetSettingResponse](path(key))
      _ <- Console.printLine(
        if (response.removed) { s"removed $key" }
        else { s"$key was not set" }
      )
    } yield 0

  /** One line per setting, its key and value in aligned columns, then what that value means. A command it suggests
    * names `nonDefaultServerOption`, so the paste reaches the same server.
    */
  private[cli] def listLines(views: List[SettingView], nonDefaultServerOption: Option[String]): List[String] = {
    val rows     = views.map(view => Row(view.key, shownValue(view), note(view, nonDefaultServerOption)))
    val keyWidth = rows.map(_.key.length).maxOption.getOrElse(0)
    val valWidth = rows.map(_.value.length).maxOption.getOrElse(0)
    rows.map(row => s"${row.key.padTo(keyWidth, ' ')}  ${row.value.padTo(valWidth, ' ')}  ${row.note}")
  }

  private case class Row(key: String, value: String, note: String)

  // A setting with no row reads its default, so that is the value it has.
  private def shownValue(view: SettingView): String =
    view.valueOption.orElse(view.defaultOption).getOrElse("")

  private def note(view: SettingView, nonDefaultServerOption: Option[String]): String = {
    val default = view.defaultOption.getOrElse("")
    view.state match {
      case SettingState.Default    => "default"
      case SettingState.Stored     => s"set (default $default)"
      case SettingState.Unreadable => s"unreadable: using the default, $default"
      case SettingState.Unknown =>
        s"unknown: has no effect (${SettingRoutes.unsetCommand(nonDefaultServerOption, view.key)})"
    }
  }

  private def path(key: String): String = s"/api/settings/${CcasApiClient.pathSegment(key)}"
}
