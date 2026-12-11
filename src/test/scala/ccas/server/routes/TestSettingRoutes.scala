package ccas.server.routes

import com.augustnagro.magnum.sql
import zio.{RIO, Task, ZIO}
import zio.http.*
import zio.json.{DecoderOps, JsonDecoder}
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.analysis.tables.AppSetting
import ccas.analysis.tables.AppSetting.Key
import ccas.server.routes.SettingRoutes.{SettingState, SettingView, UnsetSettingResponse}
import ccas.utils.errors.ErrorResponse
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

object TestSettingRoutes extends ZIOSpecDefault {

  override def spec: Spec[Any, Throwable] = (suite("TestSettingRoutes")(
    testListsKnownAndUnknown,
    testListMarksUnreadable,
    testPutStores,
    testPutRefusesUnknownKey,
    testPutRefusesBadValue,
    testDeleteRemovesAnyKey,
    testUnsetCommandPastes
  ) @@ TestAspect.before(wipe)).provideShared(
    FreshSchemaLayer(schema = "test_setting_routes", onInit = AppSetting.createTable.unit)
  ) @@ TestAspect.sequential

  private val cache   = Key.CacheRetentionDays
  private val typoKey = "cache_retention_day"

  private def testListsKnownAndUnknown =
    test("GET /api/settings lists every known key with its default, and a stored row under an unknown key") {
      for {
        _     <- writeRaw(cache.key, "30")
        _     <- writeRaw(typoKey, "14")
        views <- run(Method.GET, "/api/settings").flatMap(ok[List[SettingView]])
      } yield assertTrue(
        views.map(_.key) == Key.names :+ typoKey,
        views.head == SettingView(cache.key, Some("30"), Some("60"), SettingState.Stored),
        views.tail.init.forall(v => v.valueOption.isEmpty && v.state == SettingState.Default),
        views.tail.init.forall(v => v.defaultOption.contains(Key.byName(v.key).get.renderedDefault)),
        views.last == SettingView(typoKey, Some("14"), None, SettingState.Unknown)
      )
    }

  private def testListMarksUnreadable =
    test("GET marks a stored value its key cannot parse as unreadable") {
      for {
        _     <- writeRaw(cache.key, "0")
        views <- run(Method.GET, "/api/settings").flatMap(ok[List[SettingView]])
      } yield assertTrue(views.head == SettingView(cache.key, Some("0"), Some("60"), SettingState.Unreadable))
    }

  private def testPutStores =
    test("PUT stores a valid value and answers with it") {
      for {
        view  <- run(Method.PUT, s"/api/settings/${cache.key}", """{"value":"030"}""").flatMap(ok[SettingView])
        value <- AppSetting.get(cache)
      } yield assertTrue(view == SettingView(cache.key, Some("30"), Some("60"), SettingState.Stored), value == 30)
    }

  private def testPutRefusesUnknownKey =
    test("PUT refuses an unknown key with 400, naming the known settings, body or none, and stores nothing") {
      for {
        responses <- ZIO.foreach(List("""{"value":"14"}""", ""))(run(Method.PUT, s"/api/settings/$typoKey", _))
        errors    <- ZIO.foreach(responses)(decode[ErrorResponse])
        rows      <- AppSetting.rows
      } yield assertTrue(
        responses.forall(_.status == Status.BadRequest),
        errors.forall(_.error.contains(s"unknown setting '$typoKey'")),
        errors.forall(error => Key.names.forall(error.error.contains)),
        rows.isEmpty
      )
    }

  private def testPutRefusesBadValue =
    test("PUT refuses a value its key does not take with 400, saying what it takes, and stores nothing") {
      for {
        response <- run(Method.PUT, s"/api/settings/${Key.JobLogRetentionDays.key}", """{"value":"-1"}""")
        error    <- decode[ErrorResponse](response)
        rows     <- AppSetting.rows
      } yield assertTrue(
        response.status == Status.BadRequest,
        error.error == "job_log_retention_days takes a whole number of days, from 1 to 1000000, not '-1'",
        rows.isEmpty
      )
    }

  private def testDeleteRemovesAnyKey =
    test("DELETE removes a stored row, an unknown key's included, and says when there was none") {
      for {
        _       <- writeRaw(cache.key, "30")
        _       <- writeRaw(typoKey, "14")
        known   <- run(Method.DELETE, s"/api/settings/${cache.key}").flatMap(ok[UnsetSettingResponse])
        unknown <- run(Method.DELETE, s"/api/settings/$typoKey").flatMap(ok[UnsetSettingResponse])
        again   <- run(Method.DELETE, s"/api/settings/${cache.key}").flatMap(ok[UnsetSettingResponse])
        rows    <- AppSetting.rows
      } yield assertTrue(known.removed, unknown.removed, !again.removed, rows.isEmpty)
    }

  // What the server's warning and `settings list` suggest has to remove the row when pasted, from the same server.
  private def testUnsetCommandPastes =
    test(
      "the command that removes a row quotes a key a shell would split, puts -- before one led by a dash, and names a server given"
    ) {
      assertTrue(
        SettingRoutes.unsetCommand(None, typoKey) == s"ccas settings unset $typoKey",
        SettingRoutes.unsetCommand(None, "cache retention's") == """ccas settings unset 'cache retention'\''s'""",
        SettingRoutes.unsetCommand(None, "-x") == "ccas settings unset -- -x",
        SettingRoutes.unsetCommand(
          Some("http://h:9090"),
          typoKey
        ) == s"ccas settings unset --server http://h:9090 $typoKey"
      )
    }

  // --- Helpers ---

  private def run(method: Method, path: String): RIO[PostgresClient, Response] = run(method, path, "")

  private def run(method: Method, path: String, body: String): RIO[PostgresClient, Response] = {
    val request = Request(
      method = method,
      url = URL.decode(path).toOption.get,
      body = if (body.isEmpty) Body.empty else Body.fromString(body)
    )
    ZIO.scoped(SettingRoutes.routes.runZIO(request))
  }

  private def decode[A: JsonDecoder](response: Response): Task[A] =
    response.body.asString.flatMap { body =>
      ZIO.fromEither(body.fromJson[A]).mapError(msg => new IllegalStateException(s"decode failed: $msg in $body"))
    }

  private def ok[A: JsonDecoder](response: Response): Task[A] =
    if (response.status == Status.Ok) { decode[A](response) }
    else { response.body.asString.flatMap(b => ZIO.fail(new IllegalStateException(s"${response.status}: $b"))) }

  private val wipe = connectZIO(sql"DELETE FROM app_setting".update.run())

  private def writeRaw(key: String, value: String) =
    connectZIO(sql"INSERT INTO app_setting (key, value) VALUES ($key, $value)".update.run())
}
