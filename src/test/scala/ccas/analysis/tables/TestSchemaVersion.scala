package ccas.analysis.tables

import java.sql.SQLException

import com.augustnagro.magnum.*
import snapshot4s.generated.snapshotConfig
import zio.ZIO
import zio.test.{assertTrue, Spec, TestAspect, ZIOSpecDefault}

import ccas.server.ServerTables
import ccas.utils.ZioSnapshots
import ccas.utils.config.Settings
import ccas.utils.sql.{FreshSchemaLayer, PostgresClient}
import ccas.utils.sql.PostgresClient.connectZIO

/** What a boot makes of the schema version a database records (#747), and the schema that version stands for. */
object TestSchemaVersion extends ZIOSpecDefault with ZioSnapshots {

  private val Schema = "test_schema_version"

  /** The last table `Tables.ensureTables` creates: there only when it got to the end. */
  private val LastTable = "client_stats"

  override def spec: Spec[Any, Throwable] = suite("TestSchemaVersion")(
    test("an empty database is given this build's version and its tables") {
      for {
        before  <- tables
        _       <- Tables.ensureTables
        after   <- tables
        version <- recorded
      } yield assertTrue(before.isEmpty, after.contains(LastTable), version == List(SchemaVersion.Current))
    },
    test("a database holding only another program's tables is new, and is given this build's version") {
      for {
        _       <- connectZIO(sql"CREATE TABLE spatial_ref_sys (srid INT)".update.run())
        _       <- SchemaVersion.ensureCurrent
        version <- recorded
      } yield assertTrue(version == List(SchemaVersion.Current))
    },
    test("a first boot cut short after recording the version is finished by the next") {
      for {
        _       <- SchemaVersion.ensureCurrent
        cut     <- tables
        _       <- Tables.ensureTables
        after   <- tables
        version <- recorded
      } yield assertTrue(
        cut == Set("schema_version"),
        after.contains(LastTable),
        version == List(SchemaVersion.Current)
      )
    },
    test("a database at this build's version is left at it") {
      for {
        _       <- Tables.ensureTables
        _       <- Tables.ensureTables
        version <- recorded
      } yield assertTrue(version == List(SchemaVersion.Current))
    },
    test("a database at an older version is refused, asking for the migration, and no table is created") {
      val older = SchemaVersion.Current - 1
      refusedAt(older, saying = s"Migrate it from $older to ${SchemaVersion.Current}")
    },
    test("a database at a newer version is refused, naming the newer build, and no table is created") {
      refusedAt(SchemaVersion.Current + 1, saying = "a newer build's migration has run on it")
    },
    test("a database with our tables but no version is refused, and none is recorded") {
      for {
        _      <- Club.createTable
        result <- Tables.ensureTables.either
        after  <- tables
      } yield assertTrue(refusal(result).exists(_.contains("no schema version")), after == Set("club"))
    },
    test("a database whose version row is gone is refused too, and none is recorded") {
      for {
        _       <- SchemaVersion.ensureCurrent
        _       <- connectZIO(sql"DELETE FROM schema_version".update.run())
        result  <- Tables.ensureTables.either
        version <- recorded
      } yield assertTrue(refusal(result).exists(_.contains("no schema version")), version.isEmpty)
    },
    // A failure here is a schema change: raise `SchemaVersion.Current` if its scaladoc says to, then `sbt
    // snapshot4sPromote`.
    test("the schema version and the tables it stands for read as checked in") {
      for {
        _     <- ServerTables.ensureTables
        lines <- describeTables
      } yield assertFileSnapshot(
        s"schema version ${SchemaVersion.Current}\n${lines.mkString("\n")}\n",
        "schema/tables.txt"
      )
    }
  ).provide(FreshSchemaLayer(schema = Schema), Settings.live) @@ TestAspect.sequential

  private def refusedAt(version: Int, saying: String) =
    for {
      _      <- SchemaVersion.ensureCurrent
      _      <- connectZIO(sql"UPDATE schema_version SET version = $version".update.run())
      result <- Tables.ensureTables.either
      after  <- tables
      stored <- recorded
    } yield assertTrue(
      refusal(result).exists(_.contains(saying)),
      after == Set("schema_version"),
      stored == List(version)
    )

  private def refusal(result: Either[Throwable, Unit]): Option[String] =
    result.left.toOption.collect { case mismatch: SchemaVersion.Mismatch => mismatch.getMessage }

  private val tables: ZIO[PostgresClient, SQLException, Set[String]] =
    connectZIO(
      sql"SELECT tablename FROM pg_tables WHERE schemaname = current_schema()".query[String].run().toSet
    )

  private val recorded: ZIO[PostgresClient, SQLException, List[Int]] =
    connectZIO(sql"SELECT version FROM schema_version".query[Int].run().toList)

  /** Every table as Postgres holds it, in name order: its columns as declared, then its constraints, then the indexes no
    * constraint made. `NOT NULL` is shown on the column, so its constraint, which Postgres 18 lists, is left out.
    */
  private val describeTables: ZIO[PostgresClient, SQLException, List[String]] =
    connectZIO {
      sql"""WITH t AS (
              SELECT c.oid, c.relname FROM pg_class c
              WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind = 'r'
            ), lines AS (
              SELECT relname, 0 AS part, 0 AS pos, '' AS name, chr(10) || relname AS line FROM t
              UNION ALL
              SELECT relname, 1, a.attnum, '', '  ' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
                     || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END
                     || COALESCE(' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid), '')
              FROM t
              JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum > 0 AND NOT a.attisdropped
              LEFT JOIN pg_attrdef d ON d.adrelid = t.oid AND d.adnum = a.attnum
              UNION ALL
              SELECT relname, 2, 0, co.conname,
                     '  CONSTRAINT ' || co.conname || ' '
                     || regexp_replace(pg_get_constraintdef(co.oid), '[[:space:]]+', ' ', 'g')
              FROM t JOIN pg_constraint co ON co.conrelid = t.oid AND co.contype <> 'n'
              UNION ALL
              SELECT relname, 3, 0, i.indexrelid::regclass::text, '  ' || pg_get_indexdef(i.indexrelid)
              FROM t JOIN pg_index i ON i.indrelid = t.oid
              WHERE NOT EXISTS (
                SELECT 1 FROM pg_constraint co WHERE co.conindid = i.indexrelid AND co.contype IN ('p', 'u', 'x')
              )
            )
            SELECT replace(line, current_schema() || '.', '') FROM lines
            ORDER BY relname COLLATE "C", part, name COLLATE "C", pos""".query[String].run().toList
    }
}
