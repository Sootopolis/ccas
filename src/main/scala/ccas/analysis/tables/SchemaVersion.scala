package ccas.analysis.tables

import java.sql.SQLException

import com.augustnagro.magnum.*
import zio.ZIO

import ccas.utils.sql.PostgresClient
import ccas.utils.sql.PostgresClient.transactZIO

/** The schema a database was last migrated to, held in a one-row table of its own. A boot creates the tables a database
  * lacks but never alters one it has, so only this shows that a migration has yet to run. See
  * docs/adr/0042-a-database-records-its-schema-version.md.
  */
object SchemaVersion {

  /** The schema this build expects. Raise it, with a migration that records the new number (`/migrate`), for any change
    * this build needs and a boot doesn't make itself: a column, constraint or index changed or dropped, corrected rows
    * the code relies on. A new table, or an index under a new name, needs no raise: a boot creates it.
    */
  val Current: Int = 2

  /** The database isn't at [[Current]]. The message is for the operator, and says what to do. */
  final class Mismatch(message: String) extends Exception(message)

  /** Fails unless the database is at [[Current]]. One with none of our tables is new, so it is given that version, ahead
    * of the tables themselves: a first boot cut short leaves a database the next one, at that version, can finish.
    */
  def ensureCurrent: ZIO[PostgresClient, SQLException | Mismatch, Unit] =
    transactZIO(recordedOrNew()).flatMap {
      case Some(version) =>
        ZIO.whenDiscard(version != Current) {
          val remedy =
            if (version < Current) {
              s". Migrate it from $version to $Current with the scripts in sql/, then start again."
            } else {
              ": a newer build's migration has run on it. Start that build, or undo the migration with its script."
            }
          ZIO.fail(
            new Mismatch(s"This build expects database schema $Current, and this database is at $version$remedy")
          )
        }
      case None =>
        ZIO.fail(
          new Mismatch(
            "This database has CCAS's tables but no schema version, so this build can't tell whether it fits them. " +
              "README, Troubleshooting, says how to record one."
          )
        )
    }

  // Judged by `club`, which every CCAS database has: one without it is new, though it may hold another program's tables.
  private def recordedOrNew()(using DbTx): Option[Int] = {
    val tables = sql"SELECT tablename FROM pg_tables WHERE schemaname = current_schema()".query[String].run()
    if (tables.contains("schema_version")) { sql"SELECT version FROM schema_version".query[Int].run().headOption }
    else {
      Option.when(!tables.contains("club")) {
        sql"""CREATE TABLE schema_version (
                id      BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
                version INT NOT NULL
              )""".update.run()
        sql"INSERT INTO schema_version (version) VALUES ($Current)".update.run()
        Current
      }
    }
  }
}
