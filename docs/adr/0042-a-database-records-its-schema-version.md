# A database records its schema version, and a boot refuses any other

**Status:** Accepted, 2026-12-28 (#747).

## Context

A boot creates the tables and indexes a database lacks (`Tables.ensureTables`), and never changes a table it has. So a build that needs a new column started cleanly on a database nobody had migrated, and failed later, at the first query naming that column. The suite can't catch that, since every test schema is built new. Only the order of steps in `/migrate` and `/land` prevented it, and a host that deploys from `main` (#746) would skip those.

No case of it is known, but the chance came often: at least 18 merged changes altered an existing table between August and December 2026.

## Decision

**The code names the schema it expects (`SchemaVersion.Current`), and the database records the one it was last migrated to (`schema_version`, one row). `Tables.ensureTables` compares them before it creates anything, and fails on any difference.** All our code that opens a database goes through it, bar the backup script. The server gives the reason and exits, with nothing written.

- **A migration records its own number**, in the transaction that makes the change, and its script is kept in `sql/` with its way back, for a restored backup or a step back to an older build. The number goes up only for what a boot can't do itself, so a new table, or an index under a new name, doesn't raise it.
- **A database with none of our tables is new**, judged by `club`, since another program's may be there. It is given the current version before its tables are created, so a first boot cut short is finished by the next at that version. After a raise, recreate the database instead: it holds nothing yet.
- **A database with our tables but no version is refused**, not taken to be current. A backup from before versions were recorded, restored after several migrations, would otherwise be marked as having had them all.
- **A newer database is refused too.** An older build can often run on it, but not after a dropped column, and nothing in the number tells the two apart. Going back means running the migration's way back, which sets the number.

## Rejected

- **Comparing the real schema at boot.** It needs no number to remember. But on 2026-12-28 production differed from the code in 18 of 39 tables, none of it affecting behaviour: `varchar` for `TEXT`, names from older migrations, a unique index in place of a constraint. A strict comparison would have refused production over them, and a lenient one has to be told which differences matter. As a check run on demand, it is part of #325.
- **Flyway or Liquibase.** Either does this and applies the migrations too. But each `createTable` would give way to a chain of scripts, and the tool needs a direct connection to production, where `/migrate` runs a reviewed script through the provider's MCP server. With one operator and two databases, that costs more than it saves. More databases would reopen it.
- **A script that fails when a table changes and the number doesn't.** It would catch a forgotten raise that the suite only points at (below), but it is more code to keep, for a slip that hasn't happened.
- **A row in `app_setting`.** Those are the operator's to change and unset, and an unset one falls back to a default.

## Consequences

- **Nothing forces the number up.** `TestSchemaVersion` compares the version and every table with a checked-in file, so a change to a table fails the suite, and the file's diff shows whether the version moved with it.
- The number says a migration ran, not that it did what it should: `/migrate`'s verification still does that.
