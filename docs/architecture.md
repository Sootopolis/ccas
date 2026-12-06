# Architecture reference

What each moving part is and how the pieces connect. Reference, not rationale — the *why* behind a design lives in [`adr/`](adr/), the rules for working in the code live in [`../CLAUDE.md`](../CLAUDE.md) and [`../.claude/rules/`](../.claude/rules/), and installation and usage live in [`../README.md`](../README.md).

## Packages

- **`ccas.api`** — Chess.com API models: case classes for the JSON responses (`ApiPlayer`, `ApiClub`, `ApiDailyMatch`, …) that derive `JsonDecoder`, with `JsonDecoding` supplying the shared `URL` decoder. They are read-only DTOs, never written to the database directly. Fixtures live in `data/test/api/*.json`, and `TestApiJsonParsing` asserts they parse.
- **`ccas.analysis`** — domain tables and business logic. `analysis.tables` holds the persisted entities (core, ref resolution, recruitment, history crawl, run tracking and `AppSetting`). `analysis.apps` holds the [applications](#applications-ccasanalysisapps) and shared helpers (`PlayerUpdater`, `UsernameRenameResolver`, `ClubSlugRenameResolver`, `OutputFile`).
- **`ccas.server`** — the zio-http backend: `server.jobs` (`JobRunner`, `JobRun`, `JobSchedule`), `server.routes`, `server.scheduler` (`JobScheduler`). Entry point `CcasServer extends ZIOAppDefault`.
- **`ccas.cli`** — the zio-cli binary, `ccas.cli.Main`. `CliCommand` defines the tree, `CommandLine` refuses a line zio-cli would only partly read, `Dispatcher` turns each parsed command into HTTP calls against a running server, and `CompletionSpec` / `CompletionEmitter` generate shell completions. Exit codes: 0 success or help, 1 failure (a failed job, a server that is not running), 2 usage error.
- **`ccas.utils`** — shared infrastructure: the Chess.com HTTP client with the tables it caches responses and records its requests in (`client/`), JSON traits (`json/`), the SQL client and helpers (`sql/`), opaque-type utilities (`opaque/`), pretty-printing, and `config.Settings`, the process's `application.conf`, loaded once, from which each service reads its own typed section.

A package imports only from its own layer and those below it, as scalafix's `PackageLayers` checks against the layers `.scalafix.conf` lists ([0025](adr/0025-conventions-checked-by-scalafix.md)).

## Opaque types and enums

**Opaque types.** Domain IDs and constrained values are Scala 3 opaque types whose companions extend the `ccas.utils.opaque` trait for their underlying type (`LongCompanion`, `StringCompanion`, …). The trait supplies the `JsonCodec`, `DbCodec` and `DeriveConfig`, with optional `validateRaw` / `normalize` hooks. Chess.com domain IDs live in `ccas.api.misc.subtypes`; the IDs we mint live in `ccas.analysis.tables.subtypes`, except the response cache's, which sit beside its tables in `ccas.utils.client`. A `BIGSERIAL` key's ID extends `PositiveLongCompanion`, since those keys start at 1.

**Enums.** An enum read from JSON derives zio-json's `JsonDecoder`, or `JsonCodec` if we write it too; `EnumSql[T]` supplies the database codec. `@jsonHintNames` and `@jsonHint` declare the wire spelling, and decoding matches it exactly, so a Chess.com enum follows [what the API sends](chess-com-api.md#enum-fields-are-not-spelt-alike) (`"closed:fair_play_violations"` → `Fairplay`).

## Applications (`ccas.analysis.apps`)

The apps the CLI and the server run, most of them as server jobs.

| App | `JobKind` | Notes |
| --- | --- | --- |
| `MembershipApp` | `Membership` | reconciles club membership and reports what changed, or with `since` reports on a range of dates |
| `RecruitmentApp` | `Recruitment` | scouts candidates against stored criteria |
| `RefApp` | `MatchRef` | resolves match/tournament references |
| `HistoryApp` | `History` | BFS crawl of a club's match history |
| `ClubDataApp` | `ClubData` | refreshes the profile and admins of every known club, or of those a submission names; a schedule can't name any |
| `StatsApp` | — | per-player contribution stats; not a `JobKind`; runs inline from `StatsRoutes` |
| `BlacklistApp` | — | not a `JobKind`; runs inline from `BlacklistRoutes` |
| `RecruitmentCriteriaApp` | — | not a `JobKind`; runs inline from `RecruitmentCriteriaRoutes`, which `ccas recruitment-criteria` calls |

The inline apps bypass `JobRunner` deliberately: `StatsApp` only reads the database, and the other two's mutations are small enough to handle synchronously rather than as async jobs.

### `HistoryApp` run modes

- **Default (active-only, incremental)** — queries only members whose match lists have not been fetched, and re-queues only actively-changing matches (Registration + InProgress). Stored-Finished matches are not re-fetched, since Finished data is effectively immutable, but genuinely-new matches of any status are still ingested via the listing endpoints. Cheapest mode; use for scheduled runs.
- **`--include-finished`** — also re-queues stored matches that finished within the 90-day stale window. Use periodically to pick up rare organiser corrections.
- **`--full`** — clears member query history so every member's match list is re-fetched.
- **`--refresh [hours]`** — after BFS, re-fetches settled matches (finished and past the stale window) straight from `club_match`, bypassing the pending table. With `hours`, only those whose `fetchedAt` is older than that. Resumability falls out of that filter: a refreshed match has a new `fetchedAt` and is skipped next time, while a *failed* one keeps its old `fetchedAt` and is retried.

Phases: **Initialize** (reconcile membership, load state, reset pending statuses, create a `HistoryRun`) → **Seed** (collect match IDs into `history_pending_match` from the club matches endpoint, the match list of every player with a member row or a board on the club's side, and stale existing matches; retry previously unresolved clubs and board players) → **Process** (BFS wave loop: fetch and persist in parallel batches, record unknown players, seed the match lists of players met on the club's side, repeat until no pending matches remain) → **Refresh** (only with `--refresh`) → **Finalize** (mark the run complete, log stats, write a report).

Entities that cannot be resolved are recorded rather than dropped: an unresolvable team club URL goes to `unresolved_match_club` (and if *neither* team resolves to the target club the match is marked `Unidentified` — data saved, BFS expansion skipped), and an unresolvable board username goes to `unresolved_board_player` with the board row saved under a `None` player ID. Both are retried at the start of each run and patched in place on success.

When several club slugs are given in one CLI invocation, clubs run sequentially against a shared `SharedContext` that removes redundant API calls: unresolved retries run once rather than per club; a member's fetched match list is seeded into every other club's pending queue; matches already processed by an earlier club are skipped without re-fetching; and already-processed matches are filtered out of stale seeding. `history_run.matches_processed` counts processed plus shared-skipped so run totals stay comparable. This applies to the CLI multi-club path only — API-submitted jobs run independently per club.

### `RecruitmentCriteriaApp`

No entry point of its own: `ccas recruitment-criteria show | set | list` reaches it through the routes, and the CLI calls a criteria set's alias its name.

A "set" is a **versioned insert**. Criteria rows are immutable and `recruitment_alias`'s primary key is `(club_id, alias, since)`, so the same operation covers first-set and later-change; `RecruitmentApp` reads newest-wins via `selectLatest`. The app skips the insert when the capped incoming criteria equals the latest stored, writes the criteria and alias rows in one transaction, retrying a microsecond later when a same-instant set collides on the composite key, requires the club to exist locally (it resolves the club the way a submit does, and never ingests one), and logs a per-field diff on every save. `ccas recruitment-criteria set` asks for each setting in the CLI (`CriteriaPrompts`), pre-filled from the existing version — or `RecruitmentCriteria.defaultDaily` for a new name — checking each answer against `RecruitmentCriteria.Rules`, the one table of rules `validate` also applies, each at the setting it names (a min/max pair at its max), and taking excluded clubs by slug, through `GET /api/clubs/resolve`, or as `#<id>`; or it reads `--file`; it names any lookback the cap shortens, previews a diff (a new name's against the defaults, excluded clubs named as the prompt names them), sends nothing when there is none, asks `Save? [Y/n]` on a terminal, a `--file` save included, and prints the recap the server stored. The `CriteriaSpec` DTO (`RecruitmentCriteria` minus `criteria_id`) is the shared wire shape for the file, which `show --json` prints, and the HTTP body.

## Server (`ccas.server`)

`CcasServer extends ZIOAppDefault`. `ServerTables` ensures both analysis and server tables exist on startup. Retention is not part of that, and not part of any layer's construction: one forked fiber runs `JobRunner.sweepLogs` and then `Tables.retentionSweep`, repeating daily, so the boot doesn't wait for either ([0007](adr/0007-response-caching-in-postgres.md)). That fiber outlives startup, so the log sweep skips jobs that are still running. It and the scheduler start only once the port is bound. A boot checks it can listen before anything else and refuses if it can't, having written nothing. A boot that loses the port after that check has already built its layers, so it can have marked another server's running jobs failed (#110), but it dies at the bind without starting either loop.

### Routes

- `HealthRoutes` — `GET /health` (liveness) and `GET /health/ready`: 200 or 503 on whether the database answers, with body `{"database": "<host>[:port]/<db>"}` and no credentials.
- `JobRoutes` — submit, query and cancel jobs, plus recruitment-result delivery. The two jobs without a club, `POST /api/jobs/matchref` and `POST /api/jobs/clubdata`, take their `JobOptions` under `options` in the body, where a schedule takes them as `params`, but for the `clubs` a ClubData schedule refuses; the rest name a club. Delivery: `GET /api/jobs/{jobId}/recruitment/invited` (paste-ready invited usernames), `GET .../recruitment/found` (still-`Deferred` candidates), `POST .../recruitment/confirm` (flips that run's `Deferred` candidates to `Invited` in one transaction, returning `ConfirmResult{marked, usernames}`), and `GET /api/recruitment/latest/report` (for a club) + `GET /api/recruitment/runs/{runId}/report` for reporting a past run: its report's lines, and the names it invited apart from them. These drive `ccas recruit`'s `--stdout`, interactive-confirm and `--report` modes; an interactive scout sends `autoConfirm=false`, so candidates stay `Deferred` until the operator confirms.
- `ScheduleRoutes` — CRUD for scheduled jobs.
- `BlacklistRoutes` — synchronous CRUD for `RecruitmentBlacklist`, delegating to `BlacklistApp`.
- `RecruitmentCriteriaRoutes` — synchronous `POST /api/recruitment-criteria`, `GET .../{alias}` (the alias's criteria, their `criteria_id` and the `CriteriaRecap` a run under them prints; an interactive `ccas recruit` shows the recap, confirms it, and sends that id back as `confirmedCriteriaId`, so the run refuses any other version and logs one line in place of the recap), `GET /api/recruitment-criteria`, delegating to `RecruitmentCriteriaApp`; `ccas recruitment-criteria` calls all three.
- `ManagedClubRoutes` — synchronous CRUD for the managed-club marker, delegating to `ManagedClubApp`.
- `ClubRoutes` — `GET /api/clubs`, the named clubs the CLI's completion cache reads, and `GET /api/clubs/resolve`, which club a query names without acting on it (`ccas club show`, and `use-club`'s check).
- `StatsRoutes` — `GET /api/stats`: every player's figures for a managed club, all-time or between `since` and `until`, which `ccas stats` ranks, filters and prints as a table or CSV.

Every route that names a club reads it as a `ClubQuery` — in a JSON body as `{"kind": "by_id", "clubId": 123}` or `{"kind": "by_slug", "slug": "team-alpha"}`, or as exactly one of `?clubId=` / `?slug=` in a URL — and resolves it through `ClubRequest` the way a job submit does, so a former name reaches its club on every route. A synchronous route answers with a `ClubResult`: the resolution, plus its result only when the resolution found a club to act on.

Route handlers use inline JSON codecs. User-facing errors form a sealed `UserFacingError` trait (`ccas.utils.errors`) carrying the HTTP status and a pre-encoded JSON body (default `{"error": "<message>"}`, with `.of[B: JsonEncoder](body, msg)` for structured payloads). Each route table turns its handlers' failures into responses through `RouteHelpers.renderError`. An error raised inside a streaming body (`/logs`, `/progress`) arrives after the response has started, so it ends the stream instead.

### `JobRunner`

Trait-based (`JobRunnerLive`) async executor. Forks a fiber per job and tracks state in `JobRun` (ULID IDs via `ulid-creator`). `submit` takes an `Option[JobRunId] => RIO[..., Any]`, passing the generated job run ID so analysis apps can link their run records back via `job_run_id`. `JobRunStatus` is `Running | Completed | Failed | Cancelled`; a job that fails or dies records `Failed`.

**Cancellation.** `cancel(id)` interrupts the job's forked fiber. Handles are retained per-process in a `runningFibers` map, registered *before* the fork so de-registration cannot race registration. It adds the id to a `cancelRequested` set and then `interruptFork`s; the job's own `.onInterrupt` records `Cancelled` **only if** its id is in that set. That is what separates an operator cancellation from the interrupt fired at every in-flight job on server **shutdown**: `interruptAll`, which `CcasServer` runs before stopping the HTTP server so a client following a job doesn't hold up its drain, with `layerScope`'s close as the backstop. Those jobs are left `Running`, so the next boot's `markOrphansAsFailed` records them as `Failed` / "Service restarted", which also covers hard crashes where finalizers never run.

Cancellation is best-effort and asynchronous. The DB helpers run on `attemptBlockingInterrupt`, so a fiber parked on pool checkout is interrupted promptly, but an *executing* blocking JDBC statement runs to completion first — a `socket.read()` ignores `Thread.interrupt`, bounded by `socketTimeout`. The `markCancelled` `WHERE status = Running` guard makes the terminal write a no-op if the job reached Completed or Failed first.

All `completed_at` writers (`updateStatus`, `markCancelled`, `markOrphansAsFailed`) take an `Instant` from the caller's `Clock.instant` rather than SQL `NOW()`, so every job timestamp comes from the one testable app clock and stays coherent with `started_at`.

The CLI surface is `ccas cancel <job-id>`. A job cancelled out from under an active `ccas logs` follow renders "was cancelled" and exits non-zero.

### `JobScheduler`

A polling daemon on a configurable interval that checks enabled `JobSchedule` entries and submits due jobs to the `JobRunner`. Most ticks stay in memory: it reads the table when a schedule may be due, so an idle server lets a Neon compute suspend ([0028](adr/0028-the-scheduler-reads-only-when-a-schedule-can-be-due.md)).

## Database

Magnum (`com.augustnagro.magnum`) over PostgreSQL. `PostgresClient` (`ccas.utils.sql`) runs Magnum statements on a HikariCP pool, adding connection-pool hardening (validation queries, lazy initialisation, socket timeouts) and transient-error retry. `PostgresClient.live` reads its `DatabaseConfig` from the `database` section of `Settings`, and `PostgresClient.make` takes one directly; all app and server code depends on `PostgresClient`, never on Magnum's `Transactor`.

Each table is a case class that `derives DbCodec`, with a companion holding its `createTable` and its queries, often built on a `SqlLiteral` column list. Tables backed by Magnum's `Repo` / `ImmutableRepo` are also annotated `@Table(PostgresDbType, SqlNameMapper.CamelToSnakeCase)`, which derives their table and column names from the case class; the rest name them in their SQL.

`connectZIO` and `transactZIO` (on the `PostgresClient` companion) bridge Magnum's context-function API to `ZIO[PostgresClient, SQLException, A]`. A single statement, read or write, runs through `connectZIO`; a block of statements that must commit together uses `transactZIO`; several calls that must commit together use `withTransaction`, which shares one proxied connection between them. All three check out on `attemptBlockingInterrupt`, so a cancel or shutdown aborts a fiber parked on pool checkout. They also retry transient connection errors (SQLState `08xxx`), `withTransaction` by rerunning the whole transaction, except a Hikari pool-checkout timeout, which fails fast rather than blocking for another `connectionTimeout`.

Custom `DbCodec` instances (`DbCodecs`) handle `URL` and `List` (PostgreSQL arrays); Magnum's own codec maps `Instant` to `TIMESTAMPTZ`.

Server tables reference clubs by `club_id` FK: `JobRun` any club, `JobSchedule` only a managed one, whose unmanaging deletes its schedules; route handlers resolve the club a request names to a `ClubId` before submitting. Analysis run tables (`MembershipRun`, `RecruitmentRun`, `HistoryRun`) carry an optional `job_run_id` linking back to the server-level job.

`app_setting (key TEXT PK, value TEXT)` is a generic per-key store for DB-owned, app-wide policy — runtime-tunable without a redeploy and consistent across every process on one database, kept orthogonal to `client_config` (per-process `ChessComClient` tuning). Typed access goes through `AppSetting.Key[A]` and the companion registry (`AppSetting.CacheRetentionDays`, `AppSetting.all`), each key carrying its default and string codec, so the stringly-typed table is confined to one place. New keys reuse the shape with no schema churn. There is no CLI or route surface yet — change values with SQL.

`scripts/backup-neon.sh` parses both URL forms and routes the password through `PGPASSWORD` so it never reaches `argv`.
