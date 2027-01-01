# CCAS

Chess Club Admin System -- a Scala 3 / ZIO application that integrates with the [Chess.com public API](https://www.chess.com/news/view/published-data-api) for club membership tracking, player recruitment, and match history analysis.

## Tech Stack

- Scala 3, sbt, JDK 25 LTS (Temurin) — exact versions in `project/Versions.scala`, `project/build.properties` and `.sdkmanrc`
- ZIO 2.x (zio-http, zio-json, zio-config)
- Magnum ORM + PostgreSQL 17
- Docker Compose for local dev

## Getting Started

**Prerequisites:** JDK 25 LTS, SBT, Docker

The JDK is pinned in `.sdkmanrc`. With [SDKMAN](https://sdkman.io) installed, `sdk env install` in the repo root fetches and selects it; `sdk env` alone selects it once it is present, and setting `sdkman_auto_env=true` in `~/.sdkman/etc/config` applies it on `cd`. Without SDKMAN, install Temurin 25 by whatever means you prefer and point `JAVA_HOME` at it.

```bash
# Select the pinned JDK (SDKMAN)
sdk env install

# Start PostgreSQL (creates both ccas and ccas_test databases)
docker compose up -d

# Configure environment
cp .env.example .env   # edit with your values

# Run the server
sbt "runMain ccas.cli.Main server up"
```

To work on the code — hooks, tests, lint — see [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Install the `ccas` CLI

On a new dev machine, [`scripts/install-cli.sh`](scripts/install-cli.sh) does the whole client-side setup in one go — stages the binary, symlinks it onto your `PATH`, and installs shell completion for your shell:

```bash
scripts/install-cli.sh              # add --shell zsh|bash|fish to override shell detection
scripts/install-cli.sh --help       # flags: --bin-dir, --stage, --no-stage, --no-rc
```

It is idempotent: re-run it after a `git pull` (with `--stage` to force a rebuild) and it refreshes the launcher and completion script, leaving your rc file untouched if the line is already there. It deliberately stops short of server configuration — run `ccas config init` afterwards. The manual equivalent of each step is below.

`sbt stage` (sbt-native-packager) produces two launcher scripts under `target/universal/stage/bin/`:

- `ccas` — the CLI / primary entry point
- `ccas-server` — the standalone server entry (used by hosted deploys)

To run `ccas` from anywhere, stage once and symlink the launcher into a directory on your `PATH`:

```bash
sbt stage
ln -sf "$PWD/target/universal/stage/bin/ccas" ~/.local/bin/ccas   # ensure ~/.local/bin is on your PATH
ccas --help
```

The symlink keeps working across rebuilds — `sbt stage` regenerates the launcher in place. Re-run `sbt stage` after changing code.

## Using the CLI

The CLI is a thin HTTP client to a local `CcasServer`, so start a server first (it is not auto-spawned):

```bash
# Terminal 1 — the server. Needs DATABASE_URL/DB_* and CCAS_CONTACT_EMAIL.
# Under sbt these are sourced from .env automatically:
sbt "runMain ccas.cli.Main server up"     # boots CcasServer on 127.0.0.1:8080
# Or, with those vars exported into the environment, the staged binary:  ccas server up

# Terminal 2 — commands. No environment needed; they just call the server.
ccas club add team-alpha          # once per club you run: shows the club and asks first
ccas use-club team-alpha          # set the current club once…
ccas jobs
ccas cancel <job-id>              # request cancellation of a running job
ccas membership                   # …then commands target it with no slug
ccas membership --club team-beta  # override for one command
ccas membership --all             # every managed club
ccas membership --since 2026-11-01 --until 2026-12-01   # who joined, left or changed in November
ccas recruit --target 30 --club team-alpha
ccas recruit --cumulative         # top up to the target, counting the invites of today's earlier runs
ccas recruit --report             # the last run: its criteria, counts, rejections, sources and invites
ccas recruit --report --cumulative   # the same, then everyone today's runs invited, listed and copied together
ccas blacklist list --club team-alpha
ccas recruitment-criteria show    # the criteria recruit judges by; 'set' edits them
ccas stats --since 2026-11-01 --until 2026-12-01   # who scored most in daily games that ended in November; no dates means all-time
ccas stats --csv > stats.csv      # every player, for a spreadsheet
ccas stats --update               # have History read the club's matches first
ccas --help              # full command tree
ccas <command> --help    # per-command flags
```

Commands: `server {up|down|status|list}`, `use-club`, `membership`, `history`, `recruit`, `recruitment-criteria {show|set|list}`, `stats`, `jobs`, `logs`, `cancel`, `blacklist {add|list|remove}`, `schedule {list|add|remove}`, `club {add|remove|list|show}`, `admin {club-data|match-ref}`, `settings {list|set|unset}`, `config {get|set|unset|list|path|init}`, `completion`.

**Membership reports.** `ccas membership` updates the club's members and reports what changed since the last such report. With `--since`, and `--until` if it should end before now, it reports on those dates instead, updating first unless an earlier run already covers them. A plain date means 00:00 UTC, here and in `ccas stats`. A report on dates does not count as the last report: the next plain one still names who joined, left or was renamed since the plain one before it.

**How complete `ccas stats` is.** `ccas stats` adds up the matches History has stored. All-time figures say when they are complete to, on stderr with `--csv`: 12 hours before the last completed History run started, to allow for a game's result reaching Chess.com's API late. Over dates, a warning says so when that run doesn't reach their end. Either way, a warning names the matches History has still to read, and those with a board whose player we can't identify. Over dates, another names the finished matches with games History has no end date for: such a game counts at its match's end, which may be in the wrong period. Each History run tries again to date them. Nothing warns of an old match named only on a player's match list that Chess.com won't serve. `--update` has History read the club's matches first, unless the dates are already covered; if that run fails, it prints no figures.

**Running a sweep now.** The server refreshes every known club's profile and admins, and finds a match or tournament to trace each club and player by after a rename, on a schedule. `ccas admin club-data` and `ccas admin match-ref` run either one now. `club-data` takes `--club a,b` or `--club-id` to refresh only those clubs; without either it refreshes every known club, and never falls back to the current one. A run fails when it tried clubs and refreshed none of them, the scheduled one included, and stops at once when Chess.com can't be reached.

**Confirming invites.** An interactive `ccas recruit` asks before marking its finds as invited. While that question waits, it rings the terminal bell and shows a desktop notification, and repeats both for a while if it goes unanswered (`Attention.Every` and `Repeats` set how often and how many times): through `osascript` on macOS, where the banner is listed under Script Editor in the notification settings and may need allowing once, and through `notify-send` on a Linux desktop.

**Topping up a target.** `ccas recruit --cumulative` counts everyone invited by runs that started today (UTC) towards the target, passes over them while scouting, then lists and copies them with the new invites once you confirm those. `--lookback-hours 12` counts from runs started in the last 12 hours instead, so a run after midnight can include the ones before it. Invites count whichever criteria they were made under, since the names all go into one invitation page; to look for a number under one criteria whatever else was invited, set `--target` alone. The list keeps anyone who has joined the club or been blacklisted since being invited. `--stdout` prints the earlier names too; a redirected run without it prints only its own finds.

**Listing the names again.** `ccas recruit --report` shows the club's last run, and `--report <run-id>` an earlier one. The last run's report also takes `--cumulative` or `--lookback-hours`, counted back from now: it then ends with everyone invited by runs started in that period instead of that run's own invites, and copies them. `--criteria <name>` narrows both the run and the list to those criteria. A run id takes none of these, and `--report` refuses the options that only steer scouting, such as `--target`.

**Cancelling a job.** `ccas cancel <job-id>` requests cancellation of a running job — the server stops the job's work and records the run as `Cancelled`, unless the work had already finished. Cancellation is best-effort: an in-flight blocking database statement runs to completion first, so the job stops at its next interruptible point rather than instantly. A cancelled recruitment run leaves the candidates it found so far as **deferred** (nothing invited), and the next `ccas recruit` for that club checks them first. Cancel is single-server-scoped — it reaches jobs running on the server it is sent to.

**Club targeting.** Slug-requiring commands take the club via `--club <slug>` rather than a positional argument; `membership`/`history` accept a comma-separated `--club a,b` or `--all` (every managed club) — but not both at once (`--all` with `--club` is rejected as a likely mistake). Wherever a command takes a slug, it also takes the address of the club's own page on Chess.com, as pasted from a browser, though not of the pages under it, such as its member list; the `blacklist` commands take a player's profile address the same way. When neither is given, the command falls back to the **current club** set with `ccas use-club <slug>` (stored as `current_club` in the [config file](#cli-config-file)); an explicit `--club`/`--all` always wins. `ccas use-club` is a local config write, which succeeds for any slug even with the server down, so it works offline. When a server *is* reachable it additionally makes a short best-effort check: it asks which club the slug reaches and remembers that club, not just the name, noting when the slug is a former name or reaches no club at all; it also refreshes the completion cache and notes if the club isn't one you manage (it never rejects a slug, but the server refuses jobs and `stats` for a club you do not manage until you `ccas club add` it). If the server can't be reached in a second or two it falls back to a cache-based hint and sets the club anyway.

**Clubs rename, and names get recycled.** A slug you type is resolved to a club rather than matched: a name the club no longer holds still reaches it, and if the name has since been taken over, the command acts on whoever holds it now — the CLI says so either way. The one thing it won't guess at is a name nobody holds any more that several clubs held before; it lists them and asks which you meant, or, with output redirected, tells you to name one with `--club-id <id>`, which every command that names a club takes (`club add` / `remove` / `show` take it in place of the slug). An id names a club outright, so it replaces `--club` rather than joining it — passing both is a usage error, since two ways of naming one club can disagree. To check which club a name or id reaches before acting on it, `ccas club show` prints the club and, when the name is not its own, why — the same answer the next command would act on (`club add` alone reaches further, below), and nothing run against it.

**Adding a club.** `ccas club add <slug>` takes any club on Chess.com, by a name the server has never seen too, which no other command will act on: `ccas club show`, say, answers "not found". A slug can say little about its club, so on a terminal it shows the club's display name and its page's address and asks before going ahead, unless you manage the club already; a no stores nothing. With no terminal it adds the club without asking. `--club-id` works only for a club the server knows, since Chess.com finds a club by name alone.

```bash
ccas use-club              # print the current club (exit 2 if none is set)
ccas use-club team-alpha   # set it
ccas use-club --clear      # unset it
ccas club list             # the managed set; '*' marks the current club
ccas club show team-alpha  # which club a name reaches, without acting on it
```

The current club and the managed set are separate things: `ccas club {add,remove,list}` edits the server-side set of clubs you run CCAS for (shared by every client of that server), while `ccas use-club` is a local per-machine pointer at which of them your commands target by default. Removing the club you're currently using clears the pointer, so the next bare command asks you to pick one instead of silently running against a club you no longer manage.

**Options go before arguments:** `ccas blacklist add --club team-alpha alice bob`. A line `ccas` can't read whole is refused, and nothing runs: an option the command doesn't have, one after an argument, one given twice or without its value, or an argument too many. So is a blank `--club`, as `--club "$CLUB"` gives when `CLUB` is unset, rather than running for the current club, or with `admin club-data` for every club. Some clubs' and players' names start with a dash; put those last, after `--`, as in `ccas blacklist add --club team-alpha -- -alice-`. `--help` after other words shows the command's help and runs nothing.

The server URL resolves in order: a global `--server <url>` flag, else `api_url` from the [config file](#cli-config-file), else the built-in default `http://127.0.0.1:8080`.

`ccas --version` prints the version; `ccas --help` and `ccas <command> --help` show usage.

### Running the server detached

`ccas server up` runs in the foreground (logs to stdout, Ctrl-C to stop). To background it:

```bash
ccas server up --detach      # (or -d) spawns a detached server, waits for /health/ready, prints "started, pid=<n>, db <host>/<db>"
ccas server status           # "running (ready)  pid <n>  127.0.0.1:8080  db ok (<host>/<db>)" (exit 0), else "not running" (exit 1)
ccas server down             # reads this port's pid file, asks first unless the server's database is local, sends SIGTERM, waits for a clean shutdown
ccas server list             # one row per pid file, plus a foreground server on this shell's port (marked *): "<port>  pid <n>  ready  db <host>/<db>"
ccas server status --port 8080   # status or down for another port's server, instead of this shell's
```

`server status` probes the loopback `/health/ready` endpoint (so it also detects a foreground server, which writes no pid file) and augments that with the pid file; it exits 0 only when the server is up **and** the database is reachable. The database it names is the one the server reports, not this shell's configuration.

Every boot (`ccas server up`, detached or not, and `ccas-server`) asks `Boot against <host>/<db>? [y/N]` on the terminal unless the database's address is `localhost` or a loopback IP, because a boot writes to its database before it serves anything. Only the address is checked: a tunnel to a remote database through `localhost` never asks, and an address that can't be read from the configuration does. Redirecting the server's output doesn't skip the question, and a server started in the background from a shell (`ccas-server &`) stops at it until brought back with `fg`. With no terminal at all (systemd, cron) nothing asks. Before that question and again after it, a boot checks it can listen on its port. If it can't, it says so and exits 1 without touching the database.

`ccas server down` asks the same way, `Stop the server on 127.0.0.1:<port> (pid <n>, db <host>/<db>)? [y/N]`, unless the database the server reports is local, since a shell for the wrong worktree reaches the other server through its port. A server that reports no database is asked about too. With no terminal to ask on (a script, an agent's shell) such a server is not stopped. Its `stopped` line names the same port, pid and database.

The detached server writes its pid to `${XDG_STATE_HOME:-~/.local/state}/ccas/ccas-<port>.pid` and its stdout/stderr to `<log_dir>/server-<port>.log` (`log_dir` from the [config file](#cli-config-file), default `~/.local/state/ccas/logs`). Both are named by the port, so two servers on one machine (one per worktree, say, each with its own `SERVER_PORT` and database) keep apart, and `status` and `down` act only on the server at this shell's port unless given `--port <n>`. `ccas server list` reads every pid file and probes every port at once, so a slow database delays the list by one probe's timeout, not one per server. It also lists this shell's port when a server answers there without a pid file, which is how a foreground server there shows; one on another port writes no pid file and isn't listed. With nothing to list, it prints no rows and says so on stderr. It only reads, leaving a stale pid file in place: `ccas server down --port <n>` clears it. Job logs are not named by the port: by default every server on the machine, whatever directory it was started from, writes them to `${XDG_STATE_HOME:-~/.local/state}/ccas/job-logs`. Give one of two such servers its own `JOB_LOGS_DIR` when their databases' `job_log_retention_days` differ, since each server's sweep applies its own window to every log there ([ADR 0024](docs/adr/0024-one-directory-per-machine.md)). `ccas server up --detach` refuses a port where a server already answers: `already running on 127.0.0.1:<port>, pid=<n>` for one it started, and a note to stop it first for one it didn't. It also refuses a port the server couldn't listen on, saying why. It waits 30s for the server to report ready before giving up and stopping it — raise that with `--ready-timeout-seconds <n>` or the config file's `ready_timeout_seconds` when the database is slow to wake (a suspended serverless compute can take longer than the default). For a supervised/long-lived server (systemd, Docker, Render) run the foreground `ccas-server` binary instead.

### Running the server under systemd

On Linux, [`contrib/ccas.service`](contrib/ccas.service) runs the foreground `ccas-server` as a systemd user unit, so systemd starts it and restarts it if it fails. Configure the server with `ccas config` first, since the unit sets no environment of its own; then:

```bash
sbt stage
ln -sf "$PWD/target/universal/stage/bin/ccas-server" ~/.local/bin/ccas-server
cp contrib/ccas.service ~/.config/systemd/user/
systemctl --user enable --now ccas.service
loginctl enable-linger "$USER"   # optional: start at boot, before you log in
```

`journalctl --user -u ccas` shows its output. Use `systemctl --user stop ccas` rather than `ccas server down`, which only stops servers it started itself.

### Shell completion

`ccas completion <bash|zsh|fish>` prints a self-contained, **pure-shell** completion script. It boots the JVM once when you install it; afterwards every `<TAB>` runs entirely in the shell (no JVM, no network), so completion is instant. The scripts complete subcommands and flags, plus **club slugs** (after `--club`, and for the `ccas use-club` argument), **criteria names** (after `ccas recruit --criteria`, and for `ccas recruitment-criteria show` and `set`) and **recent job ids** (for `ccas logs` and `ccas cancel`) read from cache files, the **job kinds and misfire policies** of `ccas schedule add`, the **settings `ccas config` knows**, with the values of those that take a fixed set (`ccas config set CCAS_BODY_STORE_BACKEND <TAB>` offers `fs s3`), the **settings `ccas settings set` and `unset` take**, and **file paths** after `ccas recruitment-criteria set --file`.

[`scripts/install-cli.sh`](#install-the-ccas-cli) installs it for you; the manual equivalents are:

```bash
# bash — install once (bash-completion auto-loads it)
ccas completion bash > ~/.local/share/bash-completion/completions/ccas

# zsh — add to ~/.zshrc, after `autoload -Uz compinit && compinit`
eval "$(ccas completion zsh)"

# fish
ccas completion fish > ~/.config/fish/completions/ccas.fish
```

For zsh, prefer generating the script once to a file and sourcing that (`ccas completion zsh > ~/.config/ccas/completion.zsh`, then `source ~/.config/ccas/completion.zsh` at the end of `~/.zshrc`) — the `eval` form boots the JVM on every new shell, while a pre-generated file keeps shell startup JVM-free. That is what the install script does.

Dynamic candidates come from `${XDG_CACHE_HOME:-~/.cache}/ccas/clubs.txt`, `criteria.txt` and `recent-jobs.txt`, refreshed automatically as you run normal commands (the club list is fetched from `GET /api/managed-clubs` at most every few hours — falling back to `GET /api/clubs` only while you manage no clubs yet — and so are the names of every managed club's criteria, in one list; each submitted job id is recorded). On a fresh install these are empty, so only subcommands and flags complete until the first command populates them — unless `default_clubs` is set in the [config file](#cli-config-file), which seeds the club list so completion works immediately.

## Jobs and the API

Every CLI command that reads or changes club data goes through the server's HTTP API, which scripts can call too. What each job does is in [`docs/architecture.md`](docs/architecture.md), section Applications, and every route, with how a request names a club, in section Routes.

## Configuration

The variables needed to boot are in [`.env.example`](.env.example); [`application.conf`](src/main/resources/application.conf) holds the full set. For the packaged binary the easiest way to set them is **`ccas config init`** (see [Server config file](#server-config-file-ccas-config) below), which persists them to a local file the server reads at boot — no hand-exported env vars. Required variables:

| Variable | Description |
|----------|-------------|
| `CCAS_CONTACT_EMAIL` | Contact in the `User-Agent` header of Chess.com API requests. Anything that calls Chess.com — the server included — refuses to start without it |
| `DATABASE_URL` *or* `DB_USER` + `DB_PASSWORD` + `DB_NAME` + `DB_PORT` + `DB_HOST` + `DB_SCHEMA` | PostgreSQL connection. `DATABASE_URL` (JDBC form, single-quoted to escape `&`) takes priority; the `DB_*` fields are only consulted when it's absent |

`DATABASE_URL` takes either the JDBC form or the `postgresql://user:pass@host/db?…` URI that Neon, Render, Supabase and friends hand out, and converts the latter, so paste whichever your provider gives you ([ADR 0014](docs/adr/0014-accept-both-database-url-forms.md)).

Optional overrides, with their defaults in [`application.conf`](src/main/resources/application.conf):

| Variable | Description |
|----------|-------------|
| `SERVER_PORT` | HTTP server port |
| `SERVER_HOST` | Bind address. Loopback by default (single-user, no-auth local model); set `0.0.0.0` for hosted deploys |
| `SCHEDULER_POLL_MINUTES` | How often the scheduler checks for due jobs, so the most a due job waits to start. An interval schedule runs at the check nearest its time, so up to half this early ([ADR 0029](docs/adr/0029-an-interval-schedule-fires-at-the-tick-nearest-its-time.md)). Most checks don't touch the database, so on Neon a shorter interval costs little; [ADR 0028](docs/adr/0028-the-scheduler-reads-only-when-a-schedule-can-be-due.md) says when one does |
| `SCHEDULER_<JOB>_INTERVAL_HOURS` / `SCHEDULER_<JOB>_ENABLED` | Boot-seed cadence/enable, per job. Two groups: the global sweeps `MATCHREF` and `CLUBDATA`, seeded once; and `HISTORY` and `MEMBERSHIP`, seeded once **per managed club**. Seed-only: at every boot, a schedule of that kind that does not exist yet (for each managed club, in the second group) is created with these values, and one that exists keeps its own. So a seeded schedule removed with `ccas schedule remove` returns at the next boot; to stop one, disable it (`PUT /api/schedules/:id` with `{"enabled": false}`) |
| `DB_POOL_MAX` / `DB_POOL_MIN_IDLE` | HikariCP pool sizing (a `MIN_IDLE` above 0 keeps a Neon compute awake) |
| `DB_POOL_CONNECTION_TIMEOUT` / `DB_POOL_IDLE_TIMEOUT` / `DB_POOL_MAX_LIFETIME` / `DB_POOL_KEEPALIVE_TIME` | HikariCP timeouts, in ms |
| `CHESS_COM_API_MAX_IN_FLIGHT` | Most requests to Chess.com at once |
| `CHESS_COM_API_MIN_REQUEST_DELAY_MS` | Least time between two requests. The client lengthens it by itself when Chess.com refuses one; `0` turns spacing off |
| `CHESS_COM_API_PACE_HOLD_MINUTES` | How long the slower pace is kept before it quickens again |
| `CHESS_COM_API_SERIAL_AFTER_REFUSALS` | How many refusals, each within 10 minutes of the last, drop the client to one request at a time. `1` does at the first, `0` never does |
| `CHESS_COM_API_MAX_BLOCK_MINUTES` | How long Chess.com may refuse everything before the running jobs stop |

When Chess.com refuses a request, the client pauses, then paces itself by what got through in the minute before ([ADR 0043](docs/adr/0043-a-refusal-measures-the-limit.md)); the `rate-limit` lines in the server's log say what it settled on. Fan-out is capped a second time, against the DB pool ([ADR 0004](docs/adr/0004-api-fan-out-concurrency-cap.md)). `ccas config list` shows every tunable parameter and its default.

Running against Neon, where a compute suspends when idle, has its own page: [`docs/neon.md`](docs/neon.md) covers the pool settings that let it, and backups.

### Server config file (`ccas config`)

The packaged `ccas` / `ccas-server` binaries read the settings above from the **process environment** — they do **not** load a `.env` file (that's auto-sourced only for `sbt run`). Rather than export them by hand before every `ccas server up`, manage them with `ccas config`, which persists them to `${XDG_CONFIG_HOME:-~/.config}/ccas/ccas.env` — an owner-only (`0600`) `KEY=VALUE` file:

```
ccas config init                   # interactive wizard: contact email, DB connection, port
ccas config set SERVER_PORT 9090   # set one value
ccas config get DATABASE_URL       # print one value (raw)
ccas config list                   # each setting's value and default (secrets shown as ****)
ccas config list --show-secrets    # reveal secret values
ccas config unset SERVER_PORT      # remove a value
ccas config path                   # print the file's path
```

At boot the server applies this file as a JVM overlay, so the **resolution order is: process environment → `ccas.env` → built-in default.** A real env var (or a systemd `Environment=` / container secret) always wins over the file, so hosted deployments keep injecting secrets through the environment. `DATABASE_URL` and `DB_PASSWORD` live in the `0600` file and are redacted by `list` unless `--show-secrets`. In `list`, `-` means not set, or no default, and `(env)` marks a value from the environment of the shell you run it from; a server started elsewhere, such as by systemd, may not have it. Since the server reads the file itself, a systemd unit needs no `EnvironmentFile=` line ([Running the server under systemd](#running-the-server-under-systemd)). `ccas config set DATABASE_URL <url>` stores the URL literally (no shell-quoting needed) — only single-quote the `&` yourself if you intend to `source` the file in a POSIX shell. This is the *server*-bootstrap file; it is separate from the CLI client's [`config.conf`](#cli-config-file).

### DB-owned settings

Some app-wide policy lives in the `app_setting` table (`key TEXT PK, value TEXT`) rather than HOCON/env, so it stays consistent across every process on one DB and is tunable without a redeploy. Each setting has a compiled-in default used when its row is absent; the DB row, once set, overrides it. The registry, defaults and rules included, is `AppSetting.Key`:

| Key | Effect |
|-----|--------|
| `cache_retention_days` | How long cached Chess.com responses are kept before the retention sweep drops them |
| `fetch_failure_retention_days` | How long `api_fetch_failure` audit rows are kept |
| `job_log_retention_days` | How long per-job log files are kept |
| `progress_refresh_interval_ms` | How often a followed job's progress bar redraws |

Change them through the server with `ccas settings`:

```bash
ccas settings list                             # each setting's value and default, and any row no setting reads
ccas settings set cache_retention_days 14      # refused, saying what the key takes, for an unknown key or a bad value
ccas settings unset cache_retention_days       # back to the default; also removes a row under an unknown key
```

With no server running, SQL does the same, unchecked:

```sql
INSERT INTO app_setting (key, value) VALUES ('cache_retention_days', '14')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
```

`cache_retention_days`, `fetch_failure_retention_days` and `job_log_retention_days` are re-read by every pass of the server's daily retention sweep, so a change lands within a day. `progress_refresh_interval_ms` is read per progress subscription, so it applies to the next followed job. A stored value a setting doesn't take is read as its default, with a warning: a retention window of 0 would sweep everything on every pass, and one of millions of days would fail every pass, since Postgres stores no timestamp that early. A row under any other key, such as a typo, has no effect; the server logs a warning naming it, and the known settings, at boot and once a day.

### Response-body store

Cached Chess.com response **bodies** are content-addressed by SHA-256 and stored outside Postgres; only the metadata index (`api_response_cache`) stays in the database. The backend is chosen by `CCAS_BODY_STORE_BACKEND`:

| Backend | Notes |
|---------|-------|
| `fs` (default) | Local disk, no configuration. Root defaults to `${XDG_CACHE_HOME:-~/.cache}/ccas/bodies`; override with `CCAS_BODY_STORE_FS_ROOT`. Give it an **absolute** path — a relative one resolves against whatever directory the process was launched from, and the server warns at startup when it sees one |
| `s3` | Any S3-compatible endpoint. Used against Cloudflare R2, where egress is free. Requires `CCAS_R2_ENDPOINT`, `CCAS_R2_BUCKET` and the `CCAS_R2_ACCESS_KEY` / `CCAS_R2_SECRET_KEY` pair (`CCAS_R2_REGION` defaults to `auto`) |

Set the two R2 credentials with `ccas config set` rather than in `.env` — `ccas config` stores them `0600` and redacts them from `list`.

The store is deliberately **non-critical**: it is a cache, not a source of truth, so a lost or unreachable body just re-fetches from Chess.com. An outage degrades caching to off — reads fall through to the network, writes are skipped, requests keep succeeding — and the cache self-heals on the first successful write. The server logs one warning when the store first fails and one info line when it recovers, rather than one line per failed operation.

Because waiting on a cache is never obligatory, the same applies to a store that is merely **slow**: every operation has a deadline, and breaching it degrades exactly like an error. The defaults are in [`application.conf`](src/main/resources/application.conf), and deliberately loose: tighten them from `client_stats.cache_unserved`, not by guessing, since a read deadline below the store's real p99 turns the cache into an amplifier of Chess.com load ([ADR 0009](docs/adr/0009-bound-every-body-store-operation.md)).

| Key | Effect |
|-----|--------|
| `CCAS_BODY_STORE_READ_TIMEOUT_MS` | Deadline for a cache read. Breaching it costs one Chess.com request |
| `CCAS_BODY_STORE_WRITE_TIMEOUT_MS` | Deadline for a cache write. Breaching it only means the response is not cached |
| `CCAS_R2_CONNECT_TIMEOUT_MS` | `s3` transport connect timeout |
| `CCAS_R2_SOCKET_TIMEOUT_MS` | `s3` transport socket timeout. Must not exceed the widest deadline above |

Set **no** expiry rule on the `bodies/` prefix, where CCAS keeps every body: the server's daily retention pass deletes each object no cache or failure row names once it is a day old, and an age rule would delete bodies still in use. R2's default multipart-abort rule can stay. The first pass claims the store for its database by writing an `owner` marker (at the bucket root, or in the fs root), and a server on any other database leaves that store alone, saying so in its log. So let production's own server be the first to sweep the production bucket, and check that its `Body store claimed` line names production's database. So after moving the database to a new cluster by dump and restore, delete the marker once, and the next pass claims the store for the new one. [ADR 0039](docs/adr/0039-a-body-is-uploaded-once.md) says why.

### Deployment model

**One `CcasServer` per database is the supported model.** Running CLI commands alongside that server against the same DB is fine — the CLI has no `JobRunner`, so it never touches scheduled-job state; it only shares the Chess.com egress.

Running **two or more servers** against one DB is **not supported**: a starting server marks every `Running` job failed, another server's included (#110), and the Chess.com rate limiter is per-process, so N servers send N times the per-IP request rate (#111). Running several is tracked under #194, gated on both.

### CLI config file

The `ccas` CLI (the client, not the server) reads optional settings from `${XDG_CONFIG_HOME:-~/.config}/ccas/config.conf` (HOCON):

```hocon
api_url               = "http://127.0.0.1:8080"     # default server URL
default_clubs         = ["team-alpha", "team-beta"] # seed shell-completion suggestions
log_dir               = "~/.local/state/ccas/logs"  # where `ccas server up --detach` writes server-<port>.log
current_club          = "team-alpha"                # default club when a command omits --club (via `ccas use-club`)
ready_timeout_seconds = 90                          # readiness wait for `ccas server up --detach` (default 30)
```

- **Server URL** resolves `--server <url>` flag → `api_url` → built-in `http://127.0.0.1:8080`.
- **`default_clubs`** seeds the completion club list on a fresh install (before any `GET /api/managed-clubs` round-trip); real slugs replace it on the next command.
- **`current_club`** is the club a slug-requiring command targets when neither `--club` nor `--all` is given. Set it with `ccas use-club <slug>` (which rewrites just this key, preserving your other keys and comments) rather than editing by hand.
- **`ready_timeout_seconds`** is the readiness wait for `ccas server up --detach`, overridden per run by `--ready-timeout-seconds <n>`. The right value depends on the database, not on the code: 30s is generous for a local Postgres and tight for a provider that suspends idle computes.
- A missing file is fine — the CLI falls back to built-in defaults. A malformed file fails fast with `error: invalid config file <path>: …` (exit 2).

This is separate from the server's `application.conf` / environment configuration above.

## Troubleshooting

**`docker compose up` fails to bind port 5432.** A host-native PostgreSQL is already listening. Either move the container to another port with `DB_PORT` (which also points the app and the test suite at it), or stop that service, or use it directly — Compose exists here only to supply the databases, so a local instance serves them once it has the role and both databases:

```sql
CREATE ROLE ccas LOGIN PASSWORD 'ccas';
CREATE DATABASE ccas OWNER ccas;
CREATE DATABASE ccas_test OWNER ccas;   -- OWNER matters: Postgres 15+ blocks non-owner writes to public
\c ccas
CREATE SCHEMA IF NOT EXISTS test AUTHORIZATION ccas;
CREATE EXTENSION IF NOT EXISTS btree_gist;
\c ccas_test
CREATE EXTENSION IF NOT EXISTS btree_gist;
```

**Boot fails with `club_name needs the btree_gist extension`.** Every database CCAS runs against needs `CREATE EXTENSION btree_gist;` once, run by hand — Neon included. The server deliberately never installs extensions itself; the message names the ADR that says why.

**Boot is refused over the database's schema version.** Each database records the schema it was last migrated to, in `schema_version`, and a server starts only on the one its build expects ([0042](docs/adr/0042-a-database-records-its-schema-version.md)). The message says what to do; the numbered migrations, each with its way back, are in the newer build's `sql/`. If it says the database has no version, its last migration was before versions were recorded (#747). Bring its tables up to version 1 if they are older (the first commit of `src/test/resources/snapshot/schema/tables.txt` lists them), then record version 1, as the role that owns them and in the schema they are in. Any later migrations come after that.

```sql
CREATE TABLE IF NOT EXISTS schema_version (id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id), version INT NOT NULL);
INSERT INTO schema_version (version) VALUES (1) ON CONFLICT (id) DO NOTHING;
```

**A run hangs with no progress.** Read the client's progress bar first — it prints `API: active/most`, the requests in flight and the most there may be. **`API: 0/N (throttled)`** may only be waiting: Chess.com refused a request, and the client pauses until it answers again. The `rate-limit` lines in the server log say so, and the run then carries on, or stops by itself after `CHESS_COM_API_MAX_BLOCK_MINUTES`, so don't restart the server. A hang showing `API: 0/N` with no such line means nothing is in flight over HTTP, so the stuck fiber is in a blocking JDBC call; `API: N/N` stuck at N ≥ 1 points at an HTTP read instead. The JDBC case was the symptom of pgjdbc's `socketTimeout` defaulting to infinite (a silently-dropped connection parks in `socket.read()` forever); that is now bounded by `DB_SOCKET_TIMEOUT_SECONDS` / `DB_CONNECT_TIMEOUT_SECONDS` / `DB_TCP_KEEP_ALIVE`, so raise those before suspecting application code. A transaction whose connection dropped no longer holds up its own retry for minutes: the server ends it after half `DB_SOCKET_TIMEOUT_SECONDS` ([0037](docs/adr/0037-a-transaction-limits-its-own-idle-time.md)).

**The server is slow to start, or doesn't.** A boot logs each step as it starts (`[boot] Starting the database pool`) and as it ends (`[boot] Started the database pool in 4 m 12 s`), between `Starting up` and a `Started in …` total. The step holding it up is the one with a `Starting` line and no `Started` line; steps that don't depend on each other start together, so their lines interleave, and one that fails leaves those it interrupts open too, with the error saying which failed. While a boot lasts, `Still starting after …` every 30 seconds shows the process is alive. The pool's step covers applying the tables, so a suspended database waking up shows there.

**The server is slow to stop, or doesn't.** A stop logs each step as it starts (`[shutdown] Stopping the database pool`) and as it ends (`[shutdown] Stopped the database pool in 2 ms`), between `Shutting down` and a `Stopped in <n> ms` total. The step that hangs is the one with a `Stopping` line and no `Stopped` line; most steps run one at a time, but the database pool and the HTTP client stop together, so their lines interleave. A stop that outlasts `CcasServer.gracefulShutdownTimeout` gives up: ZIO prints `**** WARNING **** Timed out waiting for ZIO application to shut down` and the process exits, sooner than `ccas server down` would SIGKILL it. A process still alive after `Stopped in …` is waiting on fibers left running in the background, which ZIO interrupts and waits for once CCAS's own cleanup is done. `kill -INFO <pid>` (`kill -USR1 <pid>` on Linux) makes ZIO print every fiber and the source line it waits at to the server's stderr, which for a detached server is its log.

**A scheduled job fires late, or not at all.** The scheduler polls every `SCHEDULER_POLL_MINUTES` of *awake* time: its timer stops while the machine sleeps, so on a laptop a due job waits until the machine has been awake that long. On a Mac, `pmset -g log` shows the sleeps, and `caffeinate -i -w <server pid>` keeps the machine from idle-sleeping while the server runs (closing a laptop's lid still sleeps it). A server suspended with Ctrl-Z runs nothing until it is resumed; `ps -o stat= -p <pid>` starts with `T`.

The first poll runs at boot, and fires every schedule that came due while the server was down: an interval schedule past its interval, a cron schedule set to catch up, and one set to skip whose boundary passed only shortly before boot. To hold one back, disable it before the restart: `PUT /api/schedules/:id` with `{"enabled": false}` while the server runs, or `UPDATE job_schedule SET enabled = false WHERE id = …` once it is down. That postpones the run rather than skipping it: once re-enabled, the schedule is still overdue and fires at the next poll. The CLI cannot disable a schedule, and the `SCHEDULER_*_ENABLED` settings apply only when a schedule is seeded. A schedule changed with SQL while the server runs is seen within `MaxReadGap` (`JobScheduler`), since the server rereads the schedules only now and then ([ADR 0028](docs/adr/0028-the-scheduler-reads-only-when-a-schedule-can-be-due.md)).

**Any build fails with `Unable to locate a Java Runtime`.** Check `java -version` before suspecting anything else. This has happened via a stale SDKMAN candidate: an entry installed from Homebrew (`21.0.12-brew`) is a symlink into the Homebrew keg, so removing or upgrading that formula leaves the candidate dangling and every `java` invocation fails. `sdk env` in the repo root selects the pinned Temurin build; `sdk uninstall java <dangling-candidate>` clears the stale entry.

## Further Reading

- [Contributing](CONTRIBUTING.md) -- setting up a clone to work on the code
- [Running on Neon](docs/neon.md) -- the pool settings for a suspending compute, and backups
- [Architecture reference](docs/architecture.md) -- what each part is and how the pieces connect
- [Architecture decision records](docs/adr/) -- why things are the way they are, one decision per file
- [Documentation standard](docs/documentation-standard.md) -- where each kind of knowledge lives, and how much of it to write
- [CLAUDE.md](CLAUDE.md) -- conventions and build commands for AI-assisted development
