# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

This file holds **rules and orientation** — the things you must not get wrong, and enough of a map to find the rest. What each part *is* lives in [`docs/architecture.md`](docs/architecture.md): the packages, the types and database layer, the apps, routes and jobs. *Why* it is that way lives in [`docs/adr/`](docs/adr/), indexed by area in its README. How to install, run and configure it lives in [`README.md`](README.md). See [`docs/documentation-standard.md`](docs/documentation-standard.md) for why the split exists and what belongs where.

## Project Overview

CCAS (Chess Club Admin System) pulls data from the Chess.com public API into PostgreSQL for chess club administration: membership tracking, member performance analysis, and scouting/recruiting players from other clubs. It includes a backend HTTP server with job scheduling, and a CLI.

## Build & Test Commands

An sbt project in Scala 3. Exact versions, the JDK's included, live in `project/Versions.scala`, `project/build.properties` and `.sdkmanrc`; don't mirror them here.

The JDK is pinned in `.sdkmanrc`: run `sdk env` in the repo root, or `sdk env install` on a fresh machine. If a build fails with "Unable to locate a Java Runtime", check `java -version` before anything else.

- **Compile:** `sbt compile`
- **Run all tests:** `sbt test`
- **Run a single test suite:** `sbt "testOnly ccas.api.TestApiJsonParsing"` (fully qualified object name)
- **Check formatting, the conventions scalafix enforces, and public members no production code calls:** `sbt lint` ([0035](docs/adr/0035-members-without-a-production-caller.md)); `sbt lintFix` applies both tools' fixes. scalafmt skips files git does not track (`project.git`), so `git add -N` a new file first
- **Test the scripts:** `python3 -B -m unittest discover -s scripts -p 'test_*.py'` (`-B`: bytecode in `scripts/` fails `TestAdvisoryLock`)

Tests use ZIO Test (`ZIOSpecDefault`). SQL tests require a running PostgreSQL instance with a `ccas_test` database, and use it even with `DATABASE_URL` exported: `src/test/resources/application.conf` nulls `database.url`, and `FreshSchemaLayer` still refuses to reset a schema in any database not named `*_test`, in case another route reaches production. A tracked `pre-push` hook runs the full suite before every push — enable it per clone with `git config core.hooksPath .githooks`.

## Workflow

Every piece of work runs the same sequence. Take each step unprompted; the developer should not have to ask for any of them. These steps and the skills' checklists are a floor, not a ceiling: anything else that looks wrong is worth raising.

Work begun without `/pick-issue` still opens with what follows the pick: the effort and plan-first recommendation, and a re-read of the issue with its comments. An unfiled task, unless trivial, first gets a drafted issue, shown in the chat, so the plan, the review and `/land` have a record.

1. **Plan**, in plan mode, before writing code for an issue, or for any request that involves a design choice. Investigate before entering plan mode, database queries included: plan mode ignores the hook that approves Neon `SELECT`s, so each one there prompts. Show the plan in the chat, since the developer does not always read GitHub, and in plain terms:
   - the problem as the operator meets it, its cause, and what leaving it costs, measured, allowing for bias in our data: a club-specific job has only seen the clubs it was run on. For a bug, the cause includes the wrong assumption behind it and every other place relying on it, found by search: fixed here or filed (#614 to #634 met one at a time), by a type that makes each place decide where one can (#638)
   - the change, and what else it touches. Where that means the same small edit in many places, consider giving them one shared definition instead, and say which you chose
   - the tests by name: a test's name is the guarantee it documents
   - where the schema or stored data change, the way back
   - for a bug that reached stored data, which step of this workflow should have caught it, and the change to that step

   Propose the correct fix over a workaround: with one operator and two databases, migration cost is no reason to defer it. Show each design choice as a worked example with a recommendation, and before showing the plan, check its blast radius and re-read each claim against the code it cites. Wait for agreement (`ExitPlanMode`'s approval; a rejection's notes are the next round), then post the plan to the issue as the record. A plan waived at `/pick-issue` was judged from the issue alone: if the code reveals a design choice, grows the work well past the recap, or reaches the schema, `ccas.utils.client`, the cache tables, the CLI tree or what a Chess.com response means, show one after all.
2. **Build.**
3. **Review** with `/review-change`, which fixes what it finds and hands over a report, step 4's check included. Then stop (see Git).
4. **Before shipping**: open questions, follow-ups worth an issue, and anything the plan promised that has not landed. A gap the change leaves goes in an open issue, never only on the one it closes: nothing surfaces a closed issue's comments. `/land` re-checks only what changed since the review reported it.
5. **Before the session ends**: stop background tasks, post the agreed issues and comments, save what a future session needs, and say whether the standards should change.

**Effort.** Only the developer can change the session's effort level, and a change applies from their next message. The plan takes the level its area calls for, recommended with the reason at the pick, where the developer is answering anyway; a change planned at xhigh is built and reviewed at xhigh, with no stop between (#689), and any other at high, or medium for a build the compiler drives, recommended at the plan's approval. The review's bug-finding runs in `/code-review`'s agents at their own level (#509, #477). If a recommendation differs from `$CLAUDE_EFFORT`, end the turn on it: the new level starts with their next message, which an `AskUserQuestion` answer is not. Recommend again only when the plan shows a level was wrong, or more building follows a review. Start from xhigh when the change reaches an area step 1 names, or concurrency; high for other code; medium for docs, or for mechanical changes that tests already guard. The developer's trials recalibrate these.

When unsure of anything — a finding, a design choice, what the developer meant — ask rather than guess. Put every question for the developer through `AskUserQuestion`, recommendation first, never as prose at the end of a report, where it gets missed. Batch a stop's questions into one call, and list them in the message too, one line each; after the answers, state each decision in one line before acting on it, so the transcript records what was asked and decided.

**Say how you know.** A claim about the code, the data or an outside system rests on something read or run in this session — a `file:line`, a command's output, a test name — cited when the developer will act on it; anything unchecked says so. Memory, of the code or of an earlier session, is a lead to check, not a source.

**The standards answer to the work.** This workflow, the skills and these conventions change on evidence from the session: something the developer had to ask for is a gap; a step that keeps finding nothing, or that the developer skips or overrides, is friction; a defect that got past review is an escape. Propose the edit in that session, a cut for friction. An escape of a kind that has happened before gets a mechanical guard — a test, a check in a script, a hook — not another sentence. A trial, of a workflow step, a tool or a production setting, runs on an open issue labelled `trial`, not on the issue whose change starts it: the issue names the measure, checked to be one that can be taken, the end (a count of data points or a date) and the outcome if it ends undecided, and each run posts its data point there that session. An established practice from elsewhere is worth proposing when the evidence here shows the gap it closes. "Standards: no change" is the usual answer. Deletion is the default, as in [`docs/documentation-standard.md`](docs/documentation-standard.md), §10.

## Conventions

Rules that aren't derivable from reading the code. Follow them; they exist because the alternative was tried.

**Git.** Never `git commit`, `git push`, or open a PR without the developer's explicit go-ahead **in that message**. Finish the work, run the suite, and leave the changes uncommitted in the working tree; then report and stop. Review happens on the working-tree diff, and committing buries the change behind commit boundaries where it is much harder to examine — a commit message also asserts what a change does while it is still under review. Announcing an intention to commit earlier in the session is not approval; neither is a background-task notification, nor approval of an earlier commit, nor agreement to a plan that contains commits. Approval is per-action: "commit this" is not "push this", and neither is "open a PR". A "Land now" answer to `/review-change`'s closing question is the go-ahead for `/land`'s whole flow; the merge stays the developer's. Offer the commit rather than making it, and give a requested sweep across existing code a PR of its own: PRs are squash-merged, so a separate commit inside one does not survive on `main`. If a commit has already happened unapproved, say so and offer to `git reset --soft` back to the base branch. Never commit while `wip` is checked out either — cut a feature branch first with `git switch -c <type>/<slug>`, which carries uncommitted work across. `wip` is a local parking branch that must only ever lag `main`; a commit on it turns re-parking from a fast-forward into a judgement call about whether that commit still exists anywhere else.

**Communications.** A commit message, PR body, issue or comment is published when sent, to a public repo, without passing the developer's diff review. Before sending one: check its claims against the code, resolve its references (issues, SHAs, links), write it for a reader who was not in the session, and leave out secrets, session links and local paths. Design discussion goes in the issue it belongs to; comment on an existing issue before filing a near-duplicate (`gh issue list`). Show a new issue, or a comment that records a decision, in the chat first; `/land`'s backrefs go straight out.

**Documentation.** Follow [`docs/documentation-standard.md`](docs/documentation-standard.md); `scripts/check-docs.py` enforces the mechanical half from `pre-push` and CI, including the word budgets of this file and of `.claude/rules/`. Length ceilings are judgement calls — waive one inline with `docs-standard: allow long-block -- <reason>` rather than contorting the code, and never reach for `--no-verify`. `--report` prints the review agenda. Nothing in that document outranks the work. One fact, one home: scaladoc for how to call a thing, `//` for why a line is strange, an ADR for why X over Y, README for how to run it, the test name for what is guaranteed. Never restate a machine-readable fact (versions, defaults, schema) in prose — point at the definition. Comment budgets: `//` ≤ 3 lines, member scaladoc ≤ 10, class scaladoc ≤ 15. Over budget means the knowledge belongs in an ADR, with a one-line pointer left in the code, or, where it earns its place beside the code, written in full; never squeezed to fit. Scala already says most of it — do not narrate a `sealed trait`'s variants, an `Option`, or an error channel back to the reader.

**ADRs.** Read the relevant ADR **before** changing anything in `ccas.utils.client`, the cache tables, or the CLI command tree. Each one records a trade-off that was argued and, in several cases, a fix that was tried and reverted.

**Spelling.** British spelling throughout — identifiers, comments, docs, commit messages — except where a third-party name forces American (`zio.Fiber`, not `zio.Fibre`).

**Rules by location.** Scala style and ZIO idioms ([`scala.md`](.claude/rules/scala.md)), tests ([`tests.md`](.claude/rules/tests.md)) and the CLI ([`cli.md`](.claude/rules/cli.md)) live in `.claude/rules/`, each loaded when you touch a file its `paths:` header covers. Read the matching one first when you create a covered file before opening any, or edit one after a compaction.

**SQL.** Write methods return the number of rows affected, not `Unit`. Record names once per transaction (`Player.writeBatch` for batches; [0020](docs/adr/0020-claims-on-one-name-queue.md)). Never use `ChessComClient` inside `withTransaction`: the connection and locks would stay held across the round trip, and the client dies if you try (#300). Prefer `UNION ALL` over `UNION` where deduplication isn't needed.

**Chess.com API behaviour.** The API misleads in specific, recorded ways: fields that lie, 404s that are not permanent, closed accounts that vanish from rosters while still members. Before writing code that decides what a response means — what a status, a timestamp, an absence or a 404 says — read [`docs/chess-com-api.md`](docs/chess-com-api.md), and record anything new you observe there, dated. A reported-not-found is an answer, not a failure: the client returns `FetchResult.Missing` and the app decides what absence means ([0019](docs/adr/0019-a-reported-404-is-an-answer.md)).

**Schema changes.** Never key a table on a mutable external label: when Chess.com owns both an id and a name, the id is identity and the name is history ([0016](docs/adr/0016-identity-is-the-id-names-are-observations.md)). The `createTable` definitions in code are the schema of record — there is no migration framework. Apply a change by editing the `CREATE TABLE` and running the equivalent `ALTER` against each existing database by hand; `/migrate` has the steps. Raise `SchemaVersion.Current` with it: a boot refuses a database at any other version ([0042](docs/adr/0042-a-database-records-its-schema-version.md)). `sql/` keeps the script of every change that raises it, way back included, since a refused boot asks for one by number; the scripts without a number are history.

**Deployment.** One `CcasServer` per database is the supported model; a CLI alongside it on the same database is fine, since the CLI builds no `JobRunner`. Two or more servers against one database are unsupported until #110 and #111 are fixed (#194). The one-server premise is itself under question (#220): keep new coordination in Postgres, and flag any new dependence on a single server.
