# An outage stops a run outside the error channel

**Status:** Accepted, 2026-12-08 (#584). Amended by #763: a block that outlasts `max-block-minutes` is an outage too, and so is Chess.com keeping a web request waiting.

## Context

When the network or Chess.com goes down mid-run, a job must stop rather than record every item it reaches as failed. The first time it didn't, a brief local DNS drop marked about 218 players `ApiError` and hid them from MatchRef for 3 days (#119). The client already raised one type for the outage, `NetworkUnavailableException`, a connection error that outlasts its retries or a streak of 5xx across URLs ([0032](0032-a-streak-of-server-errors-is-an-outage.md)). But it raised it as a typed failure, so every `catchAll`, `ignore`, `either`, `orElse`, `retry` or `foldZIO` between the fetch and the job caught it too, unless someone wrote a guard. By #584 there were 36 hand-placed guards: 24 `recoverUnless` calls, 5 explicit arms and the outage case of `swallowRecoveryErrors`'s 7 calls.

Guards were missed twice: #122 brought outage handling to three apps but not ClubData, and #582 found five more sites. Two were still missing when #584 was planned, both an `.ignore` on a match-ref write that fetches a match (`RecruitmentApp`, `RecruitmentFilters`). Production has never declared an outage: none of the 863 job runs from 2026-06-25 to 2026-12-08 ended on one, and the connection-reset bursts in the 30 days of `api_fetch_failure` were all absorbed by retries. So the guards guard against something rare and costly, which is when a forgotten one goes unnoticed longest.

## Decision

**The client raises the outage as a defect** (`ZIO.die`), and the type is renamed `ChessComUnavailableException`, since it covers Chess.com's 5xx as well as the network. ZIO's typed handlers never see a defect, so a handler written for an ordinary failure cannot swallow an outage, in any package, today or later, with one exception below. The 36 guards are gone. The client counts the outage as a failed request before it dies, so `client_stats` is unchanged. The client already dies for the same reason when it is used inside a transaction (#300): a caller's fallback would hide the mistake.

`foreachPar` still interrupts its siblings on a defect, `onError` finalisers still run, and `withTransaction` rolls back and re-raises the cause. Three boundaries want the outage and read it from the `Cause`, with `ChessComUnavailableException.in`:

- **Routes** answer 503 with its message, as before. `ChessComClient.promptly` raises it after 20 s of waiting, for a web request only ([0043](0043-a-refusal-measures-the-limit.md)).
- **`JobRunner`** records the job `Failed` with its message, ahead of the siblings it interrupted, which ZIO's `squash` would name instead, and logs one warning line, `Job stopped: …`, rather than "Job died" with a trace: the outage is not a bug in the job.
- **`ClubRequest.resolve`**, the routes' club resolution, keeps the local answer when the check that adjudicates a former name meets an outage, as `ClubResolution.adjudicate` does for any other failed check: adjudication refines a usable answer, so an unreachable Chess.com must not fail a submit. `ClubRequest.runFinding`, `club add`'s own, does the same for a name known here, and fails for one never seen, which has no local answer. A job that adjudicates, as ClubData does for the clubs it is named, stops.

**A scalafix rule, `OutagePassesThrough`, reports the methods that can catch or drop a defect** (`catchAllCause`, `catchSomeDefect`, `foldCauseZIO`, `sandbox`, `exit`, `resurrect`, `race`, whose winner's success hides a loser's defect, and their kin, listed in the rule) in the packages `OutagePassesThrough.packages` names in `.scalafix.conf`, those where the fetch paths live. A deliberate one is waived where it stands with `// scalafix:ok OutagePassesThrough` and a comment saying why, as ClubData's log of an admin change is: it fetches nothing. The three boundaries sit outside those packages. The tests are exempt: they read how their subject exited.

## Alternatives rejected

- **A rule that checks the guards**, as #584 first proposed: flag a `catchAll`, `catchAllCause` or `foldZIO` that neither re-raises the outage nor carries a waiver. A syntactic rule sees names, not types: it would not have seen the two `.ignore` gaps, and widening it to `ignore`, `orElse` or `fold` reports every `Option.orElse` and `Either.fold` too. Every handler that only reads the database would need a waiver forever, and the 36 guards would stay.
- **A `catchRecoverable` combinator** that re-raises the outage, for every fetch-path handler to use instead of `catchAll`: still opt-in, so a new site can miss it the same way.
- **Interrupting the job** from the client: interruption carries no cause, so the job could not record why it stopped, and a fiber that interrupts its own parent is hard to follow.

## Consequences

- **A defect means "stop the run" here, not only "a bug".** ZIO Test reports an outage as died, and a reader meeting `ZIO.die` in the client needs this record. Code that reads a whole `Cause` on a fetch path has to decide what an outage means there, which is what the rule asks.
- **An app cannot react to an outage with an ordinary handler**, to flush partial data, say. None did: the guards only re-raised. A finaliser (`onError`, `ensuring`) still runs, and ClubData's "Stopped" summary is one.
- **A parallel region that ends with an ordinary failure beside the outage loses the outage to a typed handler.** `foreachPar` gathers every fiber's exit, and `catchAll` runs on the failure when there is one, dropping the defect. It needs a fetch to fail and another to die of the outage at the same moment, since the first to end interrupts the rest. The handler then records one item's failure, and the run's next fetch meets the outage again. Before 0034 the same region lost it the same way.
- **A handler that completes a promise must see every exit.** `tapBoth(promise.fail, promise.succeed)` never runs on a defect, so a cache that shares one fetch among fibers would leave its promise open, and the next fiber to ask would wait for ever. The five such caches go through `OncePerKey`, which completes the promise with whatever exit the fetch reaches.
- **The rule reads names.** A method of ours with one of those names is reported, and a defect caught outside the listed packages, around app code, is not checked. Each app's outage tests are the end-to-end check, and a test in `TestChessComClientThrottling` shows each kind of typed handler letting an outage through. Names a plain field shares (`cause`) or that fibers need (`fork`, `await`) are left out, since the rule would flag every use.
- **Like the rules in [0025](0025-conventions-checked-by-scalafix.md), it has no unit tests.** Its cases were checked by fault injection: each method planted in `ccas.analysis` was reported at its line, and the same file in `ccas.server` was not.
