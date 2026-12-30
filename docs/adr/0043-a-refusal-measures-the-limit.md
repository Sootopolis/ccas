# A refusal measures Chess.com's limit, and sets the pace

**Status:** Accepted, 2026-12-30 (#763). Supersedes [0012](0012-gate-based-adaptive-throttle.md) (the ladder of permits), [0040](0040-refusals-lengthen-the-request-spacing.md) (how refusals lengthen the spacing) and [0006](0006-pacing-ema-measures-the-http-exchange-only.md) (the response-time average).

## Context

On 2026-12-29 the ClubData sweep took 225 minutes instead of about 51, and left 289 clubs and 247 match lists unread. Neither the code nor the settings had changed: Chess.com had lowered its limit to 150 requests a minute, and refused everything for 60 s once it was passed ([evidence](../chess-com-api.md#rate-limits-are-unpublished)). The client had four things wrong.

- **It treated refusals as noise**, to be averaged over a window until they passed a threshold. But 226,987 requests from 22 to 28 December drew none, so one refusal means a limit, and what got through in the minute before it is that limit.
- **It cut the requests in flight first**, to 1, and climbed back. From 4 up that changes nothing, as 0040 found, and even one at a time is about 217 requests a minute.
- **Its retries ended before the block did**, after about 31 s, which is what lost the clubs.
- **It forgot the pace that worked** within minutes, and ran back into the limit every four and a half.

## Decision

**A refusal pauses the whole client, and sets the least time between requests from what was answered in the minute before it.** `RequestPacer` holds the rule as a pure value, worked out for the time asked about, so recovery needs no timer.

- **The pace** is a minute divided by the answers in it, plus 5%. With fewer than 60 answers there is too little to measure, so it lengthens by a quarter instead, to a second at most. A refusal never shortens it. It holds for `pace-hold-minutes` once the block ends, then quickens by 5% a minute to `min-request-delay-ms`. A minimum of 0 turns spacing off.
- **The pause** is 10 s, then 20, 40 and 60 while nothing is answered. A refusal of a request sent before the pause counts for nothing more.
- **Retries wait for the pause.** Only the refusal that starts a block uses one of a request's `max-429-retries`, so a block loses nothing however long it is, while a URL that is refused as others are answered still fails.
- **One request at a time is the last resort.** Chess.com documents that it may refuse parallel requests, which no pace can fix. So `serial-after-refusals` refusals, each within 10 minutes of the one before, drop the client to one for the hold. It then doubles each minute up to `max-in-flight`, and only after that does the pace quicken, so that a refusal shows which of the two brought it.
- **A block of `max-block-minutes` is an outage** ([0034](0034-an-outage-stops-a-run-outside-the-error-channel.md)). An answer to any request sent since the block began ends it, even if a later refusal overtook that answer.
- **The pace survives a restart.** It is stored in `client_stats` with the time it was measured, and a starting client takes up the newest, which has eased by its age. One at a time doesn't survive.
- **A web request goes ahead of the jobs' and waits 20 s at most** for its clubs, and again for its players, then answers 503 with the time left. The server drops a connection idle for 60 s ([0015](0015-server-read-idle-reaper.md)).
- **A Cloudflare challenge pauses the client** and leaves the pace alone, since it says nothing about rate.

## What still holds

From the superseded records:

- **A gate admits requests one by one**, and holds one back, interruptibly, rather than failing it.
- **Each kind of failure has its own retries**: refusals and challenges, connection errors, and a gateway's 5xx ([0032](0032-a-streak-of-server-errors-is-an-outage.md)). Other 403s, 404 and other 5xx are never retried.
- **Stats are flushed as cumulative totals**, one `client_stats` row per session, every `stats-flush-interval-seconds` and at the end, and only when they changed: a write on every tick would keep a Neon compute awake (#420). So `completed_at` is the last write, not the session's end; rows from before #420 hold the end.
- **A 429 is recorded without its body**, a 1.3 MB page that differs every time.
- **`latency_*` times the HTTP exchange alone**, of requests that did not fail, since 2026-08-14 (#216). `active_ms` includes the cache write, because a slot is held across it.
- **A 304 passes through the redirect handler as it is**, which conditional requests need ([0007](0007-response-caching-in-postgres.md)).
- **`CCAS_CONTACT_EMAIL` is required**, for the `User-Agent`.

## Evidence

A model that reproduces the 29th (226 minutes against 225, 53 blocks against about 50, 566 requests lost against 536), and `PacerSimulation`, which runs the shipped `RequestPacer` and which `TestRequestPacer` keeps true. A full sweep is about 25,000 requests:

| Limit | Before | Now |
|---|---|---|
| None reached, or 500 a minute | 51 min | 51 min |
| 300 a minute, only the excess refused | 98 min, 274 refused | 87 min, 6 refused |
| 150 a minute, 60 s blocks | 226 min, 5,996 refused, 598 lost | 183 min, 25 refused, none lost |

One at a time earns its place where Chess.com allows 1 request in flight, or 2: half a sweep takes 82 minutes against 228 by pace alone, or 75 against 127. Of the cases tried, it costs time only where answers are also a second slower: 259 against 228 at 2.

The 30 minutes of the hold come from the same model. A longer hold wins while the limit stays put, a shorter one when it rises mid-sweep, and anything from 15 to 60 costs a few minutes either way.

## Alternatives

- **Tune the old constants.** Every variant tried made the 29th slower, 252 to 262 minutes.
- **Keep the ladder beside the pace.** The same times within a minute, with 11 more settings.
- **Drop to one request sooner.** At the second refusal it costs 10 minutes a sweep at 300 requests a minute, at the third 1 to 6 at 150 to 250, and prevents nothing.
- **Forget the pace at a restart.** Five blocks to learn it again, against two.
- **Follow `Retry-After`.** Whether Chess.com sends one was never recorded. The pause's log line now says.

## Consequences

- **Three cases go badly, none of them seen.** 50 requests per 10 s, the excess refused, takes 78 minutes for half a sweep, against 48 before: the first refusal comes too soon to measure. A limit under 60 a minute is never settled on, as the unmeasured pace stops at a second. One URL refused again and again slows everything, as pauses count in the minute measured: a sweep takes 105 minutes.
- Settling on a pace takes two or three refusals, since the first minute is measured at full speed.
- **`client_stats` changes meaning at #763**: `throttle_downs` and `throttled_ms` count pauses and their length, where they counted drops to one request and the time to recover. The figures by tier are in `client_stats_schema_1` and `client_config_schema_1` until the trial of this change ends.
- Refusals slow every job, as the limit is on the address they share. Two servers would each learn it alone (#111).
