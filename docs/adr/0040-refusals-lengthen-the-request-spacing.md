# Refusals lengthen the time between requests

**Status:** Accepted, 2026-12-21 (#670); superseded 2026-12-30 by [0043](0043-a-refusal-measures-the-limit.md): what got through sets the spacing. Amends [0012](0012-gate-based-adaptive-throttle.md): the minimum delay adapts, and recovery drains to the current limit. Amends [0006](0006-pacing-ema-measures-the-http-exchange-only.md): pacing no longer waits for a sample. Amends [0039](0039-a-body-is-uploaded-once.md): a 429's body is not stored. Amended by #673: `min-request-delay-ms` is 120, from 75.

## Context

On 2026-12-20 a ClubData run took 53 minutes instead of about 31, with 13% of its requests refused by a 429. Three things went wrong.

**The ladder stopped.** Each step of [0012](0012-gate-based-adaptive-throttle.md)'s recovery waited until at most one request was in flight. That suits the first step, down to 1 permit, but above it a busy job rarely gets there. The client sat at 4 permits for about 13 minutes and at 8 for about 38, where a step takes 15 s.

**The ladder was not the lever.** Chess.com limits the rate of requests, not how many are in flight ([evidence](../chess-com-api.md#rate-limits-are-unpublished)). From 4 permits up, `min-request-delay-ms` sets the pace, so every such tier sends at about the same rate, and on the 20th that was above the limit. 0012 meant the delay to grow as permits shrink, but the fixed minimum hid it.

**Each refusal was expensive.** The page behind a 429 is 1.3 MB and differs every time, so content addressing shares none of it. 3,082 of them took 4.1 of the 4.6 GB in R2, and each upload held a permit for about a second.

## Decision

**A verdict of too many refusals lengthens the time between requests.** Each time the failure rate passes `failure-threshold`, whether that throttles down or steps recovery back, the spacing grows by a quarter, up to four times `min-request-delay-ms`. The part above the minimum halves every 7.5 minutes. `RequestSpacing` works that out when it is read, so no timer or fiber has to run for it to shrink. It applies from the first request, not from the first success as the minimum did, or a client restarted into a block would never slow down. A Cloudflare challenge leaves it alone, as it says nothing about rate. The ladder stays as it was, for challenges and for sudden storms.

**Recovery waits for the current limit, not for one request.** The gate admits no new request above the limit, so the wait always ends.

**`failure-threshold` is 0.1, from 0.2.** At 0.2, the 13% of the 20th counted as healthy. At 0.05, a single stray 429 in the smallest sample (15) would throttle.

**`min-request-delay-ms` is 120, from 75 (#673, 2026-12-25).** Raising it was turned down below because it would slow every healthy run, but at 75 runs were no longer healthy: Chess.com refused 3,082 of 34,172 requests from 18 to 21 December. At 120 it refused none of 97,331 from 22 to 25 December. Scheduled ClubData runs took 51 to 60 minutes at 120, against 53 with refusals at 75, so this buys no speed: it spares the refusals. The lengthening stays, for a limit that drops again.

**A 429 is recorded without its body.** The row keeps the URL, the time and the status.

## Evidence

A simulation of the gate, ladder and retries, against a limit of 8.2 requests a second. It reproduces the 20th: one tier for over 40 minutes, 15% refused, 8.3 a second. Ranges cover two models of the limit, a token bucket and a sliding window.

| 45 minutes of ClubData-like load | Refused | Refusals | A full ClubData run |
|---|---|---|---|
| Before | 15–16% | 3,900–4,200 | 48–50 min |
| Ladder and threshold only | 14–19% | 3,500–5,100 | 48–51 min |
| With the spacing | 0.2–1.4% | 40–280 | 48–54 min |
| No limit reached, any of these | 0% | 0 | 30 min |

The constants come from that model, built on one long run, so they are a starting point. They are constants, not settings, because a setting would need a column in `client_config`, and nothing yet says an operator should tune them.

## Alternatives

- **Repair the ladder and lower the threshold, only.** The ladder moves again, but between tiers that are all too fast (second row).
- **Raise `min-request-delay-ms` for good.** At 125 ms nothing was refused in the model, but every healthy run would take 50 minutes instead of 30. Done since, at 120 (#673, above).
- **Scale the minimum delay with the tier.** Few refusals, but the ladder climbs back to full speed every couple of minutes and is thrown to 1 permit again, costing 20–37% of the throughput.
- **Halve the extra every 15 minutes.** About as many refusals, but a passing block costs more. With a 5-minute one, the 45 minutes averaged 6.5 requests a second, against 8.0 for the 7.5 minutes chosen and 11.2 before this change.
- **Store one shared page for every 429,** as for challenges. A failure's body is uploaded every time ([0039](0039-a-body-is-uploaded-once.md)), so a storm would exceed R2's one write a second per key.

## Consequences

- After a short total block the client stays slow for a while: about 30% fewer requests than before over the 45 minutes above.
- The spacing is the whole client's, so one job's refusals slow every job. The limit is probably per address, so they share it anyway.
- Recovery judges a tier on however few requests it saw, and refusals still in flight at a throttle-down count against the next tier. Both can add a step. Correcting them changed almost nothing in the simulation, so they stay. It models a busy client, though: on a quiet one, a single 429 among nine requests or fewer steps the ladder back.
- The spacing is lost at a restart, which starts at full speed and learns again.
- The three constants have been tried on only one real run that drew refusals, at 80 ms (1.5% refused). At 120 nothing is refused, so nothing tests them (#673). If Chess.com allows more again, nothing will show that either, and runs stay slower than they need be until someone lowers the setting.
- A `min-request-delay-ms` of 0 turns the spacing off along with the minimum.
- `client_stats` does not record the spacing. The rate-limit log lines state it, and `ema_delay_ms` includes its effect.
- If the page behind a 429 changes, nothing stored will show it.
