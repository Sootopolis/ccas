# A streak of server errors across URLs is an outage; one failing URL is not

**Status:** Accepted, 2026-12-07 (#579). Amended by #584: the outage's type is renamed, and it reaches the apps as a defect ([0034](0034-an-outage-stops-a-run-outside-the-error-channel.md)).

## Context

A 5xx failed its request at once: the client retried only 429, the Cloudflare challenge 403 and connection errors. Each app then treated it as one bad item. MatchRef skipped the player or club as `ApiError` for 3 days, and ClubData counted the club as failed. The network-outage handling (#119), which stops a run rather than marking every item it reaches, fired only on connection errors, so a Chess.com that answered 5xx to everything would have had every item a run reached marked.

Production shows two kinds of 5xx (`api_fetch_failure`, which keeps 30 days):

- **Brief:** on 2026-11-06 a 502 hit 17 different club profiles in 9 s, during the daily ClubData sweep, and all 17 counted as failed.
- **Stuck:** from 2026-11-09 to 2026-12-07, 36 500s fell on just 4 URLs, each failing for weeks while the rest of Chess.com answered. No 5-minute span held more than 2 of them.

Both samples come from the endpoints our jobs fetch, on one shared server client.

## Decision

**Retry a gateway's 5xx, not 500.** A fourth schedule beside the other three, jittered exponential, set by `server-error-retry-base-seconds` and `max-server-error-retries` (about 30 s with the defaults, against a blip of at least 8 s), retries 502, 503 and 504, and Cloudflare's 520 to 524, which say the same of the gateway in front of Chess.com and have not been seen. A 500 is not retried, because every 500 on record came from a stuck URL, nor is any other 5xx. A 5xx still counts as a success for the throttle ([0012](0012-gate-based-adaptive-throttle.md)): slowing down does not fix a server error.

**Five different URLs ending in a 5xx, with no answer from Chess.com between them, are an outage.** `ServerErrorStreak` holds the URLs whose requests ended in a 5xx after any retries. A response below 500 empties it, except a 429 or a Cloudflare challenge, which can come from in front of Chess.com and so say nothing of its servers; like a connection error, they leave it as it is. A streak whose last failure is more than 5 minutes old starts again, since an outage fails a request at least once per retry budget: without that, an outage's URLs would wait in the shared streak until the next job, whose first stuck 500 would stop it. The request that brings it to five ends with `ChessComUnavailableException` instead of its `HttpStatusException`, which stops the run. One URL failing again and again stays a streak of one, an ordinary per-item failure. The threshold is a constant, not a setting: it classifies, like `HttpStatusException.classify`, rather than tuning the throttle.

**The outage reuses the network outage's type**, now `ChessComUnavailableException`, with a message of its own ("Chess.com is failing: …"). The apps stop on it as they do on the network's, which [0034](0034-an-outage-stops-a-run-outside-the-error-channel.md) makes structural rather than a guard at each site.

## Alternatives rejected

- **N different URLs within a time window**, as #579 first proposed. A path fetching one request at a time spends about 30 s on each failure's retries, so only two land in a 60 s window, and the job records per-item failures for as long as the outage lasts. It also needs a rate tuned, failures per window. Requiring no answer between failures needs none, only a bound on staleness far longer than any retry budget, and stuck URLs never come close: each is surrounded by hundreds of answers.
- **A 502 / 503 / 504 that survives its retries is an outage by itself**, as a connection error is. One endpoint that kept timing out at the gateway would then stop every run that reached it.
- **Sharing the connection-retry settings** (1 s base, 3 retries, about 7 s) would have spared `client_config` two columns. But 7 s is shorter than the 11-06 blip, so a blip like that would become an outage and stop the run.

## Consequences

- **A blip shorter than the retries costs nothing; anything longer stops the run.** A stopped scheduled job waits a whole interval, since `last_run_at` moves when it is submitted, so the retry budget has to outlast the blips we see.
- **The first four URLs of an outage still fail as single items**, in whichever jobs reached them: the items on four URLs, more than four if several items share one, against every item the runs would otherwise reach.
- **The streak is shared by every job the server runs**, since they share one client, so an outage stops all of them. An answer to any of them ends the streak.
- **A partial outage may never complete a streak.** If some requests are still answered, each answer empties it, and the requests that fail do so one by one, after their retries. The retries are what protect those items.
- **An answer from the cache is no answer.** A fresh cache hit never reaches Chess.com, so it leaves the streak as it is. A run served mostly from the cache sends little but its failures over the network, and five stuck URLs, each within 5 minutes of the last, would stop it. Production had 4 stuck URLs in 30 days.
- **An endpoint answering 503 for hours costs every item its retries**, about 30 s each, while answers elsewhere keep the streak short.
- **The retry budgets multiply.** The server-error schedule is the outermost of four nested `retry`s, so each of its retries runs the 429, Cloudflare and connection schedules afresh. About 30 s holds for a run of gateway errors alone; one URL alternating 502 and 429 can hold its fiber for minutes.
- **Each retried attempt still writes its `api_fetch_failure` row**, so a blip the retries absorbed stays on record.
- `client_config` gained `server_error_retry_base_secs` and `max_server_error_retries`. Rows from before read 0 retries, which is what those sessions did.
