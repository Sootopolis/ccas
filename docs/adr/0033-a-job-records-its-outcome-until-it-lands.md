# A job records its outcome until it lands; a cancel stops only the work

**Status:** Accepted, 2026-12-08 (#580). Amended by #745 (accepts the risk in #596).

## Context

A job wrote its outcome to `job_run` once. If that write failed, the error was logged and the row stayed `Running`, so every later submit of the same kind and club was refused as "already running" until a restart recorded the job as `Failed` / "Service restarted", even when it had completed. A scheduled run of it was skipped too, logged only at debug level. An operator's cancel had the same gap: the job's interrupt handler wrote `Cancelled` once.

It has not been seen. The write already outlasts a short outage: `PostgresClient` retries connection errors, and Hikari waits up to its `connectionTimeout` for a connection. So it takes a database outage longer than that, just as a job ends, or an error that is not a connection error. The server runs on a laptop that restarts often, and each restart clears a stuck row; once it is hosted (#60), a stuck row would last much longer.

## Decision

**The job retries its outcome until it lands.** The waits back off to a cap (`JobRunner.OutcomeRetry`), with no limit on attempts, and each failure is logged to the job's log. Every error is retried, not only a connection error: an outage shows up under several SQLSTATEs and Hikari's own timeout, so sorting them is guesswork. The job keeps its slot while it retries; in an outage no submit could succeed anyway. An error the database would refuse on every attempt holds the slot until a restart, as a lost write did before, with its warnings now saying why; the one such error a job's own text could cause, a NUL byte in its message, is stripped first. A shutdown still ends the retry. `completed_at` is when the work ended, not when the outcome landed.

**The outcome is saved beside the job's log before it is recorded**, as `<job-id>.outcome`, written atomically and synced to disk, then removed once the outcome lands. A boot records each saved outcome before `markOrphansAsFailed` runs, so a job that finished while the database refused it is recorded as it ended, not as "Service restarted". `recordOutcome` changes only a `Running` row, so a saved outcome whose write had in fact landed changes nothing. The file is written before the first attempt rather than after its failure, since a shutdown can interrupt that attempt, which then fails with no error to react to.

**A cancel stops only the job's work.** The work runs on a child fiber. A cancel completes a per-job signal; the job interrupts its work, waits for it to unwind, and records `Cancelled` through the same retry. A cancel that arrives once the work has ended changes nothing, so it can no longer replace `Completed` with `Cancelled`. A shutdown interrupts the job, which interrupts its work before its log closes, and records nothing.

**Work that stops on nothing but an interruption, with no cancel asked for, is recorded `Failed`**, "Interrupted from within the job". It interrupted itself, say by joining an interrupted fiber, and left `Running` the row would hold its kind and club as a lost write does.

## Alternatives rejected

- **A background recorder**, a fiber outside the job that retries outcomes the job could not write. The job would end, and its follower exit, while the row still said `Running`, and the job's slot would be held with nothing in the job's log to say why.
- **The next submit releases a `Running` row no live job owns.** It works only while one server owns every job (#220), and a submit between another's commit and its registration would see that job as orphaned.
- **Saving the outcome to the body store** (`fs` or `s3`). The store is a cache allowed to lose objects ([0008](0008-body-store-outside-postgres.md)), the bucket is reached over the network and so fails along with the database, and it would make `ccas.utils.client` carry job state. Its one advantage, surviving a host with no lasting disk, waits on #60.
- **Retrying without saving.** A shutdown during an outage would still record a finished job as "Service restarted".
- **Giving up after some minutes.** That recreates the stuck row.

## Consequences

- **Saved outcomes are per machine**, like the logs beside them ([0024](0024-one-directory-per-machine.md)). A boot elsewhere, or on a host whose disk does not last, finds none, and the row falls to "Service restarted" as before.
- **A saved outcome the boot cannot read or record is left in place** and named in a warning; its row falls to "Service restarted". One whose job the boot's database lacks is left too, without a warning, since servers on one machine share the log directory by default and it may be another's, whose boot will record it. The log sweep matches only `*.log`, so it never removes one: a file whose row was deleted stays until removed by hand.
- **A boot on a copy of another server's database can take that server's saved outcome.** On a restored dump or a Neon branch, the job is found in the copy, so the outcome is recorded there and the file removed. If the other server then stops before its own write lands, its row falls to "Service restarted". Accepted (#596): it takes a shared log directory, a copy of the database and an outage at once, and a `JOB_LOGS_DIR` of its own avoids it.
- **A follower stays attached while the outcome is retried**, and sees the retry warnings in the log. A log now ends with the job still `Running` only on a shutdown.
- **Every job writes and removes a small file** in the log directory. If it cannot, the job logs a warning and records its outcome without one.
