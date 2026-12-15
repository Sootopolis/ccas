# A transaction limits its own idle time, to half the socket timeout

**Status:** Accepted, 2026-12-15 (#643).

## Context

`PostgresClient` retries a transaction whose connection fails with a connection-class error, rerunning it from the start on a new connection. The retry assumed the failed attempt's transaction was gone by then. After a connection drops without a reset, it is not: the server keeps the session, idle in its transaction and holding its locks, until something ends it.

On Neon that something is `idle_in_transaction_session_timeout`, 5 minutes by default, read on production on 2026-12-15 with no role or database override; `lock_timeout` was 0. The client gives up on a statement after `socketTimeoutSeconds`, 60 by default, and retries 3 times. So a retry that needs a row its predecessor locked waits on that predecessor for 60 seconds, gives up, and does it again, until all four attempts are spent, a minute before the server ends the orphan. On 2026-12-15 one Recruitment run stalled for 4 minutes this way, and lost the admin it was looking up.

Production reaches Neon through its pooler, PgBouncer in transaction mode, as far as we can tell: a server's open sockets had no matching backends on 2026-11-09. The pooler refuses startup parameters it does not track, and a session-level `SET` stays on whichever server connection ran it.

## Decision

**Each transaction limits its own idle time.** `withTransaction` and `transact` open with `SELECT set_config('idle_in_transaction_session_timeout', <ms>, true)`, which is `SET LOCAL`: it lasts as long as the transaction does, so a pooled server connection takes it to no other client.

**The limit is half the socket timeout:** 30 seconds by default. A transaction the client abandoned ends 30 seconds after its last statement; a client that hears nothing gives up 60 seconds after it sent its next one, so the orphan is gone before the retry starts. Deriving the limit keeps that order whatever `DB_SOCKET_TIMEOUT_SECONDS` is set to. A drop the client is told of at once retries sooner, and waits at most what is left of the 30 seconds, well within its own socket timeout. Without a socket timeout a silent drop is noticed only by TCP keepalive, long after the server's own limit has ended the orphan, so that limit stays.

A transaction ended this way fails with SQLState `25P03`, which is transient, so a live transaction that did sit idle that long, across a machine's sleep for instance, is rerun whole.

## Alternatives rejected

- **pgjdbc's `options` startup parameter** (`-c idle_in_transaction_session_timeout=…`): free at run time, but Neon's pooler refuses the connection ("unsupported startup parameter in options").
- **Hikari's `connectionInitSql`:** a session `SET` through the pooler lands on one server connection, and the next transaction may run on another.
- **`ALTER ROLE … IN DATABASE … SET`, by hand on each database:** free at run time and covers every path, but it lives outside the code, the test database would not have it, so no test proves it, and it also ends an interactive `psql` session as that role.
- **A key of its own**, with a boot check that it stays below the socket timeout: a second setting that nobody would tune, and a check to keep it in order.
- **`lock_timeout`.** Once an orphan cannot outlive the retry, what is left to wait on is live work: a write moving more than `NameLock.MaxNameKeys` names holds every name lock in its space until it commits, and a writer queued behind it waits. A `lock_timeout` shorter than that batch would fail the writer with `55P03`, which is not transient, where today it waits. How long those batches hold their locks is not measured; revisit with a measure.

## Consequences

- Each transaction `withTransaction` or `transact` opens makes one more round trip. One of them runs for every response fetched and cached (`ApiResponseCache.upsertRow`). A sweep spent 15 seconds of database time in 27 minutes when last measured (#288), so the cost should not show.
- A transaction that sits idle for 30 seconds is ended and rerun, where Neon would have waited 5 minutes. Nothing in a transaction should idle at all: a network round trip inside one is refused (#300).
- A drop while a statement is still running is not covered: the limit counts only idle time, so the retry waits for that statement to finish, and 30 seconds more. A `statement_timeout` would close it, at the cost of failing a slow statement that is legitimate; there is no measure yet of how slow those get.
- A retry can still run work its first attempt committed, when the reply to the commit is what was lost. That is #651.
