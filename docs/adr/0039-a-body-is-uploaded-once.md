# A body is uploaded once, and its object lives as long as a pointer names it

**Status:** Accepted, 2026-12-20 (#664). Amended by [0040](0040-refusals-lengthen-the-request-spacing.md) (#670): a 429 stores no body. Amends [0008](0008-body-store-outside-postgres.md): a `put` is no longer repeated. Amends [0009](0009-bound-every-body-store-operation.md): leaked objects are collected by a sweep, not by an age rule on the bucket.

## Context

R2 allows one write per second to any single object key, and answers a faster one with `429 TooManyRequests` (error 10058, "Reduce your concurrent request rate for the same object"). The cache uploaded a body on every 200, stored or not, because a content-addressed `put` is idempotent and was taken to be free. It is not free when one body backs thousands of URLs: on 2026-12-19, one hash (the empty club-matches response) backed 30,517 of 65,309 `api_response_cache` rows. A club-resolution run sent several uploads a second to that one key. R2's analytics showed 171 `PutObject` 429s in the 30 days to 2026-12-19, 109 of them on 2026-12-18. Each was a write the SDK gave up on after 3 attempts:
- the URL went uncached, so the next run paid a full GET;
- a byte-identical response counted as `Changed`;
- `HealthLogging` announced an R2 outage that wasn't one.

In August, one key had taken 4,022 puts at up to 8/s without a single 429 ([0009](0009-bound-every-body-store-operation.md), #222), so R2 appears to have started enforcing the limit since.

Re-uploading had one real job: keeping in-use objects young under the bucket rule `expire-bodies-180d`, which deletes everything under `bodies/` 180 days after its last upload. That rule was itself a workaround. It collects objects no pointer row names, and [0009](0009-bound-every-body-store-operation.md) chose it because S3 cannot see the pointer table. Its costs:
- it deletes objects still in use;
- it loses the evidence behind `api_fetch_failure` rows, which nothing can refetch;
- it needed an argued margin.

When this was decided, the bucket held 37,408 objects against 34,260 pointer rows: about 3,150 leaked objects that only that rule would ever collect.

## Decision

**A body a pointer row names is not uploaded again.** `ApiResponseBody.putBody` asks Postgres first (`BodyUpload.IfUnstored`), on `api_response_body`'s unique index. Put-then-insert ([0008](0008-body-store-outside-postgres.md)) means a committed pointer had its object behind it when it committed. A skipped upload never reaches the store, so it neither trips nor clears `HealthLogging`'s flag. During an R2 outage, bodies already stored keep being cached.

**A failure's body is still uploaded every time.** `ApiFetchFailure.insert` uploads with `BodyUpload.Always`, as before #664. Nothing reads a failure's body through the cache, so nothing would repair a missing object. A recurring body, such as Cloudflare's challenge page, would then go without its object for every later failure. Failures are rare, so the per-key limit seldom bites there, and a 429 from R2 costs only that row's evidence. The exception is Chess.com's own 429, which comes in thousands and is stored without its body ([0040](0040-refusals-lengthen-the-request-spacing.md)).

**A read that finds the object missing uploads it again.** Once a pointer can outlive its object, the `NotStored` repair in `ChessComClient.loadAndDecode` refetches with `CacheWrites.Rewrite`, which uploads unconditionally (`BodyUpload.Always`). Without it, the pointer would name nothing for good, and every URL sharing the body would refetch on every read.

**Objects are collected by reference, by a sweep.** `ApiResponseBody.sweepUnreferencedObjects` runs last in each daily retention pass, a page of up to 1000 at a time:
1. List the page (`BodyStore.listPage`).
2. Keep the objects last modified more than a day ago whose keys are hashes; anything else under the prefix was not written by `put`.
3. Ask Postgres which of their hashes no pointer row names.
4. Delete those.

It is the only way an object leaves the store: the row sweeps delete pointer rows and leave their objects to it. The day's grace covers an upload that has landed and whose pointer hasn't committed yet, a gap of the write deadline plus one transaction. The age rule is retired: the operator deletes `expire-bodies-180d` once the sweep has run. R2's multipart-abort rule stays.

**A store has one owner, and only its owner sweeps it.** The sweep deletes what *its* database doesn't name, so it is only sound on a store that serves one database. Two setups break that:
- every local database defaults to one fs root;
- a rehearsal server started with the production environment and a restored dump's `DATABASE_URL` points at the production bucket.

Before deleting anything, the sweep reads the store's owner marker:
- **Unmarked store:** the first sweep claims it.
- **Marker names another database:** the sweep is skipped, with a WARN.

The marker is `owner` at the bucket root, or in the fs root, outside every listed key. Its value is the cluster's `system_identifier`, `current_database()` and, on Neon, the `neon.timeline_id` setting. A dump restored elsewhere does not carry the `system_identifier`, and a Neon branch, which shares its parent's history and so most likely its `system_identifier`, has a timeline of its own. So once production has claimed its bucket, a rehearsal on either never sweeps it. Until then the first claim wins, so production's first pass on a build with the sweep must be the first sweep to see the production bucket: its log names the database it claimed for. The marker is a fact stored with the data rather than a per-process setting, so any number of servers on one database agree on it without configuration (#220).

## Alternatives

- **Re-upload at most once a minute per hash, in-process.** Concurrent uploads of a hash would share one, and a hash uploaded within the minute would be skipped. It stops the 429s while keeping the age rule fed. It was set aside because the re-upload it rations has no purpose of its own, and the age rule keeps its costs.
- **Write once and keep the age rule.** Every in-use body would expire 180 days after its *first* upload. A cache body heals with one refetch, but a failure row sharing an old body loses its evidence, which was the very case [0009](0009-bound-every-body-store-operation.md) sized the margin for.
- **`HEAD` before `PUT`.** That is an R2 round trip on every 200, and most bodies are unique (33,825 distinct of 65,309 rows). It still races on a brand-new body.
- **Treat the per-key 429 as success.** The bytes are identical by construction. But only the message text tells it apart from R2's account-bandwidth 429, and the uploads still go out.
- **An opt-in setting instead of an owner marker.** It is per-process configuration that a fleet must keep consistent. And a rehearsal server given the production env file would sweep production's bucket against its dump.
- **An owner id stored in the database.** A move to a new host would then need no step, but a dump carries the id along, so a rehearsal would sweep production's bucket again. A move and a copy look alike from the data, so one of them has to cost something. The move is rare and deliberate; the rehearsal is frequent and casual.

## Consequences

- **Moving production to a new cluster by dump and restore stops the sweep.** Each pass logs the skip until the operator deletes the `owner` marker, and the next pass claims the store for the new database. Nothing is deleted meanwhile; leaked objects only wait. A promoted replica keeps the `system_identifier` and needs nothing. Whether a Neon point-in-time restore keeps the timeline is unverified; if it does not, the sweep skips until the marker is deleted, as after a move. Every local database shares one default fs root, so a local server on a throwaway database is pointed at a store of its own (`/run-local`).
- **Sweep vs fetch race.** The sweep can delete an object that a pointer row names a moment later, in two ways:
  - a fetch uploads an old pointer-less body between the sweep's pointer check and its delete;
  - a fetch skips the upload because a pointer exists, the row sweep then deletes that orphaned pointer, the object sweep deletes the object, and the fetch's transaction inserts the pointer again.

  For a cache row, the next read gets `NotStored` and re-uploads, at the cost of one extra refetch. A failure row has no such repair: its evidence is gone until the same body fails again. The window runs from the pointer check to the delete, which is milliseconds for most objects but can be seconds for one late in a page of many deletes.
- **Two fibers, one brand-new body.** Both see no pointer and both upload, so one can still get a 429, leaving one URL uncached and one misleading WARN. That can only happen in a body's first second, because once the pointer commits nothing uploads it again.
- **Two first sweeps of an unmarked store** from two databases at once both claim it. Each reads the marker back, so the earlier one usually sees the later claim and skips, but both sweep if their claims and reads interleave. That would take two servers on different databases starting on one fresh store in the same moment.
- **Cost.** One indexed Postgres read per 200. Per pass, one list call and one Postgres query per 1000 objects (about 38 at today's size), plus a delete per collected object.
