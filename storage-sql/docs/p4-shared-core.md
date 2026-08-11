# P4 — extract the shared sqlstore ↔ pgstore core

Design §6. Both `sqlstore` (SQLite) and `pgstore` (Postgres) implement
`k8s.io/apiserver/pkg/storage.Interface` over the **same logical model** — an
append-only `events` log assigning monotonic revisions + an `objects` table of current
state — and duplicate a large amount of dialect-independent logic. P4 extracts that into
`internal/storecore`, leaving each backend only its SQL dialect + driver specifics.

**Governing constraint:** both backends are deployed and conformance-green (sqlstore ran
single-node CPs; pgstore backs the live engix99 HA CP). So P4 is done **incrementally,
keeping BOTH green on the upstream conformance suite at every step** — never a big-bang
rewrite. The design's own caution: "avoid premature abstraction; extract once the PG
specifics are proven."

## Step 1 — DONE: pure, driver-independent helpers

`internal/storecore/storecore.go`, used by both backends via thin forwarders (call sites
unchanged):

- `Decode(codec, versioner, data, rev, out)` — read-decode + RV stamp.
- `LeaseExpiresAt(ttl)`, `NewObjectLike(example)`, `NewListItem(listItems)` — pure helpers.
- `CheckCompacted(requestedRev, compactRev)` — the ResourceExpired-vs-watermark logic
  (each backend reads `compactRev` via its own SQL, then calls this).
- `ObjState` — the shared conditional-op state type (obj/data/rev), for Step 3.

These were byte-identical across the two backends; extracting them is zero-risk and
establishes the package + the forwarder pattern. Both suites green.

## The driver interface (the boundary for the remaining steps)

The shared core orchestrates over a small per-backend driver. The pieces that genuinely
differ — and therefore stay behind the interface — are: SQL dialect (`?` vs `$N`,
`COLLATE "C"`, `OVERRIDING SYSTEM VALUE`, RANGE partitioning), the write mechanism
(sqlstore's optimistic single-write-connection batcher vs pgstore's `writeMu` + pgx txn),
the watch **source** (sqlstore polling vs pgstore logical decoding), and the compaction
**mechanism** (chunked-DELETE-keep-base vs `DROP PARTITION`). Proposed methods:

```
type Driver interface {
    ReadRow(ctx, key) (*Row, error)                       // objects current state
    ReadEventAt(ctx, key, atRev) (*Row, error)            // events snapshot at a rev
    RangeObjects(ctx, prefix, startKey, recursive, limit) // paged list scan
    ApplyWrite(ctx, WriteRequest) (newRev uint64, error)  // CAS write → events + objects
    CurrentRevision(ctx) (uint64, error)
    CompactRevision(ctx) (uint64, error)
    SetCompactRevision(ctx, rev) error
    Compact(ctx, watermark) error                         // backend-specific reclaim
    SweepExpired(ctx) error                               // lease sweep via ApplyWrite
    WatchStream(...)                                       // the live event source
}
```

## Remaining steps (each: extract → both backends adopt → both conformance suites green)

- **Step 2 — read orchestration.** `Get`, `GetList` (continue-token / remaining-count /
  `checkNotCompacted` wiring / `getListExactAt`), `validateMinimumResourceVersion`. The
  logic is shared; `ReadRow`/`ReadEventAt`/`RangeObjects`/`CurrentRevision` come from the
  driver. This is the largest single dedup and the P3 replica-routing (`readerFor`) lives
  in the pg driver.
- **Step 3 — CAS write orchestration.** The `Create`/`Delete`/`GuaranteedUpdate` retry
  loop over `objState` + `ApplyWrite` (the read-first-CAS-then-retry shape). The two
  write engines differ enough (optimistic-burn-revision vs serialized-no-burn) that
  `ApplyWrite`'s CONTRACT must be pinned first — do this step last / carefully.
- **Step 4 — maintenance — DONE, but deliberately NARROW.** Only the compaction *policy*
  (`storecore.NextCompactionWatermark`: given oldMax/maxRev/storedC → the watermark to
  advance to, or "skip") is shared — that decision must never drift between backends. The
  maintenance LOOPS themselves are NOT shared, because they genuinely diverge (design's
  "don't force-fit"): sqlstore has an adaptive `maybeMaintain` skip loop, `incrementalVacuum`
  (auto_vacuum), and an event/observability `emit`; pgstore has a plain tick, `DROP PARTITION`
  compaction, and leans on Postgres autovacuum. The compaction *mechanism* (chunked
  DELETE-keeping-each-key's-base vs DROP PARTITION) and the lease sweep's delete path also
  differ. Forcing these behind one interface would add ceremony without real sharing.
- **Watch: NOT fully shared.** The fan-out plumbing (buffered per-watcher subs, overflow
  → relist) could be shared, but the SOURCE differs fundamentally (poll vs logical
  decoding) and pgstore's reconnect/failover-slot handling is pg-only. Share the fan-out
  only if it's a clean win; keep the sources separate.

Only proceed to a step once the previous one is green on both suites. Do not abstract the
watch source or the write engine to force-fit a single shape — the differences are real.
