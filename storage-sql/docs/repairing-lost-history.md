# Repairing lost per-key history

Two earlier compaction implementations destroyed data that looks like it doesn't matter and
does. This is how to find out whether a cluster is affected, and how to fix it without the
fix being undone — which happened twice on a live cluster before the procedure below existed.

## What the damage is

Every key needs one surviving event at or below the compaction watermark: its **reconstruction
base**. That row is what answers "what did this object look like at revision R" for a key that
hasn't been written recently.

Both backends used to delete it:

| backend  | old behaviour                                        | fixed in  |
|----------|------------------------------------------------------|-----------|
| sqlstore | compacted by **age** — deleted everything older than the window | `32f4dae0` |
| pgstore  | compacted by **partition** — dropped whole revision ranges      | `130dc018` |

A key written once and then left alone loses its entire history while its object row stays
perfectly intact. **Nothing errors.** Reads, writes and watches-from-current all work. That is
what makes it dangerous: it accumulates silently, and both fixes stop it spreading without
undoing what's already gone.

Observed in the wild: 30138 of 30447 objects on a pgstore dev cluster; 753 of 6896 on an
sqlstore production cluster.

## Why it has to be repaired

A revision-pinned list has no row to serve for an affected key and **leaves it out**. No error,
just a short list. That is every paged list, because a continue token carries the revision its
first page was read at — so this reaches informers and controllers, and a garbage collector
acting on a short list is the failure worth avoiding.

Note the asymmetry, because the whole procedure turns on it: the damage is **harmless on a
pre-fix build**, which has no snapshot pagination and so never attempts an as-of read. It only
becomes dangerous the moment a build that reconstructs pinned state is running. Repair work
therefore belongs *inside the old-image window*.

## Check (read-only, safe on a live primary)

```sh
storage-repair-bases --sqlite-file /path/kas.db --dry-run
storage-repair-bases --pg-dsn "postgres://…/kube" --dry-run
```

or directly:

```sql
SELECT count(*) FROM objects o
WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.key = o.key);
```

**Run this as a pre-flight baseline before any storage-layer image swap, not as a
post-swap check.** Read-only, seconds, and it distinguishes pre-existing damage from damage
the new image caused — which is exactly the question you'll be asking if something looks wrong
afterwards. Skipping it once cost a rollback and a wrong diagnosis.

## First decide which procedure you need

**If the compaction in the RUNNING build already keeps per-key bases, just repair.** No flag,
no restart, no image swap. The fix landed per backend, not fleet-wide:

- sqlstore: `32f4dae0`
- pgstore: `130dc018`

Check whether the running build contains its backend's fix
(`git merge-base --is-ancestor <fix> <deployed-commit>`). If it does, the damage is historical
residue from an older build and a plain repair holds — worked example: an sqlstore production
cluster on `78a0d2ba` (which contains `32f4dae0`) went 753 → 0 with nothing but the repair, and
held through a real compaction cycle.

If the running build predates its fix, or you can't establish which build is running, use the
full procedure below. Either way, **verify empirically with the gate in step 4** — the source
read tells you what should happen, the gate tells you what did.

## The trap

The rebuilt bases sit **below the compaction watermark** — necessarily, since that is what made
them reclaimable. An apiserver still running a pre-fix compactor deletes them again at its next
interval. Measured: 30138 bases rebuilt at 14:11, all gone by 14:19.

So neither obvious ordering works:

- *repair, then swap* — the repair evaporates before the swap.
- *swap, then repair* — leaves a window where paged lists silently omit every unrepaired key.

## The full procedure (only when the running build's compaction is pre-fix)

Repair under the old image with **its compaction switched off**, then swap. No omission window,
and every risky step happens on the known-good image.

1. **Stop the old image compacting.** Add `--storage-sqlite-compaction-interval=0` (0 disables
   the maintenance loop on both backends — compaction *and* TTL sweeping) and restart.

   **Verify it actually applied**: `/proc/<pid>/cmdline` contains the flag *and* the container
   start time is new. Do not trust `readyz` — a never-interrupted apiserver answers it happily,
   and that is exactly how an args-only static-pod edit that never relaunched anything passed
   for a successful one twice on a live cluster. The perigeos side of this (which edit kinds
   relaunch, the adoption-backfill rule for new spec-hash baselines, force-recreate as
   escape hatch rather than plan) is written up in periapsis, `established/static-pod-changes.md`.

2. **Baseline**: `--dry-run`, note the count.

3. **Repair**: same command without `--dry-run`. Verify the count is 0.

4. **Gate**: wait ~2 compaction intervals and re-check `--dry-run` is *still* 0. This is the
   step that proves compaction is genuinely off rather than apparently off. Both failed
   attempts died here. A watermark that has ADVANCED while the count stayed 0 is the strong
   form of the result: it means compaction actually ran and kept the bases, rather than simply
   not having run yet.

5. **Swap** to the fixed image with the normal interval; drop the `0` flag and the
   force-recreate bump.

6. **Confirm** the count is still 0 after a few intervals, again looking for an advanced
   watermark rather than an unchanged one — selective reclaim should now hold the bases
   indefinitely.

TTL sweeping is off between 1 and 5, so Events won't expire during the window. Keep it short.

## What the repair does

For every object with zero events, it reinserts the base from the `objects` row — key, value,
and the object's **own** `mod_revision` — so the rebuilt history says the object last changed
when it actually did. pgstore re-creates any dropped partitions to hold them. Idempotent; only
ever touches keys that currently have zero events.

Writing the bases *above* the watermark instead, to put them out of a stale compactor's reach,
was considered and rejected: it would make the store claim objects changed at revisions they
did not. History that lies is worse than history that is missing — the missing case is
detectable, which is the only reason this was found at all.
