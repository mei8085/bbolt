
<hr>

## v1.6.0(TBD)

### BoltDB
- [Add support for `sparc64` arch](https://github.com/etcd-io/bbolt/pull/1292)
- [Add protection into MoveBucket to prevent cyclic move](https://github.com/etcd-io/bbolt/pull/1283)
- [Prevent Bucket from being copied by value](https://github.com/etcd-io/bbolt/pull/1300)
- [Disallow calling `Check` in a writable transaction](https://github.com/etcd-io/bbolt/pull/1362).
  **Behavior change:** `Tx.Check()` now returns `errors.ErrTxWritable` when called in a
  writable transaction (e.g. inside `db.Update`), because the result was unreliable:
  changes which haven't been committed yet aren't checked. Call it in a read-only
  transaction instead (e.g. `db.View`), and don't run writable transactions at the
  same time.
- [Refactor `Check` to ensure it traverses all pages in a single pass](https://github.com/etcd-io/bbolt/pull/1354)
- Add `DB.AnalyzeReadGenerations()`: a non-blocking, read-only report of how each active read
  generation affects pending page reclamation. For every generation it reports the pages it pins
  exclusively, the pages it pins together with other generations, and how many pages the next write
  transaction reclaims once that generation ends. It never mutates freelist state and returns
  `errors.ErrFreelistBusy` instead of blocking a committing writer.

### CMD
- Add the `bbolt generations` command, which prints the per-read-generation page reclamation report
  of `DB.AnalyzeReadGenerations()`.

<hr>
