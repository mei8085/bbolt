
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
- Add resumable compaction via `CompactResume` and the `bbolt compact --resume` flag. An interrupted compaction can now continue from the same source snapshot: progress is persisted in the destination, committed segments are not rewritten, only the last unfinished transaction segment is replayed, and resume is rejected (with the data already copied preserved) when the source database version has changed.

<hr>
