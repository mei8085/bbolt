package bbolt

import (
	"encoding/binary"
	"fmt"

	berrors "go.etcd.io/bbolt/errors"
)

// compactProgressBucket is the reserved, top-level bucket used to persist the
// progress of a resumable compaction inside the destination database. It is
// created when the compaction starts, updated atomically together with every
// committed transaction segment and removed once the compaction finishes.
//
// The name starts with an underscore and includes a package-specific suffix to
// make a collision with user data extremely unlikely.
var compactProgressBucket = []byte("_bbolt_resumable_compact_progress")

// Keys stored inside compactProgressBucket.
var (
	compactKeySrcTxid = []byte("src-txid")
	compactKeyCopied  = []byte("copied-events")
)

// compactResumeEventHook, when non-nil, is invoked for every walk event that
// CompactResume actually copies into the destination (events skipped because
// they already belong to a committed segment are not reported). It is intended
// for tests to deterministically interrupt a compaction mid-segment. The hook
// is always nil in production.
var compactResumeEventHook func(keys [][]byte, k, v []byte, seq uint64, eventCount int) error

// Compact will create a copy of the source DB and in the destination DB. This may
// reclaim space that the source database no longer has use for. txMaxSize can be
// used to limit the transactions size of this process and may trigger intermittent
// commits. A value of zero will ignore transaction sizes.
//
// Compact always starts from scratch: the destination database is expected to
// be empty. Use CompactResume to create a compacted copy that can be resumed
// after an interruption.
// TODO: merge with: https://github.com/etcd-io/etcd/blob/b7f0f52a16dbf83f18ca1d803f7892d750366a94/mvcc/backend/backend.go#L349
func Compact(dst, src *DB, txMaxSize int64) error {
	// commit regularly, or we'll run out of memory for large datasets if using one transaction.
	var size int64
	tx, err := dst.Begin(true)
	if err != nil {
		return err
	}
	defer func() {
		if tempErr := tx.Rollback(); tempErr != nil {
			err = tempErr
		}
	}()

	if err := walk(src, func(keys [][]byte, k, v []byte, seq uint64) error {
		// On each key/value, check if we have exceeded tx size.
		sz := int64(len(k) + len(v))
		if size+sz > txMaxSize && txMaxSize != 0 {
			// Commit previous transaction.
			if err := tx.Commit(); err != nil {
				return err
			}

			// Start new transaction.
			tx, err = dst.Begin(true)
			if err != nil {
				return err
			}
			size = 0
		}
		size += sz

		// Create bucket on the root transaction if this is the first level.
		nk := len(keys)
		if nk == 0 {
			bkt, err := tx.CreateBucket(k)
			if err != nil {
				return err
			}
			if err := bkt.SetSequence(seq); err != nil {
				return err
			}
			return nil
		}

		// Create buckets on subsequent levels, if necessary.
		b := tx.Bucket(keys[0])
		if nk > 1 {
			for _, k := range keys[1:] {
				b = b.Bucket(k)
			}
		}

		// Fill the entire page for best compaction.
		b.FillPercent = 1.0

		// If there is no value then this is a bucket call.
		if v == nil {
			bkt, err := b.CreateBucket(k)
			if err != nil {
				return err
			}
			if err := bkt.SetSequence(seq); err != nil {
				return err
			}
			return nil
		}

		// Otherwise treat it as a key/value pair.
		return b.Put(k, v)
	}); err != nil {
		return err
	}
	err = tx.Commit()

	return err
}

// CompactResume creates a compacted copy of src in dst, like Compact, but the
// copy is resumable: if the process is interrupted, calling CompactResume again
// on the same databases continues from the same source snapshot instead of
// failing on the buckets already present in dst.
//
// Resumability is achieved by persisting compaction progress in a reserved
// top-level bucket inside dst. Progress is updated atomically in the same
// destination transaction that copies each transaction segment, so a crash can
// only lose the last, not yet committed segment. Already committed segments are
// never rewritten: on resume only the last unfinished transaction segment is
// replayed, and all its operations are idempotent.
//
// The resumed compaction is only allowed to continue while src is still at the
// snapshot (transaction id) recorded when the compaction started. If src has
// been modified in the meantime, ErrCompactSourceVersionChanged is returned and
// the data already copied into dst is preserved.
//
// On successful completion the progress bucket is removed, so dst ends up with
// exactly the same keys, values, nested bucket structure and bucket sequences as
// the source snapshot. txMaxSize limits the size of each destination
// transaction; a value of zero disables the limit.
func CompactResume(dst, src *DB, txMaxSize int64) (err error) {
	// Hold a read transaction on src for the whole compaction so the source
	// snapshot cannot change underneath the walk, and so its transaction id is
	// the exact version every copied segment belongs to.
	srcTx, err := src.Begin(false)
	if err != nil {
		return err
	}
	defer srcTx.Rollback()

	snapshotTxid := srcTx.ID()

	// Read any progress left behind by a previous, interrupted run. This must
	// happen before any destination write transaction is opened so that, on a
	// source version mismatch, the destination is never touched.
	marker, err := readCompactProgress(dst)
	if err != nil {
		return err
	}
	if marker != nil && marker.srcTxid != snapshotTxid {
		return berrors.ErrCompactSourceVersionChanged
	}

	// A fresh resumable compaction can only start on an empty destination. If
	// the destination already holds data but no progress marker, it cannot have
	// been produced by this compaction, so merging into it could never yield a
	// copy identical to the source. A destination carrying a valid marker is the
	// legitimate resume case and continues below.
	if marker == nil && !dstIsEmpty(dst) {
		return berrors.ErrCompactDestinationNotEmpty
	}

	// The reserved progress bucket name must not collide with a real
	// top-level bucket in the source, otherwise the destination could not end
	// up identical to the source.
	if err := checkReservedBucketAbsent(srcTx); err != nil {
		return err
	}

	// Number of walk events already durably copied in committed segments. On a
	// fresh start this is zero.
	copied := 0
	if marker != nil {
		copied = marker.copiedEvents
	}

	// Index of the current walk event within the whole source snapshot.
	eventIndex := 0

	// commit regularly, or we'll run out of memory for large datasets if using one transaction.
	var size int64
	tx, err := dst.Begin(true)
	if err != nil {
		return err
	}
	defer func() {
		if tx.db != nil {
			if tempErr := tx.Rollback(); tempErr != nil && err == nil {
				err = tempErr
			}
		}
	}()

	walkErr := walkTx(srcTx, func(keys [][]byte, k, v []byte, seq uint64) error {
		idx := eventIndex
		eventIndex++

		// Events belonging to already committed segments are skipped: they are
		// durably present in dst and must not be rewritten.
		if idx < copied {
			return nil
		}

		// gofail: var compactResumeAfterEvent string
		// return fmt.Errorf(compactResumeAfterEvent)

		// On each key/value, check if we have exceeded tx size.
		sz := int64(len(k) + len(v))
		if size+sz > txMaxSize && txMaxSize != 0 && size > 0 {
			// Persist the progress marker in the same transaction as the
			// segment data, then commit the segment atomically.
			if err := writeCompactProgress(tx, snapshotTxid, idx); err != nil {
				return err
			}
			if err := tx.Commit(); err != nil {
				return err
			}

			// gofail: var compactResumeAfterCommit string
			// return fmt.Errorf(compactResumeAfterCommit)

			// Start new transaction.
			tx, err = dst.Begin(true)
			if err != nil {
				return err
			}
			size = 0
			// Everything up to idx is now durably copied.
			copied = idx
		}
		size += sz

		if compactResumeEventHook != nil {
			if err := compactResumeEventHook(keys, k, v, seq, idx); err != nil {
				return err
			}
		}

		return copyWalkEvent(tx, keys, k, v, seq)
	})
	if walkErr != nil {
		return walkErr
	}

	// The final segment contains every remaining event. Remove the progress
	// bucket in the same transaction so that a completed destination has no
	// bookkeeping data and is identical to the source snapshot. If this commit
	// fails the marker stays in place and a subsequent resume simply replays
	// this final segment and retries the cleanup.
	if err := tx.DeleteBucket(compactProgressBucket); err != nil &&
		err != berrors.ErrBucketNotFound {
		return err
	}
	return tx.Commit()
}

// compactProgress is the in-memory representation of the resumable compaction
// progress persisted in the destination database.
type compactProgress struct {
	// srcTxid is the transaction id of the source snapshot being copied. A
	// resume is rejected unless the source is still at this version.
	srcTxid int
	// copiedEvents is the number of walk events already durably copied in
	// committed destination transactions.
	copiedEvents int
}

// readCompactProgress returns the progress persisted in dst, or nil if dst does
// not contain a resumable compaction progress bucket.
func readCompactProgress(dst *DB) (*compactProgress, error) {
	var marker *compactProgress
	err := dst.View(func(tx *Tx) error {
		b := tx.Bucket(compactProgressBucket)
		if b == nil {
			return nil
		}
		srcTxidBytes := b.Get(compactKeySrcTxid)
		copiedBytes := b.Get(compactKeyCopied)
		if srcTxidBytes == nil || copiedBytes == nil {
			return fmt.Errorf("resumable compaction progress bucket is corrupt")
		}
		marker = &compactProgress{
			srcTxid:      int(binary.BigEndian.Uint64(srcTxidBytes)),
			copiedEvents: int(binary.BigEndian.Uint64(copiedBytes)),
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return marker, nil
}

// dstIsEmpty reports whether the destination root bucket has no top-level
// buckets, i.e. the database contains no user data yet.
func dstIsEmpty(dst *DB) bool {
	empty := true
	err := dst.View(func(tx *Tx) error {
		return tx.ForEach(func(_ []byte, _ *Bucket) error {
			empty = false
			return nil
		})
	})
	if err != nil {
		return false
	}
	return empty
}

// writeCompactProgress stores the progress marker in the reserved bucket inside
// the given writable transaction, creating the bucket if necessary.
func writeCompactProgress(tx *Tx, srcTxid, copiedEvents int) error {
	b, err := tx.CreateBucketIfNotExists(compactProgressBucket)
	if err != nil {
		return err
	}

	var srcTxidBytes [8]byte
	binary.BigEndian.PutUint64(srcTxidBytes[:], uint64(srcTxid))
	if err := b.Put(compactKeySrcTxid, srcTxidBytes[:]); err != nil {
		return err
	}

	var copiedBytes [8]byte
	binary.BigEndian.PutUint64(copiedBytes[:], uint64(copiedEvents))
	return b.Put(compactKeyCopied, copiedBytes[:])
}

// checkReservedBucketAbsent makes sure the source database does not use the
// bucket name reserved for compaction progress.
func checkReservedBucketAbsent(srcTx *Tx) error {
	var found bool
	err := srcTx.ForEach(func(name []byte, _ *Bucket) error {
		if string(name) == string(compactProgressBucket) {
			found = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	if found {
		return berrors.ErrCompactReservedBucket
	}
	return nil
}

// copyWalkEvent applies a single walk event to the destination transaction.
// Bucket creation uses CreateBucketIfNotExists and sequences are always
// (re)applied, so replaying the events of an uncommitted segment is idempotent.
func copyWalkEvent(tx *Tx, keys [][]byte, k, v []byte, seq uint64) error {
	// Create bucket on the root transaction if this is the first level.
	nk := len(keys)
	if nk == 0 {
		bkt, err := tx.CreateBucketIfNotExists(k)
		if err != nil {
			return err
		}
		return bkt.SetSequence(seq)
	}

	// Create buckets on subsequent levels, if necessary.
	b := tx.Bucket(keys[0])
	if nk > 1 {
		for _, k := range keys[1:] {
			b = b.Bucket(k)
		}
	}

	// Fill the entire page for best compaction.
	b.FillPercent = 1.0

	// If there is no value then this is a bucket call.
	if v == nil {
		bkt, err := b.CreateBucketIfNotExists(k)
		if err != nil {
			return err
		}
		return bkt.SetSequence(seq)
	}

	// Otherwise treat it as a key/value pair.
	return b.Put(k, v)
}

// walkFunc is the type of the function called for keys (buckets and "normal"
// values) discovered by Walk. keys is the list of keys to descend to the bucket
// owning the discovered key/value pair k/v.
type walkFunc func(keys [][]byte, k, v []byte, seq uint64) error

// walk walks recursively the bolt database db, calling walkFn for each key it finds.
func walk(db *DB, walkFn walkFunc) error {
	return db.View(func(tx *Tx) error {
		return walkTx(tx, walkFn)
	})
}

// walkTx walks recursively the data visible in tx, calling walkFn for each key
// it finds. Unlike walk it runs against an existing transaction so callers can
// pin a specific source snapshot.
func walkTx(tx *Tx, walkFn walkFunc) error {
	return tx.ForEach(func(name []byte, b *Bucket) error {
		return walkBucket(b, nil, name, nil, b.Sequence(), walkFn)
	})
}

func walkBucket(b *Bucket, keypath [][]byte, k, v []byte, seq uint64, fn walkFunc) error {
	// Execute callback.
	if err := fn(keypath, k, v, seq); err != nil {
		return err
	}

	// If this is not a bucket then stop.
	if v != nil {
		return nil
	}

	// Iterate over each child key/value.
	keypath = append(keypath, k)
	return b.ForEach(func(k, v []byte) error {
		if v == nil {
			bkt := b.Bucket(k)
			return walkBucket(bkt, keypath, k, nil, bkt.Sequence(), fn)
		}
		return walkBucket(b, keypath, k, v, b.Sequence(), fn)
	})
}
