package bbolt

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	berrors "go.etcd.io/bbolt/errors"
)

// errSimulatedInterrupt is returned by test hooks to simulate a process
// interruption while a resumable compaction segment is in flight.
var errSimulatedInterrupt = errors.New("simulated compaction interruption")

func compactBucketName(i int) string { return "bucket" + strconv.Itoa(i) }
func compactKeyName(j int) string    { return "key" + strconv.Itoa(j) }
func compactValueName(i, j int) string {
	return "val-" + strconv.Itoa(i) + "-" + strconv.Itoa(j)
}

// buildCompactResumeSourceDB creates a source database with top-level buckets,
// nested buckets, non-bucket key/value pairs and non-zero bucket sequences, so
// that resume correctness can be verified against all of them.
func buildCompactResumeSourceDB(t *testing.T, path string) *DB {
	t.Helper()
	db, err := Open(path, 0600, nil)
	require.NoError(t, err)

	require.NoError(t, db.Update(func(tx *Tx) error {
		for i := 0; i < 5; i++ {
			b, err := tx.CreateBucket([]byte(compactBucketName(i)))
			if err != nil {
				return err
			}
			if err := b.SetSequence(uint64(100 + i)); err != nil {
				return err
			}
			for j := 0; j < 10; j++ {
				if err := b.Put([]byte(compactKeyName(j)), []byte(compactValueName(i, j))); err != nil {
					return err
				}
			}

			// A nested bucket with its own sequence and key/value pairs.
			nb, err := b.CreateBucket([]byte("nested"))
			if err != nil {
				return err
			}
			if err := nb.SetSequence(7); err != nil {
				return err
			}
			for j := 0; j < 5; j++ {
				if err := nb.Put([]byte("n"+compactKeyName(j)), []byte("nv"+compactKeyName(j))); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	return db
}

// dumpDB walks a database into a deterministic textual representation covering
// bucket paths, sequences and key/value pairs, so two databases can be compared
// for logical equality.
func dumpDBForCompact(t *testing.T, db *DB) string {
	t.Helper()
	var dump string
	err := db.View(func(tx *Tx) error {
		return tx.ForEach(func(name []byte, b *Bucket) error {
			dumpCompactBucket(&dump, string(name), b)
			return nil
		})
	})
	require.NoError(t, err)
	return dump
}

func dumpCompactBucket(dump *string, path string, b *Bucket) {
	*dump += path + "|seq=" + strconv.FormatUint(b.Sequence(), 10) + "\n"
	err := b.ForEach(func(k, v []byte) error {
		if v == nil {
			dumpCompactBucket(dump, path+"/"+string(k), b.Bucket(k))
			return nil
		}
		*dump += path + "|" + string(k) + "=" + string(v) + "\n"
		return nil
	})
	if err != nil {
		panic(err)
	}
}

func requireDBsEqual(t *testing.T, src, dst *DB) {
	t.Helper()
	require.Equal(t, dumpDBForCompact(t, src), dumpDBForCompact(t, dst))
}

func openCompactDB(t *testing.T, path string) *DB {
	t.Helper()
	db, err := Open(path, 0600, nil)
	require.NoError(t, err)
	return db
}

func compactDstPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "dst.db")
}

// withCompactEventHook installs a hook that is invoked for every walk event
// CompactResume actually copies (skipped events of already committed segments
// are not reported), then restores it on test cleanup.
func withCompactEventHook(t *testing.T, hook func(eventCount int) error) {
	t.Helper()
	previous := compactResumeEventHook
	compactResumeEventHook = func(keys [][]byte, k, v []byte, seq uint64, eventCount int) error {
		return hook(eventCount)
	}
	t.Cleanup(func() { compactResumeEventHook = previous })
}

// disableCompactEventHook removes any previously installed event hook.
func disableCompactEventHook(t *testing.T) {
	t.Helper()
	compactResumeEventHook = nil
}

func requireNoProgressBucket(t *testing.T, db *DB) {
	t.Helper()
	require.NoError(t, db.View(func(tx *Tx) error {
		assert.Nil(t, tx.Bucket(compactProgressBucket))
		return nil
	}))
}

func mustReadCompactProgress(t *testing.T, db *DB) *compactProgress {
	t.Helper()
	marker, err := readCompactProgress(db)
	require.NoError(t, err)
	return marker
}

func mustReadCompactProgressFromFile(t *testing.T, path string) *compactProgress {
	t.Helper()
	db := openCompactDB(t, path)
	defer func() { require.NoError(t, db.Close()) }()
	return mustReadCompactProgress(t, db)
}

// TestCompactResume_NoInterruption verifies that a resumable compaction without
// any interruption produces a destination identical to the source and leaves no
// progress bucket behind.
func TestCompactResume_NoInterruption(t *testing.T) {
	src := buildCompactResumeSourceDB(t, filepath.Join(t.TempDir(), "src.db"))
	t.Cleanup(func() { require.NoError(t, src.Close()) })

	dst := openCompactDB(t, compactDstPath(t))
	t.Cleanup(func() { require.NoError(t, dst.Close()) })

	// A small txMaxSize forces several committed transaction segments.
	require.NoError(t, CompactResume(dst, src, 64))

	requireDBsEqual(t, src, dst)
	requireNoProgressBucket(t, dst)
}

// TestCompactResume_EmptySource makes sure an empty source is handled and the
// destination ends up empty as well.
func TestCompactResume_EmptySource(t *testing.T) {
	src := openCompactDB(t, filepath.Join(t.TempDir(), "src.db"))
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	dst := openCompactDB(t, compactDstPath(t))
	t.Cleanup(func() { require.NoError(t, dst.Close()) })

	require.NoError(t, CompactResume(dst, src, 64))

	requireDBsEqual(t, src, dst)
	requireNoProgressBucket(t, dst)
}

// TestCompactResume_AfterInterruption is the core scenario: an interrupted
// resumable compaction leaves a progress marker in the destination, and a
// subsequent call resumes from the same snapshot, replays only the unfinished
// last segment and completes the copy.
func TestCompactResume_AfterInterruption(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstFile := compactDstPath(t)

	builder := buildCompactResumeSourceDB(t, srcPath)
	require.NoError(t, builder.Close())

	// First run: interrupt after a number of copied events. The open
	// destination transaction is rolled back by CompactResume's deferred
	// cleanup, which stands in for a crash: everything in the current segment is
	// discarded while the already committed segments and their progress markers
	// remain durable in the file.
	firstSrc := openCompactDB(t, srcPath)
	firstDst := openCompactDB(t, dstFile)

	withCompactEventHook(t, func(eventCount int) error {
		if eventCount == 40 {
			return errSimulatedInterrupt
		}
		return nil
	})
	err := CompactResume(firstDst, firstSrc, 32)
	require.ErrorIs(t, err, errSimulatedInterrupt)
	require.NoError(t, firstSrc.Close())
	require.NoError(t, firstDst.Close())
	disableCompactEventHook(t)

	// The destination must still be a healthy, openable database containing the
	// progress marker and the data copied before the interruption.
	markerBefore := mustReadCompactProgressFromFile(t, dstFile)
	require.NotNil(t, markerBefore)
	require.Greater(t, markerBefore.copiedEvents, 0)

	// Resume on the unchanged source. Resume must succeed and complete the copy.
	secondSrc := openCompactDB(t, srcPath)
	secondDst := openCompactDB(t, dstFile)
	require.NoError(t, CompactResume(secondDst, secondSrc, 32))

	// The resumed destination must be identical to the still-open source
	// snapshot and must no longer carry the progress bucket.
	requireDBsEqual(t, secondSrc, secondDst)
	requireNoProgressBucket(t, secondDst)

	require.NoError(t, secondSrc.Close())
	require.NoError(t, secondDst.Close())
}

// TestCompactResume_SkipsCommittedSegments verifies that on resume the events
// already present in committed segments are not replayed through the copy path.
func TestCompactResume_SkipsCommittedSegments(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstFile := compactDstPath(t)

	builder := buildCompactResumeSourceDB(t, srcPath)
	require.NoError(t, builder.Close())

	// Interrupt the first run.
	firstSrc := openCompactDB(t, srcPath)
	firstDst := openCompactDB(t, dstFile)
	withCompactEventHook(t, func(eventCount int) error {
		if eventCount == 40 {
			return errSimulatedInterrupt
		}
		return nil
	})
	err := CompactResume(firstDst, firstSrc, 32)
	require.ErrorIs(t, err, errSimulatedInterrupt)
	marker := mustReadCompactProgress(t, firstDst)
	require.NoError(t, firstSrc.Close())
	require.NoError(t, firstDst.Close())
	disableCompactEventHook(t)

	// On resume the hook must only observe events strictly after the number of
	// already copied events.
	var observed []int
	secondSrc := openCompactDB(t, srcPath)
	secondDst := openCompactDB(t, dstFile)

	withCompactEventHook(t, func(eventCount int) error {
		observed = append(observed, eventCount)
		return nil
	})
	require.NoError(t, CompactResume(secondDst, secondSrc, 32))

	require.NotEmpty(t, observed)
	for _, n := range observed {
		require.GreaterOrEqual(t, n, marker.copiedEvents,
			"event from an already committed segment was replayed")
	}

	require.NoError(t, secondSrc.Close())
	require.NoError(t, secondDst.Close())
}

// TestCompactResume_SourceVersionChanged verifies that resume is rejected when
// the source database has changed since the compaction started, and that the
// data already copied into the destination is preserved.
func TestCompactResume_SourceVersionChanged(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstFile := compactDstPath(t)

	builder := buildCompactResumeSourceDB(t, srcPath)
	require.NoError(t, builder.Close())

	// Interrupt a first run.
	firstSrc := openCompactDB(t, srcPath)
	firstDst := openCompactDB(t, dstFile)
	withCompactEventHook(t, func(eventCount int) error {
		if eventCount == 40 {
			return errSimulatedInterrupt
		}
		return nil
	})
	err := CompactResume(firstDst, firstSrc, 32)
	require.ErrorIs(t, err, errSimulatedInterrupt)
	require.NoError(t, firstSrc.Close())
	require.NoError(t, firstDst.Close())
	disableCompactEventHook(t)

	dstBefore, err := os.ReadFile(dstFile)
	require.NoError(t, err)

	// Mutate the source so its transaction id changes.
	mutator := openCompactDB(t, srcPath)
	require.NoError(t, mutator.Update(func(tx *Tx) error {
		return tx.Bucket([]byte(compactBucketName(0))).Put([]byte("extra-key"), []byte("extra-value"))
	}))
	require.NoError(t, mutator.Close())

	// Resume attempt must be rejected without touching the destination.
	resumeSrc := openCompactDB(t, srcPath)
	resumeDst := openCompactDB(t, dstFile)

	err = CompactResume(resumeDst, resumeSrc, 32)
	require.ErrorIs(t, err, berrors.ErrCompactSourceVersionChanged)

	dstAfter, err := os.ReadFile(dstFile)
	require.NoError(t, err)
	require.Equal(t, dstBefore, dstAfter, "the destination was modified despite the rejected resume")

	// The progress marker and copied data are still available for a later
	// resume from a matching snapshot.
	require.NotNil(t, mustReadCompactProgress(t, resumeDst))

	require.NoError(t, resumeSrc.Close())
	require.NoError(t, resumeDst.Close())
}

// TestCompactResume_ReservedBucketName rejects a source that already uses the
// reserved progress bucket name.
func TestCompactResume_ReservedBucketName(t *testing.T) {
	src := openCompactDB(t, filepath.Join(t.TempDir(), "src.db"))
	t.Cleanup(func() { require.NoError(t, src.Close()) })
	require.NoError(t, src.Update(func(tx *Tx) error {
		_, err := tx.CreateBucket(compactProgressBucket)
		return err
	}))
	dst := openCompactDB(t, compactDstPath(t))
	t.Cleanup(func() { require.NoError(t, dst.Close()) })

	err := CompactResume(dst, src, 64)
	require.ErrorIs(t, err, berrors.ErrCompactReservedBucket)
}

// TestCompactResume_DestinationNotEmpty rejects a fresh start (no progress
// marker) when the destination already holds unrelated data.
func TestCompactResume_DestinationNotEmpty(t *testing.T) {
	src := buildCompactResumeSourceDB(t, filepath.Join(t.TempDir(), "src.db"))
	t.Cleanup(func() { require.NoError(t, src.Close()) })

	dst := openCompactDB(t, compactDstPath(t))
	t.Cleanup(func() { require.NoError(t, dst.Close()) })
	require.NoError(t, dst.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("pre-existing"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v"))
	}))

	err := CompactResume(dst, src, 64)
	require.ErrorIs(t, err, berrors.ErrCompactDestinationNotEmpty)

	// The unrelated destination data must be preserved.
	require.NoError(t, dst.View(func(tx *Tx) error {
		assert.NotNil(t, tx.Bucket([]byte("pre-existing")))
		return nil
	}))
}

// TestCompactResume_CrashBeforeFirstCommit verifies that an interruption in the
// very first segment, before any transaction is committed, leaves an empty
// destination with no marker. A subsequent run then starts fresh and completes.
func TestCompactResume_CrashBeforeFirstCommit(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstFile := compactDstPath(t)

	builder := buildCompactResumeSourceDB(t, srcPath)
	require.NoError(t, builder.Close())

	// Fail within the first segment: txMaxSize is large, so no segment commits
	// before the hook fires.
	firstSrc := openCompactDB(t, srcPath)
	firstDst := openCompactDB(t, dstFile)
	withCompactEventHook(t, func(eventCount int) error {
		if eventCount == 3 {
			return errSimulatedInterrupt
		}
		return nil
	})
	err := CompactResume(firstDst, firstSrc, 1<<20)
	require.ErrorIs(t, err, errSimulatedInterrupt)
	require.NoError(t, firstSrc.Close())
	require.NoError(t, firstDst.Close())
	disableCompactEventHook(t)

	// Nothing was committed, so there is no marker and the destination is empty.
	require.Nil(t, mustReadCompactProgressFromFile(t, dstFile))

	// A fresh run on the empty destination completes normally.
	secondSrc := openCompactDB(t, srcPath)
	secondDst := openCompactDB(t, dstFile)
	require.NoError(t, CompactResume(secondDst, secondSrc, 1<<20))
	requireDBsEqual(t, secondSrc, secondDst)
	requireNoProgressBucket(t, secondDst)
	require.NoError(t, secondSrc.Close())
	require.NoError(t, secondDst.Close())
}

// TestCompactResume_MultipleInterruptions exercises several interrupt/resume
// cycles and verifies the final destination still matches the source.
func TestCompactResume_MultipleInterruptions(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstFile := compactDstPath(t)

	builder := buildCompactResumeSourceDB(t, srcPath)
	require.NoError(t, builder.Close())

	// The source walk has 85 events. Each failure point is placed past the
	// first segment boundary (txMaxSize 16), so every interrupted run has
	// already committed at least one segment with a progress marker and the next
	// round can resume. The last failure point stays well below 85 so the final,
	// uninterrupted run still has work left to do.
	failPoints := []int{30, 55, 75}
	for _, currentFailAt := range failPoints {
		s := openCompactDB(t, srcPath)
		d := openCompactDB(t, dstFile)

		withCompactEventHook(t, func(eventCount int) error {
			if eventCount == currentFailAt {
				return errSimulatedInterrupt
			}
			return nil
		})
		err := CompactResume(d, s, 16)
		require.ErrorIs(t, err, errSimulatedInterrupt)
		require.NoError(t, s.Close())
		require.NoError(t, d.Close())
		disableCompactEventHook(t)
		require.NotNil(t, mustReadCompactProgressFromFile(t, dstFile))
	}

	// Final uninterrupted run resumes from the last marker and completes.
	finalSrc := openCompactDB(t, srcPath)
	d := openCompactDB(t, dstFile)
	require.NoError(t, CompactResume(d, finalSrc, 16))

	requireDBsEqual(t, finalSrc, d)
	requireNoProgressBucket(t, d)
	require.NoError(t, finalSrc.Close())
	require.NoError(t, d.Close())
}

// TestCompactResume_EquivalentToCompact verifies the completed output of a
// resumable compaction matches a plain Compact run for the same source.
func TestCompactResume_EquivalentToCompact(t *testing.T) {
	src := buildCompactResumeSourceDB(t, filepath.Join(t.TempDir(), "src.db"))
	t.Cleanup(func() { require.NoError(t, src.Close()) })

	dstCompact := openCompactDB(t, filepath.Join(t.TempDir(), "compact.db"))
	t.Cleanup(func() { require.NoError(t, dstCompact.Close()) })
	require.NoError(t, Compact(dstCompact, src, 64))

	dstResume := openCompactDB(t, filepath.Join(t.TempDir(), "resume.db"))
	t.Cleanup(func() { require.NoError(t, dstResume.Close()) })
	require.NoError(t, CompactResume(dstResume, src, 64))

	requireDBsEqual(t, dstCompact, dstResume)
}
