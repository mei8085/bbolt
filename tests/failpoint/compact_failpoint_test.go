package failpoint

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	gofail "go.etcd.io/gofail/runtime"
)

// buildFailpointCompactDB fills a database with several top-level buckets,
// nested buckets and bucket sequences.
func buildFailpointCompactDB(t *testing.T, path string) {
	t.Helper()
	db, err := bolt.Open(path, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		for i := 0; i < 5; i++ {
			b, err := tx.CreateBucket([]byte("bucket" + string(rune('0'+i))))
			if err != nil {
				return err
			}
			if err := b.SetSequence(uint64(i + 1)); err != nil {
				return err
			}
			for j := 0; j < 10; j++ {
				if err := b.Put([]byte("key"+string(rune('0'+j))), []byte("value")); err != nil {
					return err
				}
			}
			nested, err := b.CreateBucket([]byte("nested"))
			if err != nil {
				return err
			}
			if err := nested.SetSequence(42); err != nil {
				return err
			}
			if err := nested.Put([]byte("nkey"), []byte("nvalue")); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, db.Close())
}

// dumpFailpointDB produces a textual dump including bucket sequences, nested
// bucket structure and key/value pairs for equality comparisons.
func dumpFailpointDB(t *testing.T, path string) string {
	t.Helper()
	db, err := bolt.Open(path, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	var dump string
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		return tx.ForEach(func(name []byte, b *bolt.Bucket) error {
			dumpFailpointBucket(&dump, string(name), b)
			return nil
		})
	}))
	return dump
}

func dumpFailpointBucket(dump *string, path string, b *bolt.Bucket) {
	*dump += path + "|seq=" + uintToStr(b.Sequence()) + "\n"
	err := b.ForEach(func(k, v []byte) error {
		if v == nil {
			dumpFailpointBucket(dump, path+"/"+string(k), b.Bucket(k))
			return nil
		}
		*dump += path + "|" + string(k) + "=" + string(v) + "\n"
		return nil
	})
	if err != nil {
		panic(err)
	}
}

func uintToStr(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}

// readFailpointProgress opens the destination and reports whether the
// resumable compaction progress bucket is present.
func readFailpointProgress(t *testing.T, path string) bool {
	t.Helper()
	db, err := bolt.Open(path, 0600, nil)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	found := false
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		found = tx.Bucket([]byte("_bbolt_resumable_compact_progress")) != nil
		return nil
	}))
	return found
}

// TestFailpoint_CompactResumeAfterCommit injects a failure right after a
// transaction segment is committed, so the progress marker and all preceding
// segments are durable but the next segment never starts. Resuming must
// complete the copy and produce a destination identical to the source.
func TestFailpoint_CompactResumeAfterCommit(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstPath := filepath.Join(t.TempDir(), "dst.db")
	buildFailpointCompactDB(t, srcPath)

	// Fail once, on the first committed segment boundary.
	require.NoError(t, gofail.Enable("compactResumeAfterCommit", `1*return("injected after commit")`))

	src, err := bolt.Open(srcPath, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	dst, err := bolt.Open(dstPath, 0600, nil)
	require.NoError(t, err)
	err = bolt.CompactResume(dst, src, 32)
	require.ErrorContains(t, err, "injected after commit")
	require.NoError(t, src.Close())
	require.NoError(t, dst.Close())

	require.NoError(t, gofail.Disable("compactResumeAfterCommit"))

	// The committed segments and the progress marker survived the interruption.
	require.True(t, readFailpointProgress(t, dstPath))

	// Resume from the unchanged source snapshot and finish.
	src, err = bolt.Open(srcPath, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	dst, err = bolt.Open(dstPath, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, bolt.CompactResume(dst, src, 32))
	require.NoError(t, src.Close())
	require.NoError(t, dst.Close())

	require.False(t, readFailpointProgress(t, dstPath))
	require.Equal(t, dumpFailpointDB(t, srcPath), dumpFailpointDB(t, dstPath))
}

// TestFailpoint_CompactResumeAfterEvent injects a failure in the middle of a
// segment before any of that segment's data is committed. The in-flight
// transaction is rolled back, so resume must replay that whole last segment
// and still finish correctly.
func TestFailpoint_CompactResumeAfterEvent(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstPath := filepath.Join(t.TempDir(), "dst.db")
	buildFailpointCompactDB(t, srcPath)

	require.NoError(t, gofail.Enable("compactResumeAfterEvent", `5*return("injected mid-segment")`))

	src, err := bolt.Open(srcPath, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	dst, err := bolt.Open(dstPath, 0600, nil)
	require.NoError(t, err)
	err = bolt.CompactResume(dst, src, 16)
	require.ErrorContains(t, err, "injected mid-segment")
	require.NoError(t, src.Close())
	require.NoError(t, dst.Close())

	require.NoError(t, gofail.Disable("compactResumeAfterEvent"))

	// Resume and finish.
	src, err = bolt.Open(srcPath, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	dst, err = bolt.Open(dstPath, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, bolt.CompactResume(dst, src, 16))
	require.NoError(t, src.Close())
	require.NoError(t, dst.Close())

	require.False(t, readFailpointProgress(t, dstPath))
	require.Equal(t, dumpFailpointDB(t, srcPath), dumpFailpointDB(t, dstPath))
}

// TestFailpoint_CompactResumeSourceVersionChanged ensures that after an
// interrupted run, a modified source is rejected and the destination's already
// copied data is preserved.
func TestFailpoint_CompactResumeSourceVersionChanged(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	dstPath := filepath.Join(t.TempDir(), "dst.db")
	buildFailpointCompactDB(t, srcPath)

	require.NoError(t, gofail.Enable("compactResumeAfterCommit", `1*return("injected after commit")`))

	src, err := bolt.Open(srcPath, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	dst, err := bolt.Open(dstPath, 0600, nil)
	require.NoError(t, err)
	require.ErrorContains(t, bolt.CompactResume(dst, src, 32), "injected after commit")
	require.NoError(t, src.Close())
	require.NoError(t, dst.Close())
	require.NoError(t, gofail.Disable("compactResumeAfterCommit"))

	dstBefore, err := os.ReadFile(dstPath)
	require.NoError(t, err)

	// Mutate the source so its transaction id advances.
	mutator, err := bolt.Open(srcPath, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, mutator.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("bucket0")).Put([]byte("new"), []byte("data"))
	}))
	require.NoError(t, mutator.Close())

	src, err = bolt.Open(srcPath, 0400, &bolt.Options{ReadOnly: true})
	require.NoError(t, err)
	dst, err = bolt.Open(dstPath, 0600, nil)
	require.NoError(t, err)
	err = bolt.CompactResume(dst, src, 32)
	require.ErrorIs(t, err, berrors.ErrCompactSourceVersionChanged)
	require.NoError(t, src.Close())
	require.NoError(t, dst.Close())

	dstAfter, err := os.ReadFile(dstPath)
	require.NoError(t, err)
	require.Equal(t, dstBefore, dstAfter, "destination must be preserved on a rejected resume")
	require.True(t, readFailpointProgress(t, dstPath))
}
