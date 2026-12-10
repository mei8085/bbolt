package bbolt_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/internal/btesting"
)

// task1008CtxCancelMaxReturn is the slack allowed for a request whose 20ms deadline
// expires while it is queued behind another writer.
const task1008CtxCancelMaxReturn = 80 * time.Millisecond

// task1008HoldWriterTx begins a write transaction and keeps it open until the
// returned release function is called. The release function is safe to call
// more than once and is also registered as a test cleanup so a failed
// assertion can never leave the writer lock held and hang DB cleanup.
func task1008HoldWriterTx(t *testing.T, db *btesting.DB) (*bolt.Tx, func()) {
	t.Helper()
	tx, err := db.Begin(true)
	require.NoError(t, err)

	var released atomic.Bool
	release := func() {
		if released.CompareAndSwap(false, true) {
			_ = tx.Rollback()
		}
	}
	t.Cleanup(release)
	return tx, release
}

// TestTask1008_DB_UpdateContext_DeadlineWhileQueued is the core requirement: a queued
// write request with a 20ms deadline must return within 80ms with
// context.DeadlineExceeded, and its callback must never run.
func TestTask1008_DB_UpdateContext_DeadlineWhileQueued(t *testing.T) {
	db := btesting.MustCreateDB(t)

	_, releaseHolder := task1008HoldWriterTx(t, db)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	fnCalled := atomic.Bool{}
	start := time.Now()
	err := db.UpdateContext(ctx, func(tx *bolt.Tx) error {
		fnCalled.Store(true)
		return nil
	})
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, fnCalled.Load(), "the callback of a canceled queued request must not run")
	require.Less(t, elapsed, task1008CtxCancelMaxReturn, "20ms-deadline request returned after %v", elapsed)

	// The previous writer still owns the lock and can finish; releasing it
	// must let a successor write transaction complete.
	releaseHolder()

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("data"))
		if err != nil {
			return err
		}
		return b.Put([]byte("successor"), []byte("ok"))
	}))

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("data"))
		require.NotNil(t, b)
		assert.Equal(t, []byte("ok"), b.Get([]byte("successor")))
		return nil
	}))
}

// Explicit cancellation (without a timeout) must also withdraw the queued
// request promptly with context.Canceled.
func TestTask1008_DB_UpdateContext_CancelWhileQueued(t *testing.T) {
	db := btesting.MustCreateDB(t)

	_, releaseHolder := task1008HoldWriterTx(t, db)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := db.UpdateContext(ctx, func(tx *bolt.Tx) error {
		t.Fatal("callback must not run for a canceled queued request")
		return nil
	})
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, elapsed, task1008CtxCancelMaxReturn)

	releaseHolder()
}

// A context that is already canceled fails immediately without queueing.
func TestTask1008_DB_UpdateContext_AlreadyCanceled(t *testing.T) {
	db := btesting.MustCreateDB(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := db.UpdateContext(ctx, func(tx *bolt.Tx) error {
		t.Fatal("callback must not run for an already canceled context")
		return nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), 10*time.Millisecond)
}

// A canceled queued request must not produce a commit later, and waiters that
// leave must not corrupt or block subsequent writers.
func TestTask1008_DB_UpdateContext_CanceledNeverCommits(t *testing.T) {
	db := btesting.MustCreateDB(t)

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("kv"))
		if err != nil {
			return err
		}
		return b.Put([]byte("seed"), []byte("v1"))
	}))

	holder, releaseHolder := task1008HoldWriterTx(t, db)
	require.NotNil(t, holder)

	var canceledFnRan atomic.Bool
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err := db.UpdateContext(ctx, func(tx *bolt.Tx) error {
		canceledFnRan.Store(true)
		b, err := tx.CreateBucketIfNotExists([]byte("kv"))
		if err != nil {
			return err
		}
		return b.Put([]byte("ghost"), []byte("must-not-commit"))
	})
	cancel()

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.False(t, canceledFnRan.Load())

	// Wait well past the deadline and the cancellation processing window to
	// ensure the withdrawn request cannot be granted and commit afterwards.
	time.Sleep(120 * time.Millisecond)

	// Finish the current writer (rolled back by the helper) and let a
	// successor writer commit a real change.
	releaseHolder()

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("kv"))
		require.NotNil(t, b)
		return b.Put([]byte("after"), []byte("committed"))
	}))

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("kv"))
		require.NotNil(t, b)
		assert.Equal(t, []byte("v1"), b.Get([]byte("seed")))
		assert.Nil(t, b.Get([]byte("ghost")), "canceled request must never commit")
		assert.Equal(t, []byte("committed"), b.Get([]byte("after")))
		return nil
	}))
}

// Existing read snapshots and the active writer keep observing their own
// versions while cancelable queueing happens and while the writer commits.
func TestTask1008_DB_UpdateContext_VersionsRemainIsolated(t *testing.T) {
	// Size the initial mapping well beyond the tiny writes in this test so the
	// writer's commit never needs to remap while the long-lived read snapshot
	// holds the mmap read lock. This is the configuration recommended in the
	// Begin documentation for long-running read transactions.
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{InitialMmapSize: 64 << 20})

	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("kv"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v1"))
	}))

	// Long-lived read snapshot taken at version v1.
	rtx, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = rtx.Rollback() }()
	rb := rtx.Bucket([]byte("kv"))
	require.NotNil(t, rb)
	require.Equal(t, []byte("v1"), rb.Get([]byte("k")))

	// The current write transaction starts from the same committed version
	// and keeps its own private view.
	wtx, err := db.Begin(true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wtx.Rollback() })
	wb := wtx.Bucket([]byte("kv"))
	require.NotNil(t, wb)
	require.Equal(t, []byte("v1"), wb.Get([]byte("k")))
	require.NoError(t, wb.Put([]byte("k"), []byte("v2-writer")))
	require.Equal(t, []byte("v2-writer"), wb.Get([]byte("k")))

	// A cancelable request queues behind the active writer and times out.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err = db.UpdateContext(ctx, func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("kv")).Put([]byte("k"), []byte("canceled"))
	})
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// The read snapshot is untouched and still sees v1.
	assert.Equal(t, []byte("v1"), rtx.Bucket([]byte("kv")).Get([]byte("k")))

	// Commit the current writer's version.
	require.NoError(t, wtx.Commit())

	// The old read snapshot still sees its original v1 even though the new
	// committed version is v2.
	assert.Equal(t, []byte("v1"), rtx.Bucket([]byte("kv")).Get([]byte("k")))
	require.NoError(t, rtx.Rollback())

	// A fresh read sees the writer's committed v2.
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		assert.Equal(t, []byte("v2-writer"), tx.Bucket([]byte("kv")).Get([]byte("k")))
		return nil
	}))

	// A successor cancelable writer acquires the lock after the previous
	// writer ended and commits v3.
	require.NoError(t, db.UpdateContext(context.Background(), func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("kv")).Put([]byte("k"), []byte("v3-successor"))
	}))
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		assert.Equal(t, []byte("v3-successor"), tx.Bucket([]byte("kv")).Get([]byte("k")))
		return nil
	}))
}

// BeginContext exposes the same cancellable queueing at the transaction level:
// a timed-out queued begin returns the context error and no Tx; after the
// holder releases, a context begin succeeds and the caller manages the Tx.
func TestTask1008_DB_BeginContext_CancelAndSuccess(t *testing.T) {
	db := btesting.MustCreateDB(t)

	holder, releaseHolder := task1008HoldWriterTx(t, db)
	require.NotNil(t, holder)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	start := time.Now()
	tx, err := db.BeginContext(ctx, true)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, tx)
	require.Less(t, time.Since(start), task1008CtxCancelMaxReturn)

	releaseHolder()

	tx, err = db.BeginContext(context.Background(), true)
	require.NoError(t, err)
	require.NotNil(t, tx)
	require.True(t, tx.Writable())
	_, err = tx.CreateBucketIfNotExists([]byte("beginctx"))
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		assert.NotNil(t, tx.Bucket([]byte("beginctx")))
		return nil
	}))
}

// BeginContext on a read-only transaction honors a canceled context and
// otherwise returns a usable read snapshot.
func TestTask1008_DB_BeginContext_ReadOnly(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("ro"))
		return err
	}))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tx, err := db.BeginContext(ctx, false)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, tx)

	rtx, err := db.BeginContext(context.Background(), false)
	require.NoError(t, err)
	require.False(t, rtx.Writable())
	require.NotNil(t, rtx.Bucket([]byte("ro")))
	require.NoError(t, rtx.Rollback())
}

// Concurrent cancelable writers mix timeouts and successful commits. Every
// successful call must leave exactly its unique key, and the database must
// pass the post-test consistency check run by the test helper.
func TestTask1008_DB_UpdateContext_ConcurrentCancelAndCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping concurrent stress test in short mode")
	}

	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("counters"))
		return err
	}))

	var workerWG sync.WaitGroup
	var slowWG sync.WaitGroup
	stopSlow := make(chan struct{})

	// A background writer cycles the lock to create queue contention.
	slowWG.Add(1)
	go func() {
		defer slowWG.Done()
		for {
			select {
			case <-stopSlow:
				return
			default:
			}
			_ = db.Update(func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("counters")).Put([]byte("slow"), []byte("1"))
			})
			time.Sleep(2 * time.Millisecond)
		}
	}()

	const goroutines = 8
	const iterations = 15
	var successes, cancellations atomic.Int64

	for g := 0; g < goroutines; g++ {
		workerWG.Add(1)
		go func(g int) {
			defer workerWG.Done()
			for i := 0; i < iterations; i++ {
				timeout := time.Duration(5+(g%4)*5) * time.Millisecond
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				key := fmt.Sprintf("w-%d-%d", g, i)
				err := db.UpdateContext(ctx, func(tx *bolt.Tx) error {
					b, err := tx.CreateBucketIfNotExists([]byte("counters"))
					if err != nil {
						return err
					}
					return b.Put([]byte(key), []byte("v"))
				})
				cancel()

				switch {
				case err == nil:
					successes.Add(1)
				case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
					cancellations.Add(1)
				default:
					t.Errorf("unexpected UpdateContext error for %s: %v", key, err)
				}
			}
		}(g)
	}

	workerWG.Wait()
	close(stopSlow)
	slowWG.Wait()

	require.Greater(t, successes.Load(), int64(0), "expected some cancelable updates to succeed")
	require.Greater(t, cancellations.Load(), int64(0), "expected some queued requests to be canceled")

	// Each successful call wrote its unique key; canceled calls wrote nothing.
	var committedKeys int
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("counters"))
		require.NotNil(t, b)
		return b.ForEach(func(k, _ []byte) error {
			if len(k) > 2 && string(k[:2]) == "w-" {
				committedKeys++
			}
			return nil
		})
	}))
	assert.Equal(t, int(successes.Load()), committedKeys,
		"number of committed worker keys must match successful UpdateContext calls")
}
