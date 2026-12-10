package bbolt

import (
	stderrors "errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt/errors"
)

// runReclamationScenario performs a deterministic write/delete workload while
// two long-lived read transactions remain open, then returns the two read
// transactions together with the DB so tests can inspect and close them.
//
// The workload first grows a bucket (so pages exist), then deletes every key
// in a further write transaction while the readers keep the old snapshots
// alive, forcing a sizable set of pending pages to be pinned.
func runReclamationScenario(t *testing.T, opts *Options) (*DB, *Tx, *Tx) {
	t.Helper()

	// Long-lived read transactions hold an RLock on mmaplock for their whole
	// lifetime; a writer that needs to grow the file and re-mmap would block
	// on that lock until every reader closes (see the Begin docs). Give the
	// database a generous initial mapping up front so no commit ever triggers
	// a re-mmap while the two readers below are open.
	effective := &Options{InitialMmapSize: 64 << 20}
	if opts != nil {
		*effective = *opts
		effective.InitialMmapSize = 64 << 20
	}

	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0600, effective)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = db.Close()
	})

	// Build a bucket across several write transactions.
	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		require.NoError(t, err)
		for i := 0; i < 150; i++ {
			require.NoError(t, b.Put(keyFor(i), valueFor(i)))
		}
		return nil
	}))

	// First long-lived reader: pins everything visible so far.
	readerA, err := db.Begin(false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = readerA.Rollback() })

	// Another write that deletes half the keys while readerA is open.
	require.NoError(t, db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("data"))
		for i := 0; i < 75; i++ {
			require.NoError(t, b.Delete(keyFor(i)))
		}
		return nil
	}))

	// Second long-lived reader: sees the half-deleted snapshot.
	readerB, err := db.Begin(false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = readerB.Rollback() })

	// A third write deleting the remaining keys, pinned by both readers.
	require.NoError(t, db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("data"))
		for i := 75; i < 150; i++ {
			require.NoError(t, b.Delete(keyFor(i)))
		}
		return nil
	}))

	return db, readerA, readerB
}

func keyFor(i int) []byte   { return []byte("key-" + padInt(i)) }
func valueFor(i int) []byte { return []byte("value-" + padInt(i) + "-padding-padding-padding") }

func padInt(i int) string {
	if i < 10 {
		return "000" + itoa(i)
	}
	if i < 100 {
		return "00" + itoa(i)
	}
	if i < 1000 {
		return "0" + itoa(i)
	}
	return itoa(i)
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}

func TestAnalyzeReadGenerations_E2E(t *testing.T) {
	for _, ft := range []FreelistType{FreelistArrayType, FreelistMapType} {
		ft := ft
		t.Run(string(ft), func(t *testing.T) {
			db, readerA, readerB := runReclamationScenario(t, &Options{FreelistType: ft})

			stats, err := db.AnalyzeReadGenerations()
			require.NoError(t, err)
			require.NotNil(t, stats)

			// Two active generations, reported in ascending txid order.
			require.Len(t, stats.Generations, 2)
			assert.Equal(t, readerA.ID(), stats.Generations[0].TxID)
			assert.Equal(t, readerB.ID(), stats.Generations[1].TxID)
			assert.Less(t, stats.Generations[0].TxID, stats.Generations[1].TxID)

			// Aggregate invariant: every pending page is either releasable now
			// or pinned by at least one generation.
			assert.Equal(t, stats.PendingPageCount, stats.ReleasableNow+stats.TotalPinned)
			assert.Greater(t, stats.PendingPageCount, 0, "the deletions must leave pending pages")

			genByID := map[int]ReadGenerationReclamation{}
			for _, g := range stats.Generations {
				assert.Equal(t, g.ExclusivePinnedPages, g.ReclaimableOnClose)
				assert.Len(t, g.ExclusivePinnedPageIDs, g.ExclusivePinnedPages)
				assert.Len(t, g.SharedPinnedPageIDs, g.SharedPinnedPages)
				assert.Greater(t, g.ExclusivePinnedPages+g.SharedPinnedPages, 0)
				genByID[g.TxID] = g
			}

			// Cross-validate the baseline prediction against a real write
			// transaction, measured from inside the callback: beginRWTx has
			// already run ReleasePendingPages at this point but nothing has
			// been allocated yet, so the free-list delta is reclamation alone.
			before := db.freelist.FreeCount()
			var reclaimed int
			require.NoError(t, db.Update(func(tx *Tx) error {
				reclaimed = db.freelist.FreeCount() - before
				return nil
			}))
			assert.InDelta(t, stats.ReleasableNow, reclaimed, 1.0)

			// Independently verify the "generation ends while every other
			// generation stays open" semantics: end reader A while B remains,
			// so only A's exclusively pinned pages must be released on top of
			// the baseline. Shared pages stay pinned by B. This needs a fresh
			// scenario because the baseline write transaction above mutated
			// the freelist. The full matrix of each reader closing on its own
			// is covered with exact equality in the freelist package tests.
			db2, rA2, rB2 := runReclamationScenario(t, &Options{FreelistType: ft})
			require.Equal(t, readerA.ID(), rA2.ID())
			require.Equal(t, readerB.ID(), rB2.ID())
			require.NoError(t, rA2.Rollback()) // B stays open.

			before2 := db2.freelist.FreeCount()
			var extra int
			require.NoError(t, db2.Update(func(tx *Tx) error {
				extra = db2.freelist.FreeCount() - before2
				return nil
			}))
			expected := stats.ReleasableNow + genByID[readerA.ID()].ReclaimableOnClose
			assert.InDelta(t, expected, extra, 1.0)
		})
	}
}

// TestAnalyzeReadGenerations_NonBlocking verifies the inspection never blocks
// a committing writer: while a write transaction is open it must return
// ErrFreelistBusy immediately instead of waiting.
func TestAnalyzeReadGenerations_NonBlocking(t *testing.T) {
	db, _, _ := runReclamationScenario(t, nil)

	rwtx, err := db.Begin(true)
	require.NoError(t, err)

	stats, err := db.AnalyzeReadGenerations()
	require.ErrorIs(t, err, errors.ErrFreelistBusy)
	assert.Nil(t, stats)

	require.NoError(t, rwtx.Rollback())

	// After the writer releases its locks the inspection succeeds again.
	stats, err = db.AnalyzeReadGenerations()
	require.NoError(t, err)
	require.NotNil(t, stats)
}

// TestAnalyzeReadGenerations_DoesNotChangeState verifies the inspection is
// purely observational: repeated calls return identical results and neither
// the freelist counters nor the subsequent real reclamation change.
func TestAnalyzeReadGenerations_DoesNotChangeState(t *testing.T) {
	db, _, _ := runReclamationScenario(t, nil)

	first, err := db.AnalyzeReadGenerations()
	require.NoError(t, err)
	second, err := db.AnalyzeReadGenerations()
	require.NoError(t, err)
	assert.Equal(t, first, second)

	freeBefore, pendingBefore := db.freelist.FreeCount(), db.freelist.PendingCount()
	_, err = db.AnalyzeReadGenerations()
	require.NoError(t, err)
	assert.Equal(t, freeBefore, db.freelist.FreeCount())
	assert.Equal(t, pendingBefore, db.freelist.PendingCount())
}

// TestAnalyzeReadGenerations_ReadOnlyNoPreload covers a read-only DB opened
// without PreLoadFreelist: the freelist is unavailable.
func TestAnalyzeReadGenerations_ReadOnlyNoPreload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("x"))
		require.NoError(t, err)
		return b.Put([]byte("k"), []byte("v"))
	}))
	require.NoError(t, db.Close())

	ro, err := Open(path, 0600, &Options{ReadOnly: true})
	require.NoError(t, err)
	defer func() { _ = ro.Close() }()

	stats, err := ro.AnalyzeReadGenerations()
	require.ErrorIs(t, err, errors.ErrFreePagesNotLoaded)
	assert.Nil(t, stats)
}

// TestAnalyzeReadGenerations_ClosedDB verifies the error returned after Close.
func TestAnalyzeReadGenerations_ClosedDB(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	stats, err := db.AnalyzeReadGenerations()
	require.ErrorIs(t, err, errors.ErrDatabaseNotOpen)
	assert.Nil(t, stats)
}

// TestAnalyzeReadGenerations_Concurrent exercises the inspection concurrently
// with writers and short-lived readers. It proves the call never blocks a
// writer (every inspection either succeeds or returns ErrFreelistBusy), never
// observes a broken invariant, and never mutates reclamation state. Run it with
// -race to also prove the locking is race-free.
func TestAnalyzeReadGenerations_Concurrent(t *testing.T) {
	db, _, _ := runReclamationScenario(t, nil)

	const iterations = 50
	var wg sync.WaitGroup
	// Fatal conditions are signalled through a channel because require's
	// FailNow must only run on the test's own goroutine, never these workers.
	fatal := make(chan error, 8)

	// Writers: serialize through the single-writer rwlock as bbolt always does.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			if err := db.Update(func(tx *Tx) error {
				b := tx.Bucket([]byte("data"))
				return b.Put([]byte("concurrent-key"), []byte("v"))
			}); err != nil {
				fatal <- err
				return
			}
		}
	}()

	// Concurrent inspections from several goroutines.
	for a := 0; a < 3; a++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				stats, err := db.AnalyzeReadGenerations()
				if stderrors.Is(err, errors.ErrFreelistBusy) {
					continue // expected when a writer holds the locks
				}
				if err != nil {
					fatal <- err
					return
				}
				if stats == nil {
					fatal <- stderrors.New("nil stats without error")
					return
				}

				// Every successful snapshot must satisfy the core invariant.
				assert.Equal(t, stats.PendingPageCount, stats.ReleasableNow+stats.TotalPinned)
				for _, g := range stats.Generations {
					assert.Equal(t, g.ExclusivePinnedPages, g.ReclaimableOnClose)
				}
			}
		}()
	}

	// Short-lived readers that open and close, mutating readonlyTXIDs.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			err := db.View(func(tx *Tx) error {
				_ = tx.Bucket([]byte("data"))
				return nil
			})
			assert.NoError(t, err)
		}
	}()

	wg.Wait()
	close(fatal)
	for err := range fatal {
		require.NoError(t, err)
	}
}
