package bbolt

import (
	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
	fl "go.etcd.io/bbolt/internal/freelist"
)

// ReadGenerationReclamation describes how one active read-only transaction
// (a read generation) keeps pending pages from being reclaimed.
//
// All fields are expressed in pages unless they hold page ids. The values are
// a point-in-time snapshot: taking them never changes page reclamation state.
type ReadGenerationReclamation struct {
	// TxID is the id of the read-only transaction, i.e. the snapshot txid it
	// was opened on (see Tx.ID).
	TxID int

	// ExclusivePinnedPages is the number of pending pages pinned only by this
	// generation. Each of these pages becomes reclaimable once this generation
	// ends.
	ExclusivePinnedPages int

	// SharedPinnedPages is the number of pending pages pinned by this
	// generation together with at least one other active generation. Ending
	// only this generation does not release any of them.
	SharedPinnedPages int

	// ExclusivePinnedPageIDs are the (sorted) page ids backing
	// ExclusivePinnedPages.
	ExclusivePinnedPageIDs []int

	// SharedPinnedPageIDs are the (sorted) page ids backing SharedPinnedPages.
	SharedPinnedPageIDs []int

	// ReclaimableOnClose is the number of additional pages the next write
	// transaction can reclaim after this generation ends, on top of the pages
	// already reclaimable now. It equals ExclusivePinnedPages.
	ReclaimableOnClose int
}

// ReclamationStats summarizes, at a single point in time, how active read
// generations affect pending page reclamation.
type ReclamationStats struct {
	// FreePageCount is the number of pages already available on the free list.
	FreePageCount int

	// PendingPageCount is the total number of freed pages not yet moved onto
	// the free list (the aggregate only exposed as Stats.PendingPageN today).
	PendingPageCount int

	// ReleasableNow is the number of pending pages the next write transaction
	// reclaims immediately, without any generation ending.
	ReleasableNow int

	// TotalPinned is the number of pending pages pinned by at least one active
	// generation: PendingPageCount == ReleasableNow + TotalPinned.
	TotalPinned int

	// Generations reports the impact of every active read generation, sorted by
	// TxID in ascending order. It is empty when no read-only transaction is
	// open.
	Generations []ReadGenerationReclamation
}

// AnalyzeReadGenerations returns a read-only, point-in-time report of how each
// active read-only transaction (read generation) affects the reclamation of
// pending pages. It answers, per generation, which pending pages it pins
// exclusively, which it pins together with other generations, and how many
// pages the next write transaction can reclaim once that generation ends.
//
// The reported numbers match the pages the next write transaction actually
// moves onto the free list (the report reproduces the freelist's exact release
// logic, including its boundary semantics).
//
// The call never blocks a committing writer: it acquires the freelist locks
// with non-blocking try-locks and returns errors.ErrFreelistBusy if the locks
// cannot be taken immediately (a write transaction is running or the metadata
// is briefly locked); the caller can retry. It is purely observational and
// does not allocate, free or otherwise change any page, so it cannot alter
// reclamation.
//
// It returns errors.ErrFreePagesNotLoaded when the freelist has not been
// loaded (for example a database opened read-only without PreLoadFreelist).
func (db *DB) AnalyzeReadGenerations() (*ReclamationStats, error) {
	// Take the same locks a write transaction holds while mutating the
	// freelist, but without blocking. The writer takes rwlock first and
	// metalock second; acquiring them in the same order with TryLock cannot
	// deadlock and guarantees the snapshot is taken against a stable freelist.
	if !db.rwlock.TryLock() {
		return nil, berrors.ErrFreelistBusy
	}
	defer db.rwlock.Unlock()
	if !db.metalock.TryLock() {
		return nil, berrors.ErrFreelistBusy
	}
	defer db.metalock.Unlock()

	// All state checks happen under the locks so there is no race with
	// Close(), which clears both fields while holding the same locks.
	if !db.opened {
		return nil, berrors.ErrDatabaseNotOpen
	}
	if db.freelist == nil {
		return nil, berrors.ErrFreePagesNotLoaded
	}

	report := db.freelist.AnalyzeReclamation()
	return convertReclamationReport(&report), nil
}

func convertReclamationReport(r *fl.ReclamationReport) *ReclamationStats {
	out := &ReclamationStats{
		FreePageCount:    r.FreePageCount,
		PendingPageCount: r.PendingPageCount,
		ReleasableNow:    r.ReleasableNow,
		TotalPinned:      r.TotalPinned,
		Generations:      make([]ReadGenerationReclamation, 0, len(r.Generations)),
	}
	for i := range r.Generations {
		g := &r.Generations[i]
		out.Generations = append(out.Generations, ReadGenerationReclamation{
			TxID:                   int(g.ReadTxID),
			ExclusivePinnedPages:   g.ExclusivePinnedPages,
			SharedPinnedPages:      g.SharedPinnedPages,
			ExclusivePinnedPageIDs: toIntPgids(g.ExclusivePinnedPageIDs),
			SharedPinnedPageIDs:    toIntPgids(g.SharedPinnedPageIDs),
			ReclaimableOnClose:     g.ReclaimableOnClose,
		})
	}
	return out
}

func toIntPgids(ids []common.Pgid) []int {
	if len(ids) == 0 {
		return nil
	}
	out := make([]int, len(ids))
	for i, id := range ids {
		out[i] = int(id)
	}
	return out
}
