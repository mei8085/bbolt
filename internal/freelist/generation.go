package freelist

import (
	"sort"

	"go.etcd.io/bbolt/internal/common"
)

// GenerationReport describes the impact a single active read-only
// transaction (a read generation) has on the reclamation of pending pages.
//
// All counts are expressed in pages. The report is a point-in-time,
// read-only snapshot: computing it never allocates, frees or otherwise
// mutates any freelist state, and therefore cannot change page reclamation.
type GenerationReport struct {
	// ReadTxID is the id of the read-only transaction (read generation).
	ReadTxID common.Txid

	// ExclusivePinnedPages is the number of pending pages which are kept
	// from being reclaimed only by this generation. Every one of these pages
	// becomes reclaimable as soon as this generation ends (assuming no other
	// state changes in the meantime).
	ExclusivePinnedPages int

	// SharedPinnedPages is the number of pending pages which are kept from
	// being reclaimed by this generation together with at least one other
	// active generation. Ending only this generation does not make any of
	// these pages reclaimable, because the remaining generation(s) still pin
	// them.
	SharedPinnedPages int

	// ExclusivePinnedPageIDs are the page ids backing ExclusivePinnedPages.
	// They are sorted and only populated for pages counted as exclusively
	// pinned.
	ExclusivePinnedPageIDs []common.Pgid

	// SharedPinnedPageIDs are the page ids backing SharedPinnedPages. They
	// are sorted and only populated for pages counted as shared pinned.
	SharedPinnedPageIDs []common.Pgid

	// ReclaimableOnClose is the number of pages the next write transaction
	// would additionally be able to reclaim once this generation ends, on
	// top of the pages that are already reclaimable now. It equals
	// ExclusivePinnedPages: shared-pinned pages stay blocked by the other
	// generations.
	ReclaimableOnClose int
}

// ReclamationReport is the result of analyzing, at a single point in time,
// how every active read generation affects pending page reclamation.
type ReclamationReport struct {
	// FreePageCount is the number of pages already on the available free
	// list. They are not pinned by any generation and can be allocated right
	// away.
	FreePageCount int

	// PendingPageCount is the total number of pages which have been freed by
	// a committed write transaction but have not yet been moved onto the
	// available free list because at least one active generation still sees
	// them.
	PendingPageCount int

	// ReleasableNow is the number of pending pages the next write
	// transaction would move onto the available free list immediately,
	// without any generation ending first. These pages are not pinned by any
	// active generation.
	ReleasableNow int

	// TotalPinned is the number of pending pages pinned by at least one
	// active generation. It satisfies PendingPageCount == ReleasableNow +
	// TotalPinned.
	TotalPinned int

	// Generations contains one entry per active read-only transaction,
	// sorted by ReadTxID in ascending order. It is empty when no read-only
	// transaction is open.
	Generations []GenerationReport
}

// AnalyzeReclamation computes a read-only ReclamationReport describing, for
// each active read generation, how it affects the reclamation of pending
// pages.
//
// The analysis mirrors exactly what ReleasePendingPages does when the next
// write transaction starts, including its boundary (off-by-one) semantics, so
// that ReleasableNow and every report's ReclaimableOnClose match the pages the
// writer will actually move onto the free list.
//
// The caller is responsible for ensuring the freelist is not mutated while
// this method runs; the method itself does not modify any state.
func (t *shared) AnalyzeReclamation() ReclamationReport {
	// Snapshot the active read generations. The backing array is copied so
	// the analysis works on its own slice and never mutates freelist state.
	readers := append([]common.Txid(nil), t.readonlyTXIDs...)
	sort.Sort(txIDx(readers))
	// Deduplicate defensively; in practice every read txid is registered once.
	readers = dedupSortedTxids(readers)

	report := ReclamationReport{
		FreePageCount: t.Interface.FreeCount(),
		Generations:   make([]GenerationReport, 0, len(readers)),
	}

	perReader := make(map[common.Txid]*GenerationReport, len(readers))
	for _, rid := range readers {
		report.Generations = append(report.Generations, GenerationReport{ReadTxID: rid})
		perReader[rid] = &report.Generations[len(report.Generations)-1]
	}

	// pending maps the freeing write txid to the pages it freed, together
	// with the txid that originally allocated each page.
	for freeTx, txp := range t.pending {
		report.PendingPageCount += len(txp.ids)
		for i, pgid := range txp.ids {
			allocTx := txp.alloctx[i]

			// A page is releasable by the next writer precisely when no
			// active generation falls in the [allocTx, freeTx] extent. This
			// is the same extent test ReleasePendingPages/releaseRange use:
			// a reader at r only separates the two txids when
			// allocTx <= r <= freeTx.
			blockers := readersInRange(readers, allocTx, freeTx)
			if len(blockers) == 0 {
				report.ReleasableNow++
				continue
			}

			report.TotalPinned++
			if len(blockers) == 1 {
				r := perReader[blockers[0]]
				r.ExclusivePinnedPages++
				r.ReclaimableOnClose++
				r.ExclusivePinnedPageIDs = append(r.ExclusivePinnedPageIDs, pgid)
			} else {
				for _, rid := range blockers {
					r := perReader[rid]
					r.SharedPinnedPages++
					r.SharedPinnedPageIDs = append(r.SharedPinnedPageIDs, pgid)
				}
			}
		}
	}

	for i := range report.Generations {
		g := &report.Generations[i]
		sort.Sort(common.Pgids(g.ExclusivePinnedPageIDs))
		sort.Sort(common.Pgids(g.SharedPinnedPageIDs))
	}

	return report
}

// readersInRange returns the sorted read txids r for which lower <= r <= upper.
// sortedReaders must be sorted and free of duplicates.
func readersInRange(sortedReaders []common.Txid, lower, upper common.Txid) []common.Txid {
	first := sort.Search(len(sortedReaders), func(i int) bool { return sortedReaders[i] >= lower })
	out := sortedReaders[first:first]
	for i := first; i < len(sortedReaders); i++ {
		if sortedReaders[i] > upper {
			break
		}
		out = append(out, sortedReaders[i])
	}
	return out
}

func dedupSortedTxids(ids []common.Txid) []common.Txid {
	if len(ids) <= 1 {
		return ids
	}
	out := ids[:1]
	for i := 1; i < len(ids); i++ {
		if ids[i] != ids[i-1] {
			out = append(out, ids[i])
		}
	}
	return out
}
