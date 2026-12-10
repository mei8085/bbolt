package freelist

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt/internal/common"
)

// buildScenarioFreelist builds a freelist with a deterministic, backend
// independent pending layout:
//
//   - pages 5 and 6 are freed in tx 1 and released onto the free list;
//   - page 5 is re-allocated in tx 3 (allocs[5]=3);
//   - tx 4 frees page 5 (extent [3,4]) and page 7 (extent [0,4]);
//   - tx 6 frees pages 10 and 11 (extent [0,6]).
//
// With active readers at txid 2 and 5 the expected classification is:
//
//   - page 5:  no reader inside [3,4]                       -> releasable now
//   - page 7:  only reader 2 inside [0,4]                  -> exclusive to 2
//   - pages 10,11: readers 2 and 5 inside [0,6]            -> shared by 2 and 5
func buildScenarioFreelist(t *testing.T) Interface {
	f := newTestFreelist()
	f.Init([]common.Pgid{})

	f.Free(1, common.NewPage(5, common.LeafPageFlag, 0, 0))
	f.Free(1, common.NewPage(6, common.LeafPageFlag, 0, 0))
	f.ReleasePendingPages()

	pid := f.Allocate(3, 1)
	require.Equal(t, common.Pgid(5), pid)

	f.Free(4, common.NewPage(pid, common.LeafPageFlag, 0, 0))
	f.Free(4, common.NewPage(7, common.LeafPageFlag, 0, 0))
	f.Free(6, common.NewPage(10, common.LeafPageFlag, 0, 0))
	f.Free(6, common.NewPage(11, common.LeafPageFlag, 0, 0))

	return f
}

func scenarioReaders() []common.Txid {
	return []common.Txid{2, 5}
}

// sharedState exposes the embedded *shared from both concrete freelist types;
// defined only for tests.
func (t *shared) sharedState() *shared { return t }

// TestAnalyzeReclamation_Classification verifies the exclusive/shared
// classification and the aggregate counters on the deterministic scenario.
func TestAnalyzeReclamation_Classification(t *testing.T) {
	f := buildScenarioFreelist(t)
	for _, rid := range scenarioReaders() {
		f.AddReadonlyTXID(rid)
	}

	report := f.AnalyzeReclamation()

	require.Equal(t, 1, report.FreePageCount, "page 6 stays on the free list")
	require.Equal(t, 4, report.PendingPageCount)
	require.Equal(t, 1, report.ReleasableNow, "page 5 is not pinned by any reader")
	require.Equal(t, 3, report.TotalPinned)
	require.Equal(t, report.PendingPageCount, report.ReleasableNow+report.TotalPinned)

	require.Len(t, report.Generations, 2)
	require.Equal(t, common.Txid(2), report.Generations[0].ReadTxID)
	require.Equal(t, common.Txid(5), report.Generations[1].ReadTxID)

	g2 := report.Generations[0]
	require.Equal(t, 1, g2.ExclusivePinnedPages)
	require.Equal(t, []common.Pgid{7}, g2.ExclusivePinnedPageIDs)
	require.Equal(t, 2, g2.SharedPinnedPages)
	require.Equal(t, common.Pgids{10, 11}, common.Pgids(g2.SharedPinnedPageIDs))
	require.Equal(t, g2.ExclusivePinnedPages, g2.ReclaimableOnClose)

	g5 := report.Generations[1]
	require.Equal(t, 0, g5.ExclusivePinnedPages)
	require.Empty(t, g5.ExclusivePinnedPageIDs)
	require.Equal(t, 2, g5.SharedPinnedPages)
	require.Equal(t, common.Pgids{10, 11}, common.Pgids(g5.SharedPinnedPageIDs))
	require.Equal(t, 0, g5.ReclaimableOnClose)
}

// TestAnalyzeReclamation_MatchesActualRelease cross-validates the predicted
// reclamation against what ReleasePendingPages actually moves onto the free
// list. Each experiment starts from an identical freelist so the prediction
// and the real release run against the same world.
func TestAnalyzeReclamation_MatchesActualRelease(t *testing.T) {
	// Baseline prediction, computed once on an untouched scenario.
	predict := buildScenarioFreelist(t)
	for _, rid := range scenarioReaders() {
		predict.AddReadonlyTXID(rid)
	}
	report := predict.AnalyzeReclamation()
	baselineFree := predict.FreeCount()

	genByID := map[common.Txid]GenerationReport{}
	for _, g := range report.Generations {
		genByID[g.ReadTxID] = g
	}

	// Experiment: run the next write transaction without any reader closing.
	t.Run("baseline_writer", func(t *testing.T) {
		actual := buildScenarioFreelist(t)
		for _, rid := range scenarioReaders() {
			actual.AddReadonlyTXID(rid)
		}
		before := actual.FreeCount()
		actual.ReleasePendingPages()
		reclaimed := actual.FreeCount() - before

		require.Equal(t, report.ReleasableNow, reclaimed)
		require.InDelta(t, report.ReleasableNow, reclaimed, 1.0)
	})

	// Experiment: one reader closes, then the next write transaction runs.
	// The extra reclamation must equal that generation's ReclaimableOnClose.
	for _, rid := range scenarioReaders() {
		rid := rid
		t.Run("reader_"+strconv.FormatUint(uint64(rid), 10)+"_closes", func(t *testing.T) {
			actual := buildScenarioFreelist(t)
			for _, r := range scenarioReaders() {
				actual.AddReadonlyTXID(r)
			}
			actual.RemoveReadonlyTXID(rid)

			before := actual.FreeCount()
			actual.ReleasePendingPages()
			reclaimed := actual.FreeCount() - before

			expected := report.ReleasableNow + genByID[rid].ReclaimableOnClose
			require.Equal(t, expected, reclaimed)
			require.InDelta(t, expected, reclaimed, 1.0)
		})
	}

	// All readers gone: every pending page must eventually be released.
	t.Run("all_readers_gone", func(t *testing.T) {
		actual := buildScenarioFreelist(t)
		for _, rid := range scenarioReaders() {
			actual.AddReadonlyTXID(rid)
		}
		for _, rid := range scenarioReaders() {
			actual.RemoveReadonlyTXID(rid)
		}
		actual.ReleasePendingPages()

		require.Equal(t, baselineFree+report.PendingPageCount, actual.FreeCount())
		require.Equal(t, 0, actual.PendingCount())
	})
}

// TestAnalyzeReclamation_NoReaders ensures that without active readers every
// pending page is reported as releasable now.
func TestAnalyzeReclamation_NoReaders(t *testing.T) {
	f := buildScenarioFreelist(t)
	report := f.AnalyzeReclamation()

	require.Empty(t, report.Generations)
	require.Equal(t, f.PendingCount(), report.PendingPageCount)
	require.Equal(t, report.PendingPageCount, report.ReleasableNow)
	require.Equal(t, 0, report.TotalPinned)

	before := f.FreeCount()
	f.ReleasePendingPages()
	require.Equal(t, before+report.ReleasableNow, f.FreeCount())
}

// TestAnalyzeReclamation_DoesNotMutate verifies the inspection is purely
// observational: it must not change any freelist state or reclamation.
func TestAnalyzeReclamation_DoesNotMutate(t *testing.T) {
	f := buildScenarioFreelist(t)
	for _, rid := range scenarioReaders() {
		f.AddReadonlyTXID(rid)
	}

	freeBefore, pendingBefore := f.FreeCount(), f.PendingCount()

	first := f.AnalyzeReclamation()
	second := f.AnalyzeReclamation()

	require.Equal(t, freeBefore, f.FreeCount())
	require.Equal(t, pendingBefore, f.PendingCount())
	require.ElementsMatch(t, scenarioReaders(), f.(interface{ sharedState() *shared }).sharedState().readonlyTXIDs)
	require.True(t, reflect.DeepEqual(first, second), "repeated analysis must be stable")

	// The real release behaviour must be identical to running it without any
	// analysis in between.
	actual := buildScenarioFreelist(t)
	for _, rid := range scenarioReaders() {
		actual.AddReadonlyTXID(rid)
	}
	before := actual.FreeCount()
	actual.ReleasePendingPages()
	require.Equal(t, before+first.ReleasableNow, actual.FreeCount())
}

// TestAnalyzeReclamation_Empty covers an idle freelist with only readers.
func TestAnalyzeReclamation_Empty(t *testing.T) {
	f := newTestFreelist()
	f.Init([]common.Pgid{})
	f.AddReadonlyTXID(7)

	report := f.AnalyzeReclamation()
	require.Equal(t, 0, report.FreePageCount)
	require.Equal(t, 0, report.PendingPageCount)
	require.Equal(t, 0, report.ReleasableNow)
	require.Equal(t, 0, report.TotalPinned)
	require.Len(t, report.Generations, 1)
	require.Equal(t, common.Txid(7), report.Generations[0].ReadTxID)
	require.Equal(t, 0, report.Generations[0].ReclaimableOnClose)
}
