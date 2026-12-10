package command

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	bolt "go.etcd.io/bbolt"
)

func newGenerationsCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "generations <bbolt-file>",
		Short: "show how each active read generation affects pending page reclamation",
		Long: strings.TrimLeft(`
usage: bbolt generations PATH

Generations inspects the freelist and reports, for every currently active
read-only transaction (read generation), how it keeps freed pages from being
reclaimed.

For each generation it prints:
  - the number of pages it pins exclusively (released as soon as it ends);
  - the number of pages it pins together with other generations;
  - the number of additional pages the next write transaction would reclaim
    after that generation ends.

It also prints how many pending pages are already releasable by the next
write transaction without any generation ending.

The inspection is read-only and never blocks a committing writer; if a write
transaction is committing at the same instant it reports that the freelist is
busy and the command can be retried.
`, "\n"),
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return generationsFunc(cmd, args[0])
		},
	}
}

func generationsFunc(cmd *cobra.Command, dbPath string) error {
	if _, err := checkSourceDBPath(dbPath); err != nil {
		return err
	}

	// Read-only with the freelist preloaded so pending pages are available.
	db, err := bolt.Open(dbPath, 0600, &bolt.Options{
		ReadOnly:        true,
		PreLoadFreelist: true,
	})
	if err != nil {
		return err
	}
	defer db.Close()

	report, err := db.AnalyzeReadGenerations()
	if err != nil {
		return err
	}

	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "Freelist summary\n")
	fmt.Fprintf(out, "\tFree pages (already allocatable): %d\n", report.FreePageCount)
	fmt.Fprintf(out, "\tPending pages (freed, not yet reclaimed): %d\n", report.PendingPageCount)
	fmt.Fprintf(out, "\tReleasable by the next write tx now: %d\n", report.ReleasableNow)
	fmt.Fprintf(out, "\tPinned by active read generations: %d\n", report.TotalPinned)
	fmt.Fprintln(out)

	if len(report.Generations) == 0 {
		fmt.Fprintln(out, "No active read generation. All pending pages are releasable now.")
		return nil
	}

	fmt.Fprintf(out, "Active read generations: %d\n", len(report.Generations))
	fmt.Fprintln(out)
	for _, g := range report.Generations {
		fmt.Fprintf(out, "Generation txid %d\n", g.TxID)
		fmt.Fprintf(out, "\tExclusively pinned pages: %d\n", g.ExclusivePinnedPages)
		fmt.Fprintf(out, "\tShared pinned pages:       %d\n", g.SharedPinnedPages)
		fmt.Fprintf(out, "\tReclaimable on close:      %d\n", g.ReclaimableOnClose)
	}

	return nil
}
