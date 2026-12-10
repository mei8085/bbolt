package command_test

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/cmd/bbolt/command"
	"go.etcd.io/bbolt/internal/btesting"
)

// TestGenerationsCommand_Run_NoActiveReaders verifies the command works on a
// database that has no in-process read transaction open. The command itself
// opens the database read-only and does not pin anything.
func TestGenerationsCommand_Run_NoActiveReaders(t *testing.T) {
	db := btesting.MustCreateDB(t)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		require.NoError(t, err)
		for i := 0; i < 50; i++ {
			require.NoError(t, b.Put([]byte(fmt.Sprintf("key-%04d", i)), []byte("some-value-padding")))
		}
		return nil
	}))
	db.MustClose()

	rootCmd := command.NewRootCommand()
	outputBuf := bytes.NewBufferString("")
	rootCmd.SetOut(outputBuf)
	rootCmd.SetArgs([]string{"generations", db.Path()})
	require.NoError(t, rootCmd.Execute())

	output := outputBuf.String()
	require.Contains(t, output, "Freelist summary")
	require.Contains(t, output, "Pending pages (freed, not yet reclaimed): 0")
	require.Contains(t, output, "No active read generation")
}

// TestGenerationsCommand_BadArgs verifies argument validation.
func TestGenerationsCommand_BadArgs(t *testing.T) {
	rootCmd := command.NewRootCommand()
	rootCmd.SetArgs([]string{"generations"})
	err := rootCmd.Execute()
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "accepts 1 arg(s), received 0"))
}
