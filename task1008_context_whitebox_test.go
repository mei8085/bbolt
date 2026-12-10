package bbolt

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestTask1008_DB_BeginContext_CancelLeavesNoResources verifies that a canceled queued
// write acquisition leaves no queue entry, does not replace the registered
// writer transaction, and leaves the previous writer able to finish.
func TestTask1008_DB_BeginContext_CancelLeavesNoResources(t *testing.T) {
	fileName, err := prepareData(t)
	require.NoError(t, err)

	db, err := Open(fileName, 0666, nil)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	holder, err := db.Begin(true)
	require.NoError(t, err)
	require.Same(t, db.rwtx, holder)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	start := time.Now()
	tx, err := db.BeginContext(ctx, true)
	cancel()
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, tx)
	require.Less(t, elapsed, 80*time.Millisecond)

	// No waiter residue and the original writer transaction is still the
	// registered owner of the write lock.
	require.Equal(t, 0, db.rwlock.queuedWaiters())
	require.True(t, db.rwlock.heldByOwner())
	require.Same(t, holder, db.rwtx)

	// The original writer can still commit and release everything.
	require.NoError(t, holder.Commit())
	require.Nil(t, db.rwtx)
	require.False(t, db.rwlock.heldByOwner())
	require.Equal(t, 0, db.rwlock.queuedWaiters())

	// A successor cancelable write transaction is acquired and completes.
	next, err := db.BeginContext(context.Background(), true)
	require.NoError(t, err)
	require.NotNil(t, next)
	require.NoError(t, next.Commit())
	require.Nil(t, db.rwtx)
	require.False(t, db.rwlock.heldByOwner())
}

// TestTask1008_DB_UpdateContext_ReadOnlyDatabaseReturnsReadOnly verifies the new entry
// points at the same read-only guard as Begin(true).
func TestTask1008_DB_UpdateContext_ReadOnlyDatabase(t *testing.T) {
	fileName, err := prepareData(t)
	require.NoError(t, err)

	db, err := Open(fileName, 0666, &Options{ReadOnly: true})
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	err = db.UpdateContext(context.Background(), func(tx *Tx) error {
		t.Fatal("callback must not run on a read-only database")
		return nil
	})
	require.ErrorIs(t, err, ErrDatabaseReadOnly)
}
