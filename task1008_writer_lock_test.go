package bbolt

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTask1008_WriterLock_LockUnlock(t *testing.T) {
	var l writerLock

	l.Lock()
	require.True(t, l.heldByOwner())
	require.Equal(t, 0, l.queuedWaiters())

	l.Unlock()
	require.False(t, l.heldByOwner())
	require.Equal(t, 0, l.queuedWaiters())

	// The zero-value lock remains reusable after a full acquire/release cycle.
	require.NoError(t, l.LockContext(context.Background()))
	require.True(t, l.heldByOwner())
	l.Unlock()
	require.False(t, l.heldByOwner())
}

// A waiter whose deadline expires while queued must return within the allowed
// slack, withdraw its queue entry, and leave the current owner in place.
func TestTask1008_WriterLock_LockContext_DeadlineWhileQueued(t *testing.T) {
	var l writerLock
	l.Lock() // current owner

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := l.LockContext(ctx)
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, elapsed, 80*time.Millisecond, "queued waiter took %v to return", elapsed)
	require.Equal(t, 0, l.queuedWaiters())
	require.True(t, l.heldByOwner(), "the canceled waiter must not have stolen the lock")

	// The owner can still release and a new acquisition succeeds.
	l.Unlock()
	require.False(t, l.heldByOwner())
	require.NoError(t, l.LockContext(context.Background()))
	l.Unlock()
}

// An already-canceled context must fail immediately without touching the queue.
func TestTask1008_WriterLock_LockContext_AlreadyCanceled(t *testing.T) {
	var l writerLock
	l.Lock()
	defer l.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := l.LockContext(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), 10*time.Millisecond)
	require.Equal(t, 0, l.queuedWaiters())
}

// Waiters are granted in FIFO order; canceling a middle waiter removes it and
// does not prevent the waiters behind it from completing.
func TestTask1008_WriterLock_FIFOWithCanceledMiddleWaiter(t *testing.T) {
	var l writerLock
	l.Lock() // holder

	type result struct {
		idx int
		err error
	}
	results := make(chan result, 3)
	order := make(chan int, 3)

	ctxs := make([]context.Context, 3)
	cancels := make([]context.CancelFunc, 3)
	for i := range ctxs {
		ctxs[i], cancels[i] = context.WithCancel(context.Background())
		defer cancels[i]()
	}

	for i, ctx := range ctxs {
		idx := i + 1
		go func(idx int, ctx context.Context) {
			err := l.LockContext(ctx)
			if err == nil {
				order <- idx
				l.Unlock()
			}
			results <- result{idx: idx, err: err}
		}(idx, ctx)
	}

	require.Eventually(t, func() bool { return l.queuedWaiters() == 3 }, time.Second, time.Millisecond)

	// Withdraw the middle waiter (idx 2).
	cancels[1]()
	select {
	case r := <-results:
		require.Equal(t, 2, r.idx)
		require.ErrorIs(t, r.err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("canceled middle waiter did not return")
	}
	require.Eventually(t, func() bool { return l.queuedWaiters() == 2 }, time.Second, time.Millisecond)

	// Release the holder; the two remaining waiters must be granted in order.
	l.Unlock()

	gotOrder := []int{<-order, <-order}
	require.Equal(t, []int{1, 3}, gotOrder)

	for i := 0; i < 2; i++ {
		select {
		case r := <-results:
			require.Equal(t, r.idx, gotOrder[i])
			require.NoError(t, r.err)
		case <-time.After(time.Second):
			t.Fatal("a queued waiter did not complete")
		}
	}

	require.Equal(t, 0, l.queuedWaiters())
	require.False(t, l.heldByOwner())
}

// Hammer the lock with concurrent cancellable acquisitions while one owner
// cycles. This mainly guards against races and queue accounting leaks.
func TestTask1008_WriterLock_ConcurrentCancelAndAcquire(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	var l writerLock
	var wg sync.WaitGroup

	stop := make(chan struct{})
	// One owner repeatedly takes and releases the lock.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			l.Lock()
			time.Sleep(time.Microsecond)
			l.Unlock()
		}
	}()

	// Many waiters with short deadlines; some acquire and release, others cancel.
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration((i%7)+1)*time.Millisecond)
				if err := l.LockContext(ctx); err == nil {
					l.Unlock()
				}
				cancel()
			}
		}()
	}

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()

	require.Equal(t, 0, l.queuedWaiters())
	// The cycling owner may or may not hold the lock at this instant; acquire
	// it once to prove the lock is not permanently held.
	require.NoError(t, l.LockContext(context.Background()))
	l.Unlock()
	require.Equal(t, 0, l.queuedWaiters())
}
