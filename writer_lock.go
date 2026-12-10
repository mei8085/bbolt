package bbolt

import (
	"container/list"
	"context"
	"sync"
)

// writerLock is the exclusive lock that serializes read-write transactions.
//
// It behaves like a sync.Mutex for callers that use Lock/Unlock, but a waiter
// queued behind the current writer can withdraw via LockContext when its
// context is canceled or its deadline expires. Waiters are granted ownership
// in FIFO order, so a successor writer always makes progress once the current
// writer releases the lock.
//
// There is no goroutine associated with a waiter: the waiting goroutine parks
// on a channel that the releasing owner closes directly. A canceled waiter is
// removed from the queue under the lock's internal mutex, so leaving the queue
// leaves no entry (and no transaction resource) behind.
//
// A writerLock is a zero-value ready-to-use and must not be copied after use.
type writerLock struct {
	mu   sync.Mutex
	held bool

	// waiters holds *writerLockWaiter values in queue order. While the lock
	// is held, ownership is transferred directly to the front waiter on
	// Unlock without an intermediate unlocked state.
	waiters list.List
}

// writerLockWaiter represents one queued LockContext acquisition.
type writerLockWaiter struct {
	// ready is closed when ownership of the lock has been transferred to
	// this waiter.
	ready chan struct{}

	// granted is guarded by writerLock.mu and is set when the waiter has
	// been granted ownership and removed from the queue.
	granted bool

	// elem is the waiter's element in writerLock.waiters.
	elem *list.Element
}

// Lock acquires the writer lock, blocking until it becomes available.
//
// It is equivalent to sync.Mutex.Lock and must be paired with a call to
// Unlock by the same owner.
func (l *writerLock) Lock() {
	if err := l.LockContext(context.Background()); err != nil {
		// context.Background is never canceled, so this is unreachable.
		panic("bbolt: writerLock.Lock failed: " + err.Error())
	}
}

// LockContext acquires the writer lock, honoring ctx while the caller is
// waiting in the queue.
//
// A nil context is treated as context.Background. If ctx is canceled or its
// deadline expires before ownership is granted, LockContext returns the
// context error and the waiter is removed from the queue without taking
// ownership. If cancellation races with the grant and the grant wins, the
// caller is considered the owner for an instant and the lock is released
// immediately and handed to the next waiter; the context error is still
// returned, so a canceled caller never keeps the lock and can therefore
// never start or commit a transaction.
//
// On success LockContext returns nil and the caller owns the lock until
// Unlock is called.
func (l *writerLock) LockContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	l.mu.Lock()
	// Fast path: the lock is free and nobody is queued.
	if !l.held && l.waiters.Len() == 0 {
		l.held = true
		l.mu.Unlock()
		return nil
	}

	w := &writerLockWaiter{ready: make(chan struct{})}
	w.elem = l.waiters.PushBack(w)
	l.mu.Unlock()

	select {
	case <-w.ready:
		// Ownership was transferred to us by the previous owner's Unlock.
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		if w.granted {
			// The grant happened concurrently and won the race. We own the
			// lock now; release it on behalf of the canceled caller so the
			// next waiter (or a future fast-path acquirer) can proceed.
			l.releaseLocked()
			l.mu.Unlock()
			return ctx.Err()
		}
		// The grant did not happen: withdraw from the queue.
		l.waiters.Remove(w.elem)
		l.mu.Unlock()
		return ctx.Err()
	}
}

// Unlock releases the writer lock and transfers ownership to the longest
// waiting waiter, if any is queued.
func (l *writerLock) Unlock() {
	l.mu.Lock()
	l.releaseLocked()
	l.mu.Unlock()
}

// releaseLocked transfers ownership to the front waiter or marks the lock
// free when the queue is empty. The caller must hold l.mu.
func (l *writerLock) releaseLocked() {
	if l.waiters.Len() == 0 {
		l.held = false
		return
	}

	elem := l.waiters.Front()
	w := elem.Value.(*writerLockWaiter)
	l.waiters.Remove(elem)
	w.granted = true
	close(w.ready)
	// l.held remains true: ownership moves directly from the releasing
	// owner to w without the lock ever being observed as free.
}

// queuedWaiters returns the number of waiters currently in the queue. It is
// intended for white-box tests and diagnostics.
func (l *writerLock) queuedWaiters() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.waiters.Len()
}

// heldByOwner reports whether the lock is currently held. It is intended for
// white-box tests and diagnostics.
func (l *writerLock) heldByOwner() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held
}
