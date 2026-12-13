package nntp

import (
	"context"
	"sync"
)

// downloads limits the Article and Body calls in progress across every
// Client in the process. SetMaxDownloads sets its limit.
var downloads limiter

// SetMaxDownloads sets the most Article and Body downloads that may run at
// the same time across all Clients in the process. A call that would exceed
// it waits, until a download ends, its context is done or its Client is
// closed. n <= 0 removes the limit, which is the default.
//
// It applies on top of each Client's own limit, set with WithMaxDownloads.
// It may be called at any time: lowering it never interrupts downloads in
// progress, it only holds back new ones until fewer than n are running.
// Authenticate is not a download and is not counted.
func SetMaxDownloads(n int) {
	downloads.setLimit(n)
}

// MaxDownloads returns the limit set by SetMaxDownloads, 0 if there is none.
func MaxDownloads() int {
	return downloads.getLimit()
}

// limiter is a counting semaphore whose size can change while it is in use.
// The zero value is unlimited.
type limiter struct {
	mu sync.Mutex
	// limit is the most slots that may be held at once; <= 0 is unlimited.
	limit int
	// active is the number of slots held. It may exceed limit after the
	// limit is lowered.
	active int
	// freed is closed, and replaced, when a slot frees or the limit
	// changes, to wake the callers waiting in acquire. It is nil until
	// someone waits.
	freed chan struct{}
}

// acquire takes a slot, waiting for one if the limit is reached. It returns
// ctx's error if ctx is done first, or ErrClosed if closed is closed first.
func (l *limiter) acquire(ctx context.Context, closed <-chan struct{}) error {
	for {
		l.mu.Lock()
		if l.limit <= 0 || l.active < l.limit {
			l.active++
			l.mu.Unlock()
			return nil
		}
		if l.freed == nil {
			l.freed = make(chan struct{})
		}
		freed := l.freed
		l.mu.Unlock()

		select {
		case <-freed:
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return ErrClosed
		}
	}
}

// release gives back a slot taken by acquire.
func (l *limiter) release() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active--
	l.wake()
}

func (l *limiter) setLimit(n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.limit = max(n, 0)
	l.wake()
}

func (l *limiter) getLimit() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

// wake wakes every caller waiting in acquire, so that they check again.
// l.mu must be held.
func (l *limiter) wake() {
	if l.freed != nil {
		close(l.freed)
		l.freed = nil
	}
}
