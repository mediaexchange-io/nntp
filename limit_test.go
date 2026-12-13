package nntp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

// waitTime is how long a test waits to conclude that something blocks.
const waitTime = 50 * time.Millisecond

// acquireAsync starts l.acquire in a goroutine and returns the channel its
// result arrives on.
func acquireAsync(l *limiter, ctx context.Context, closed <-chan struct{}) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- l.acquire(ctx, closed) }()
	return ch
}

// expectBlocked checks that nothing arrives on ch for waitTime.
func expectBlocked(t *testing.T, ch <-chan error) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("acquire returned %v, want it to wait", err)
	case <-time.After(waitTime):
	}
}

// expectResult waits for the result on ch and returns it.
func expectResult(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("acquire is still waiting")
		return nil
	}
}

func TestLimiterUnlimited(t *testing.T) {
	Assert := assert.With(t)

	var l limiter
	for range 100 {
		Assert.That(l.acquire(context.Background(), nil)).IsOk()
	}
	Assert.That(l.active).IsEqualTo(100)
	for range 100 {
		l.release()
	}
	Assert.That(l.active).IsEqualTo(0)
}

func TestLimiterWaitsForRelease(t *testing.T) {
	Assert := assert.With(t)

	var l limiter
	l.setLimit(2)
	Assert.That(l.acquire(context.Background(), nil)).IsOk()
	Assert.That(l.acquire(context.Background(), nil)).IsOk()

	third := acquireAsync(&l, context.Background(), nil)
	expectBlocked(t, third)
	l.release()
	Assert.That(expectResult(t, third)).IsOk()
	Assert.That(l.active).IsEqualTo(2)
}

func TestLimiterContext(t *testing.T) {
	Assert := assert.With(t)

	var l limiter
	l.setLimit(1)
	Assert.That(l.acquire(context.Background(), nil)).IsOk()

	ctx, cancel := context.WithCancel(context.Background())
	waiting := acquireAsync(&l, ctx, nil)
	expectBlocked(t, waiting)
	cancel()
	Assert.That(expectResult(t, waiting)).Wraps(context.Canceled)
	Assert.That(l.active).IsEqualTo(1)

	// A context that is already done fails only if the call would wait.
	Assert.That(l.acquire(ctx, nil)).Wraps(context.Canceled)
	l.release()
	Assert.That(l.acquire(ctx, nil)).IsOk()
}

func TestLimiterClosed(t *testing.T) {
	Assert := assert.With(t)

	var l limiter
	l.setLimit(1)
	Assert.That(l.acquire(context.Background(), nil)).IsOk()

	closed := make(chan struct{})
	waiting := acquireAsync(&l, context.Background(), closed)
	expectBlocked(t, waiting)
	close(closed)
	err := expectResult(t, waiting)
	Assert.That(errors.Is(err, ErrClosed)).IsTrue()
	Assert.That(l.active).IsEqualTo(1)
}

func TestLimiterRaise(t *testing.T) {
	Assert := assert.With(t)

	var l limiter
	l.setLimit(1)
	Assert.That(l.acquire(context.Background(), nil)).IsOk()
	first := acquireAsync(&l, context.Background(), nil)
	second := acquireAsync(&l, context.Background(), nil)
	expectBlocked(t, first)

	// Raising the limit wakes the callers that now fit.
	l.setLimit(3)
	Assert.That(expectResult(t, first)).IsOk()
	Assert.That(expectResult(t, second)).IsOk()

	// Removing it wakes everyone.
	l.setLimit(3)
	fourth := acquireAsync(&l, context.Background(), nil)
	expectBlocked(t, fourth)
	l.setLimit(0)
	Assert.That(expectResult(t, fourth)).IsOk()
	Assert.That(l.active).IsEqualTo(4)
}

func TestLimiterLower(t *testing.T) {
	Assert := assert.With(t)

	var l limiter
	for range 3 {
		Assert.That(l.acquire(context.Background(), nil)).IsOk()
	}
	// Lowering the limit below the slots held holds back new callers until
	// enough are released.
	l.setLimit(2)
	waiting := acquireAsync(&l, context.Background(), nil)
	expectBlocked(t, waiting)
	l.release()
	expectBlocked(t, waiting)
	l.release()
	Assert.That(expectResult(t, waiting)).IsOk()
	Assert.That(l.active).IsEqualTo(2)
}

func TestSetMaxDownloads(t *testing.T) {
	Assert := assert.With(t)

	Assert.That(MaxDownloads()).IsEqualTo(0)
	setMaxDownloads(t, 4)
	Assert.That(MaxDownloads()).IsEqualTo(4)
	SetMaxDownloads(-3)
	Assert.That(MaxDownloads()).IsEqualTo(0)
}

// getActive returns the number of slots held.
func (l *limiter) getActive() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active
}
