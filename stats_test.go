package nntp

import (
	"math"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

// fakeClock is a clock that moves only when the test advances it.
type fakeClock struct{ t time.Time }

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

// expectNear checks that got is within a millionth of want.
func expectNear(t *testing.T, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > math.Abs(want)*1e-6 {
		t.Errorf("got %v, want %v", got, want)
	}
}

// TestMeterZero checks a meter that has counted nothing.
func TestMeterZero(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	m := meter{now: clk.now}
	Assert.That(m.rate()).IsEqualTo(0.0)
	Assert.That(m.total).IsEqualTo(int64(0))
}

// TestMeterSteady checks the rate of a steady flow over more than a
// window.
func TestMeterSteady(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	m := meter{now: clk.now}
	for range 40 {
		m.add(1000)
		clk.advance(bucketWidth)
	}
	// 1000 bytes every 250 ms.
	expectNear(t, m.rate(), 4000)
	Assert.That(m.total).IsEqualTo(int64(40_000))
}

// TestMeterEarly checks that the rate is not underreported before a whole
// window has passed, and is finite right after the first bytes.
func TestMeterEarly(t *testing.T) {
	clk := newFakeClock()
	m := meter{now: clk.now}
	m.add(1000)
	// The span is never less than a bucket.
	expectNear(t, m.rate(), 4000)
	clk.advance(500 * time.Millisecond)
	m.add(1000)
	clk.advance(500 * time.Millisecond)
	expectNear(t, m.rate(), 2000)
}

// TestMeterDecay checks that old bytes leave the window, and that the rate
// falls to 0 once a window passes without data.
func TestMeterDecay(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	m := meter{now: clk.now}
	m.add(1000)
	clk.advance(2 * time.Second)
	m.add(1000)
	expectNear(t, m.rate(), 1000)

	// The first bucket has left the window; the second is still in it.
	clk.advance(4 * time.Second)
	expectNear(t, m.rate(), 1000/4.75)

	clk.advance(rateWindow)
	Assert.That(m.rate()).IsEqualTo(0.0)
	Assert.That(m.total).IsEqualTo(int64(2000))
}

// TestMeterLongGap checks that bytes from long ago do not count after a
// gap longer than the window.
func TestMeterLongGap(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	m := meter{now: clk.now}
	m.add(1000)
	clk.advance(time.Hour)
	m.add(500)
	expectNear(t, m.rate(), 500/4.75)
	Assert.That(m.total).IsEqualTo(int64(1500))
}

// TestMeterClockBackwards checks that a clock going backwards counts bytes
// in the newest bucket.
func TestMeterClockBackwards(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	m := meter{now: clk.now}
	m.add(1000)
	clk.advance(time.Second)
	m.add(1000)
	clk.advance(-2 * time.Second)
	m.add(1000)
	Assert.That(m.total).IsEqualTo(int64(3000))
	Assert.That(m.rate()).IsGreaterThan(0.0)
}
