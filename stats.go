package nntp

import (
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// The rates are measured over a sliding window of rateBuckets buckets, each
// bucketWidth long.
const (
	bucketWidth = 250 * time.Millisecond
	rateBuckets = 20
	rateWindow  = rateBuckets * bucketWidth
)

// GlobalStats is a snapshot of the downloads of every Client in the process.
// Stats returns one.
type GlobalStats struct {
	// Bytes is the number of article bytes Article and Body have received
	// since the process started: the data that follows the status line,
	// without the dot-stuffing of the NNTP transfer encoding. It includes
	// the bytes of downloads that failed partway.
	Bytes int64

	// Rate is the current download speed, in bytes per second, averaged
	// over the last 5 seconds. It falls to 0 within 5 seconds once no data
	// arrives.
	Rate float64

	// Active is the number of Article and Body calls downloading, that is,
	// holding a connection. Calls waiting for a free connection are not
	// counted.
	Active int
}

// Stats returns the download speed and totals across every Client in the
// process. Poll it, for example once a second, to show the speed.
//
// To follow the parts of one multi-part download, tag them with
// WithTransfer and read Transfer.Stats.
func Stats() GlobalStats {
	return global.stats()
}

// global holds the statistics of every download in the process.
var global = &globalStats{m: meter{now: time.Now}}

type globalStats struct {
	// active counts the downloads holding a connection.
	active atomic.Int64

	mu sync.Mutex
	m  meter
}

func (g *globalStats) add(n int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.m.add(n)
}

func (g *globalStats) stats() GlobalStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return GlobalStats{
		Bytes:  g.m.total,
		Rate:   g.m.rate(),
		Active: int(g.active.Load()),
	}
}

// meter counts bytes and measures their rate over the last rateWindow. It
// is not safe for concurrent use: its owner must lock it.
type meter struct {
	// now returns the current time. It is time.Now except in tests.
	now func() time.Time

	// first is when the first bytes were added, zero until then. Buckets
	// are numbered by the bucketWidth intervals since first.
	first time.Time

	// buckets holds the bytes added in each of the last rateBuckets
	// buckets, bucket i at buckets[i%rateBuckets]. last is the number of
	// the newest one.
	buckets [rateBuckets]int64
	last    int64

	// total is the number of bytes ever added.
	total int64
}

// add records n bytes received now.
func (m *meter) add(n int64) {
	t := m.now()
	if m.first.IsZero() {
		m.first = t
	}
	i := m.advance(t)
	m.buckets[i%rateBuckets] += n
	m.total += n
}

// rate returns the bytes per second received over the last rateWindow, or
// since the first bytes if that is more recent.
func (m *meter) rate() float64 {
	if m.first.IsZero() {
		return 0
	}
	t := m.now()
	i := m.advance(t)
	var sum int64
	for _, b := range m.buckets {
		sum += b
	}
	if sum == 0 {
		return 0
	}
	// The window starts with the oldest bucket it holds, and ends now.
	oldest := max(i-rateBuckets+1, 0)
	span := t.Sub(m.first) - time.Duration(oldest)*bucketWidth
	span = max(span, bucketWidth)
	return float64(sum) / span.Seconds()
}

// advance makes the bucket for time t the newest, emptying the buckets it
// reuses, and returns its number. A time before the newest bucket's maps
// to it. first must be set.
func (m *meter) advance(t time.Time) int64 {
	i := int64(t.Sub(m.first) / bucketWidth)
	if i <= m.last {
		return m.last
	}
	if i-m.last >= rateBuckets {
		clear(m.buckets[:])
	} else {
		for j := m.last + 1; j <= i; j++ {
			m.buckets[j%rateBuckets] = 0
		}
	}
	m.last = i
	return i
}

// countingReader counts the bytes read through it in the global
// statistics, in its Transfer's (which may be nil), and in *n.
type countingReader struct {
	r  io.Reader
	tr *Transfer
	n  *int64
}

func (cr *countingReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	if n > 0 {
		global.add(int64(n))
		cr.tr.addBytes(int64(n))
		*cr.n += int64(n)
	}
	return n, err
}
