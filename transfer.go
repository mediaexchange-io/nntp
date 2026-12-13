package nntp

import (
	"context"
	"math"
	"sync"
	"time"
)

// UnknownETA is the TransferStats.ETA of a transfer whose remaining time
// cannot be estimated yet.
const UnknownETA time.Duration = -1

// Transfer groups the Article and Body calls that download the parts of one
// multi-part file, such as the segments of a file in an NZB, so that their
// speed and progress can be followed together. Create one with NewTransfer,
// tag each part's call with WithTransfer, and poll Stats.
//
// A Transfer is safe for concurrent use. Its calls may run on several
// Clients, for example when a part missing from one server is fetched from
// another.
type Transfer struct {
	name  string
	parts int
	bytes int64

	// mu guards the fields below.
	mu sync.Mutex

	// m counts the bytes received by the Transfer's calls.
	m meter

	// started is when the first call began, and finished when the
	// Transfer completed. Each is zero until then.
	started, finished time.Time

	// done holds the message-IDs downloaded successfully.
	done map[string]struct{}

	// completed is the bytes of the parts in done, and inflight the bytes
	// received so far by the calls in progress.
	completed, inflight int64

	// failed counts the calls that returned an error, and active the calls
	// holding a connection.
	failed, active int
}

// TransferStats is a snapshot of a Transfer. Transfer.Stats returns one.
type TransferStats struct {
	// Name is the name given to NewTransfer.
	Name string

	// Parts is the number of parts given to NewTransfer, 0 if unknown.
	// PartsDone is the number of distinct message-IDs downloaded
	// successfully.
	Parts, PartsDone int

	// Failed is the number of calls that returned an error. A part whose
	// download failed may be downloaded again, so Failed is not the number
	// of missing parts.
	Failed int

	// Active is the number of the Transfer's calls downloading, that is,
	// holding a connection.
	Active int

	// Bytes is the number of article bytes the Transfer's calls have
	// received, counted as GlobalStats.Bytes is, including those of calls
	// that failed partway. TotalBytes is the size given to NewTransfer, 0
	// if unknown.
	Bytes, TotalBytes int64

	// Rate is the current download speed, in bytes per second, averaged
	// over the last 5 seconds; 0 once Done. AverageRate is Bytes divided by
	// Elapsed.
	Rate, AverageRate float64

	// Started is when the first call began, including its wait for a free
	// connection. Finished is when the Transfer completed. Each is zero
	// until then.
	Started, Finished time.Time

	// Elapsed is the time since Started, or, once Done, the total time the
	// Transfer took: from Started to Finished.
	Elapsed time.Duration

	// ETA is the estimated time until the Transfer completes, at the
	// current Rate. It is 0 once Done, and UnknownETA if there is no data to
	// estimate it from: before any part completes when the size is not
	// known, or while no data arrives.
	ETA time.Duration

	// Done reports whether the Transfer is complete: every part has been
	// downloaded, or Finish was called.
	Done bool
}

// NewTransfer returns a Transfer for a file named name, made of parts parts
// totalling bytes bytes, as an NZB file lists them. A value that is 0 or
// less means it is not known.
//
// The Transfer completes when parts distinct message-IDs have been
// downloaded successfully, or when Finish is called. The size is used only
// to estimate the remaining time; without it, the estimate is based on the
// average size of the parts downloaded so far.
func NewTransfer(name string, parts int, bytes int64) *Transfer {
	return newTransfer(name, parts, bytes, time.Now)
}

func newTransfer(name string, parts int, bytes int64, now func() time.Time) *Transfer {
	return &Transfer{
		name:  name,
		parts: max(parts, 0),
		bytes: max(bytes, 0),
		m:     meter{now: now},
		done:  make(map[string]struct{}),
	}
}

// transferKey is the context key of the Transfer set by WithTransfer.
type transferKey struct{}

// WithTransfer returns a copy of ctx that tags the Article and Body calls
// given it as parts of t. A nil t returns ctx itself.
func WithTransfer(ctx context.Context, t *Transfer) context.Context {
	if t == nil {
		return ctx
	}
	return context.WithValue(ctx, transferKey{}, t)
}

// transferFrom returns the Transfer ctx carries, or nil.
func transferFrom(ctx context.Context) *Transfer {
	t, _ := ctx.Value(transferKey{}).(*Transfer)
	return t
}

// Name returns the name given to NewTransfer.
func (t *Transfer) Name() string { return t.name }

// Finish marks the Transfer complete, for example when some parts cannot be
// downloaded, or when the number of parts was not known. It stops Elapsed.
// A Transfer that is already complete is left as it is.
//
// Calls tagged with a complete Transfer still count in its Bytes, but do
// not change when it finished.
func (t *Transfer) Finish() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished.IsZero() {
		t.finished = t.m.now()
		if t.started.IsZero() {
			t.started = t.finished
		}
	}
}

// Stats returns the Transfer's current speed and progress.
func (t *Transfer) Stats() TransferStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.m.now()
	s := TransferStats{
		Name:       t.name,
		Parts:      t.parts,
		PartsDone:  len(t.done),
		Failed:     t.failed,
		Active:     t.active,
		Bytes:      t.m.total,
		TotalBytes: t.bytes,
		Started:    t.started,
		Finished:   t.finished,
		Done:       !t.finished.IsZero(),
		ETA:        UnknownETA,
	}
	if !t.started.IsZero() {
		end := now
		if s.Done {
			end = t.finished
		}
		s.Elapsed = max(end.Sub(t.started), 0)
	}
	if s.Elapsed > 0 {
		s.AverageRate = float64(s.Bytes) / s.Elapsed.Seconds()
	}
	if s.Done {
		s.ETA = 0
		return s
	}
	s.Rate = t.m.rate()
	if remaining, ok := t.remaining(); ok && s.Rate > 0 {
		// An ETA too long for a Duration, at a trickle of a rate, is
		// unknown: converting it would overflow.
		if ns := float64(remaining) / s.Rate * float64(time.Second); ns < math.MaxInt64 {
			s.ETA = time.Duration(ns)
		}
	}
	return s
}

// remaining estimates the bytes left to download, if it can. Progress is
// the bytes of the parts done and of the calls in progress: the bytes of
// failed calls do not count, since those parts will be downloaded again.
// t.mu must be held.
func (t *Transfer) remaining() (int64, bool) {
	progress := t.completed + t.inflight
	if t.bytes > 0 && progress < t.bytes {
		return t.bytes - progress, true
	}
	if t.parts > 0 && len(t.done) > 0 {
		total := int64(float64(t.completed) / float64(len(t.done)) * float64(t.parts))
		if total > progress {
			return total - progress, true
		}
	}
	return 0, false
}

// The methods below record the Transfer's calls. They do nothing on a nil
// Transfer, which is what untagged calls have.

// begin records that a call began.
func (t *Transfer) begin() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.started.IsZero() {
		t.started = t.m.now()
	}
}

// addBytes records n bytes received by a call in progress.
func (t *Transfer) addBytes(n int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.m.add(n)
	t.inflight += n
}

// callStarted and callEnded record that a call got a connection, and that
// it gave it back.
func (t *Transfer) callStarted() { t.addActive(1) }
func (t *Transfer) callEnded()   { t.addActive(-1) }

func (t *Transfer) addActive(d int) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active += d
}

// partEnded records the end of the call for the article id, which
// received n bytes and succeeded if ok, and completes the Transfer once
// every part has been downloaded.
func (t *Transfer) partEnded(id string, n int64, ok bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.inflight -= n
	if !ok {
		t.failed++
		return
	}
	if _, dup := t.done[id]; dup {
		return
	}
	t.done[id] = struct{}{}
	t.completed += n
	if t.parts > 0 && len(t.done) >= t.parts && t.finished.IsZero() {
		t.finished = t.m.now()
	}
}
