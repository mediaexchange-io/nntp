package nntp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/textproto"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

// receive simulates a call of tr receiving 1000 bytes per second for a
// second, in two halves.
func receive(tr *Transfer, clk *fakeClock) {
	tr.addBytes(500)
	clk.advance(500 * time.Millisecond)
	tr.addBytes(500)
	clk.advance(500 * time.Millisecond)
}

// TestTransferETAFromBytes checks the estimate from the declared size.
func TestTransferETAFromBytes(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	tr := newTransfer("file.rar", 4, 4000, clk.now)
	s := tr.Stats()
	Assert.That(s.Name).IsEqualTo("file.rar")
	Assert.That(s.ETA).IsEqualTo(UnknownETA)
	Assert.That(s.Started.IsZero()).IsTrue()
	Assert.That(s.Elapsed).IsEqualTo(time.Duration(0))

	start := clk.now()
	tr.begin()
	tr.callStarted()
	receive(tr, clk)
	tr.callEnded()
	tr.partEnded("<a@x>", 1000, true)

	s = tr.Stats()
	Assert.That(s.Parts).IsEqualTo(4)
	Assert.That(s.PartsDone).IsEqualTo(1)
	Assert.That(s.Bytes).IsEqualTo(int64(1000))
	Assert.That(s.TotalBytes).IsEqualTo(int64(4000))
	Assert.That(s.Started).IsEqualTo(start)
	Assert.That(s.Elapsed).IsEqualTo(time.Second)
	expectNear(t, s.Rate, 1000)
	expectNear(t, s.AverageRate, 1000)
	Assert.That(s.ETA).IsEqualTo(3 * time.Second)
	Assert.That(s.Done).IsFalse()

	// Bytes of a call in progress count as progress.
	tr.addBytes(1000)
	s = tr.Stats()
	expectNear(t, s.Rate, 2000)
	Assert.That(s.ETA).IsEqualTo(time.Second)
}

// TestTransferETAFromParts checks the estimate from the average part size
// when the size is not known, or is smaller than what has arrived.
func TestTransferETAFromParts(t *testing.T) {
	for name, size := range map[string]int64{"unknown size": 0, "size too small": 1000} {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			clk := newFakeClock()
			tr := newTransfer("file.rar", 4, size, clk.now)
			tr.begin()
			receive(tr, clk)
			if size == 0 {
				// No part done yet: nothing to estimate from.
				Assert.That(tr.Stats().ETA).IsEqualTo(UnknownETA)
			}
			tr.partEnded("<a@x>", 1000, true)
			// 4 parts of 1000 bytes, 1000 received, at 1000 bytes/s.
			Assert.That(tr.Stats().ETA).IsEqualTo(3 * time.Second)

			tr.addBytes(500)
			// 1500 received, at 1500 bytes/s.
			remaining, rate := 2500.0, 1500.0
			Assert.That(tr.Stats().ETA).IsEqualTo(time.Duration(remaining / rate * float64(time.Second)))
		})
	}
}

// TestTransferStalled checks that there is no estimate while no data
// arrives, or once more than the estimate has arrived.
func TestTransferStalled(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	tr := newTransfer("file.rar", 2, 4000, clk.now)
	tr.begin()
	receive(tr, clk)
	Assert.That(tr.Stats().ETA).IsEqualTo(3 * time.Second)
	clk.advance(rateWindow)
	s := tr.Stats()
	Assert.That(s.Rate).IsEqualTo(0.0)
	Assert.That(s.ETA).IsEqualTo(UnknownETA)

	// More than the size, and than the estimate from the parts done, has
	// arrived.
	tr = newTransfer("file.rar", 2, 1000, clk.now)
	tr.begin()
	receive(tr, clk)
	tr.partEnded("<a@x>", 1000, true)
	receive(tr, clk)
	s = tr.Stats()
	Assert.That(s.Rate).IsGreaterThan(0.0)
	Assert.That(s.ETA).IsEqualTo(UnknownETA)
}

// TestTransferETAOverflow checks that an ETA too long for a Duration is
// unknown rather than overflowing.
func TestTransferETAOverflow(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	tr := newTransfer("file.rar", 2, 1<<62, clk.now)
	tr.begin()
	receive(tr, clk)
	s := tr.Stats()
	Assert.That(s.Rate).IsGreaterThan(0.0)
	Assert.That(s.ETA).IsEqualTo(UnknownETA)
}

// TestTransferComplete checks that a Transfer completes once its parts are
// downloaded, that a part downloaded twice counts once, and that the
// completed Transfer's time stops.
func TestTransferComplete(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	tr := newTransfer("file.rar", 2, 0, clk.now)
	tr.begin()
	receive(tr, clk)
	tr.partEnded("<a@x>", 1000, true)
	receive(tr, clk)
	tr.partEnded("<a@x>", 1000, true)
	s := tr.Stats()
	Assert.That(s.PartsDone).IsEqualTo(1)
	Assert.That(s.Done).IsFalse()
	// The duplicate's bytes do not count as progress: 2000 bytes are
	// estimated, 1000 done.
	Assert.That(s.ETA).IsEqualTo(time.Second)

	receive(tr, clk)
	tr.partEnded("<b@x>", 1000, true)
	finished := clk.now()
	s = tr.Stats()
	Assert.That(s.PartsDone).IsEqualTo(2)
	Assert.That(s.Done).IsTrue()
	Assert.That(s.Finished).IsEqualTo(finished)
	Assert.That(s.Elapsed).IsEqualTo(3 * time.Second)
	Assert.That(s.Rate).IsEqualTo(0.0)
	expectNear(t, s.AverageRate, 1000)
	Assert.That(s.ETA).IsEqualTo(time.Duration(0))

	// Time stops, and a late call does not change when it finished.
	clk.advance(time.Minute)
	tr.begin()
	tr.addBytes(100)
	tr.partEnded("<c@x>", 100, true)
	tr.Finish()
	s = tr.Stats()
	Assert.That(s.Bytes).IsEqualTo(int64(3100))
	Assert.That(s.Finished).IsEqualTo(finished)
	Assert.That(s.Elapsed).IsEqualTo(3 * time.Second)
}

// TestTransferFailed checks that failed calls are counted, and that their
// bytes count as received but not as progress.
func TestTransferFailed(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	tr := newTransfer("file.rar", 2, 3000, clk.now)
	tr.begin()
	tr.callStarted()
	receive(tr, clk)
	tr.callEnded()
	tr.partEnded("<a@x>", 1000, false)
	s := tr.Stats()
	Assert.That(s.Failed).IsEqualTo(1)
	Assert.That(s.PartsDone).IsEqualTo(0)
	Assert.That(s.Bytes).IsEqualTo(int64(1000))
	Assert.That(s.ETA).IsEqualTo(3 * time.Second)

	// The part is downloaded again, successfully.
	receive(tr, clk)
	tr.partEnded("<a@x>", 1000, true)
	s = tr.Stats()
	Assert.That(s.Failed).IsEqualTo(1)
	Assert.That(s.PartsDone).IsEqualTo(1)
	Assert.That(s.Bytes).IsEqualTo(int64(2000))
	// 2000 bytes left at 1000 bytes/s.
	Assert.That(s.ETA).IsEqualTo(2 * time.Second)

	// A call that failed before receiving anything.
	tr.partEnded("<b@x>", 0, false)
	Assert.That(tr.Stats().Failed).IsEqualTo(2)
}

// TestTransferFinish checks that Finish completes a Transfer whose number
// of parts is not known, once.
func TestTransferFinish(t *testing.T) {
	Assert := assert.With(t)

	clk := newFakeClock()
	tr := newTransfer("file.rar", 0, 0, clk.now)
	tr.begin()
	receive(tr, clk)
	tr.partEnded("<a@x>", 1000, true)
	s := tr.Stats()
	Assert.That(s.Done).IsFalse()
	Assert.That(s.ETA).IsEqualTo(UnknownETA)

	tr.Finish()
	finished := clk.now()
	clk.advance(time.Second)
	tr.Finish()
	s = tr.Stats()
	Assert.That(s.Done).IsTrue()
	Assert.That(s.Finished).IsEqualTo(finished)
	Assert.That(s.Elapsed).IsEqualTo(time.Second)
	Assert.That(s.ETA).IsEqualTo(time.Duration(0))
	Assert.That(s.Rate).IsEqualTo(0.0)

	// Finished before it started.
	tr = newTransfer("empty", 0, 0, clk.now)
	tr.Finish()
	s = tr.Stats()
	Assert.That(s.Done).IsTrue()
	Assert.That(s.Started).IsEqualTo(clk.now())
	Assert.That(s.Elapsed).IsEqualTo(time.Duration(0))
	Assert.That(s.AverageRate).IsEqualTo(0.0)
}

// TestTransferActive checks the count of calls holding a connection.
func TestTransferActive(t *testing.T) {
	Assert := assert.With(t)

	tr := NewTransfer("file.rar", 2, 0)
	tr.callStarted()
	tr.callStarted()
	Assert.That(tr.Stats().Active).IsEqualTo(2)
	tr.callEnded()
	Assert.That(tr.Stats().Active).IsEqualTo(1)
}

// TestNewTransferInvalid checks that negative sizes are taken as unknown.
func TestNewTransferInvalid(t *testing.T) {
	Assert := assert.With(t)

	tr := NewTransfer("file.rar", -1, -5)
	Assert.That(tr.Name()).IsEqualTo("file.rar")
	s := tr.Stats()
	Assert.That(s.Parts).IsEqualTo(0)
	Assert.That(s.TotalBytes).IsEqualTo(int64(0))
	Assert.That(s.ETA).IsEqualTo(UnknownETA)
}

// TestTransferNil checks that untagged calls, which have a nil Transfer,
// record nothing.
func TestTransferNil(t *testing.T) {
	Assert := assert.With(t)

	var tr *Transfer
	tr.begin()
	tr.callStarted()
	tr.addBytes(10)
	tr.callEnded()
	tr.partEnded("<a@x>", 10, true)

	ctx := context.Background()
	Assert.That(WithTransfer(ctx, nil) == ctx).IsTrue()
	Assert.That(transferFrom(ctx) == nil).IsTrue()
	tr = NewTransfer("file.rar", 1, 0)
	Assert.That(transferFrom(WithTransfer(ctx, tr)) == tr).IsTrue()
}

// TestTransferDownloads checks the statistics of tagged and untagged
// downloads running at once.
func TestTransferDownloads(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	c := dialTest(t, addr, WithMaxDownloads(3))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	before := Stats()
	tr := NewTransfer("file.rar", 3, 0)
	results := startDownloads(c, WithTransfer(ctx, tr), ids("p", 3)...)
	g.waitStarted(t, 3)
	s := tr.Stats()
	Assert.That(s.Active).IsEqualTo(3)
	Assert.That(s.Started.IsZero()).IsFalse()
	Assert.That(s.Done).IsFalse()
	Assert.That(Stats().Active).IsEqualTo(before.Active + 3)

	g.open()
	var want int64
	for _, d := range collect(t, results, 3) {
		Assert.That(d.err).IsOk()
		want += int64(len(d.body))
	}
	s = tr.Stats()
	Assert.That(s.Active).IsEqualTo(0)
	Assert.That(s.PartsDone).IsEqualTo(3)
	Assert.That(s.Failed).IsEqualTo(0)
	Assert.That(s.Done).IsTrue()
	Assert.That(s.Bytes).IsEqualTo(want)
	Assert.That(s.Elapsed).IsGreaterThan(time.Duration(0))
	Assert.That(s.ETA).IsEqualTo(time.Duration(0))
	after := Stats()
	Assert.That(after.Active).IsEqualTo(before.Active)
	Assert.That(after.Bytes - before.Bytes).IsEqualTo(want)
	Assert.That(after.Rate).IsGreaterThan(0.0)

	// The total time stops once the Transfer completes.
	time.Sleep(10 * time.Millisecond)
	Assert.That(tr.Stats().Elapsed).IsEqualTo(s.Elapsed)

	// An untagged download counts only in the global statistics.
	var buf bytes.Buffer
	n, err := c.Body(ctx, "untagged@test", &buf)
	Assert.That(err).IsOk()
	Assert.That(Stats().Bytes - after.Bytes).IsEqualTo(n)
	Assert.That(tr.Stats().Bytes).IsEqualTo(want)
}

// TestTransferWriterError checks that the rest of an article read after
// the writer fails is counted, and that the call counts as failed.
func TestTransferWriterError(t *testing.T) {
	Assert := assert.With(t)

	line := "0123456789abcdef0123456789abcdef"
	data := strings.Repeat(line+"\r\n", 4096) + ".\r\n"
	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectFetch(t, tc, fetchMethods[1], testMessageID, data)
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)
	before := Stats()
	tr := NewTransfer("file.rar", 1, 0)
	_, err := c.Body(WithTransfer(context.Background(), tr), testMessageID, &failingWriter{limit: 1000})
	Assert.That(err).Wraps(errWriteFailed)

	want := int64(len(line)+1) * 4096
	s := tr.Stats()
	Assert.That(s.Bytes).IsEqualTo(want)
	Assert.That(s.Failed).IsEqualTo(1)
	Assert.That(s.PartsDone).IsEqualTo(0)
	Assert.That(s.Done).IsFalse()
	Assert.That(Stats().Bytes - before.Bytes).IsEqualTo(want)
}

// TestTransferNoSuchArticle checks that a failure reply counts as a failed
// call, and that a message-ID that cannot be sent is not counted.
func TestTransferNoSuchArticle(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		if expectLine(t, tc, "BODY "+testMessageID) {
			_ = tc.PrintfLine("430 No Such Article")
		}
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)
	tr := NewTransfer("file.rar", 1, 0)
	ctx := WithTransfer(context.Background(), tr)

	_, err := c.Body(ctx, "<bad", io.Discard)
	Assert.That(err).Wraps(ErrInvalidMessageID)
	s := tr.Stats()
	Assert.That(s.Started.IsZero()).IsTrue()
	Assert.That(s.Failed).IsEqualTo(0)

	_, err = c.Body(ctx, testMessageID, io.Discard)
	Assert.That(err).IsErrorAs(new(*Error))
	s = tr.Stats()
	Assert.That(s.Started.IsZero()).IsFalse()
	Assert.That(s.Failed).IsEqualTo(1)
	Assert.That(s.Bytes).IsEqualTo(int64(0))
	Assert.That(s.Done).IsFalse()
}

func ExampleTransfer() {
	ctx := context.Background()
	client, err := Dial(ctx, "news.example:563", WithTLS(nil), WithMaxDownloads(8))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()

	// The segments of one file, as an NZB file lists them.
	segments := []struct {
		id    string
		bytes int64
	}{
		{"part1of2.abc@news.example", 768000},
		{"part2of2.abc@news.example", 512000},
	}
	var size int64
	for _, s := range segments {
		size += s.bytes
	}
	tr := NewTransfer("file.rar", len(segments), size)
	tctx := WithTransfer(ctx, tr)

	var wg sync.WaitGroup
	for _, s := range segments {
		wg.Go(func() {
			var buf bytes.Buffer
			if _, err := client.Body(tctx, s.id, &buf); err != nil {
				fmt.Println(err)
				return
			}
			// decode buf
		})
	}
	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s := tr.Stats()
			fmt.Printf("%s: %d/%d parts, %.1f MB/s, ETA %v; all downloads: %.1f MB/s\n",
				s.Name, s.PartsDone, s.Parts, s.Rate/1e6, s.ETA.Round(time.Second), Stats().Rate/1e6)
		case <-finished:
			// Complete it even if some parts failed.
			tr.Finish()
			s := tr.Stats()
			fmt.Printf("%s: %d bytes in %v (%.1f MB/s)\n",
				s.Name, s.Bytes, s.Elapsed.Round(time.Millisecond), s.AverageRate/1e6)
			return
		}
	}
}
