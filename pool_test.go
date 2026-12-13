package nntp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/textproto"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

// gate is the state of fake servers that hold each BODY download until
// the test lets them go, so that the test can see how many run at once.
type gate struct {
	// started receives the message-ID of each download as the server
	// starts serving it.
	started chan string
	// release is closed by open to let the downloads finish.
	release chan struct{}
	once    sync.Once

	mu            sync.Mutex
	current, peak int
	// log holds the lines each connection received, by connection number.
	log map[int][]string
}

func newGate() *gate {
	return &gate{
		started: make(chan string, 100),
		release: make(chan struct{}),
		log:     make(map[int][]string),
	}
}

// open lets every download, current and later, finish. Call it, with
// defer, before the test ends, so that the fake servers can return.
func (g *gate) open() { g.once.Do(func() { close(g.release) }) }

// peakDownloads returns the most downloads served at the same time.
func (g *gate) peakDownloads() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.peak
}

// lines returns the lines connection i received.
func (g *gate) lines(i int) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.log[i]...)
}

// serve is a fake server handler: it greets, accepts any login, and
// answers each BODY with "body of <id>" once the gate opens, until QUIT.
func (g *gate) serve(t *testing.T, i int, tc *textproto.Conn) {
	greet(tc)
	for {
		line, err := tc.ReadLine()
		if err != nil {
			return
		}
		g.mu.Lock()
		g.log[i] = append(g.log[i], line)
		g.mu.Unlock()
		switch {
		case line == "QUIT":
			_ = tc.PrintfLine("205 bye")
			return
		case strings.HasPrefix(line, "AUTHINFO USER "):
			_ = tc.PrintfLine("381 Password required")
		case strings.HasPrefix(line, "AUTHINFO PASS "):
			_ = tc.PrintfLine("281 Authentication accepted")
		case strings.HasPrefix(line, "BODY "):
			id := strings.TrimPrefix(line, "BODY ")
			g.mu.Lock()
			g.current++
			g.peak = max(g.peak, g.current)
			g.mu.Unlock()
			g.started <- id
			<-g.release
			g.mu.Lock()
			g.current--
			g.mu.Unlock()
			_ = tc.PrintfLine("222 0 %s", id)
			_ = tc.PrintfLine("body of %s", id)
			_ = tc.PrintfLine(".")
		default:
			t.Errorf("server: unexpected line %q", line)
			return
		}
	}
}

// waitStarted waits for n downloads to start on the gate's servers.
func (g *gate) waitStarted(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case <-g.started:
		case <-time.After(2 * time.Second):
			t.Fatal("a download did not start")
		}
	}
}

// expectNoStart checks that no further download starts for waitTime.
func (g *gate) expectNoStart(t *testing.T) {
	t.Helper()
	select {
	case id := <-g.started:
		t.Fatalf("download of %s started, want it to wait", id)
	case <-time.After(waitTime):
	}
}

// download is the result of a Body call.
type download struct {
	id   string
	body string
	err  error
}

// startDownloads calls c.Body for each id in its own goroutine, with ctx,
// and returns the channel the results arrive on.
func startDownloads(c *Client, ctx context.Context, ids ...string) <-chan download {
	results := make(chan download, len(ids))
	for _, id := range ids {
		go func() {
			var buf bytes.Buffer
			_, err := c.Body(ctx, id, &buf)
			results <- download{id, buf.String(), err}
		}()
	}
	return results
}

// collect waits for n results.
func collect(t *testing.T, results <-chan download, n int) []download {
	t.Helper()
	var got []download
	for range n {
		select {
		case d := <-results:
			got = append(got, d)
		case <-time.After(5 * time.Second):
			t.Fatal("a download did not finish")
		}
	}
	return got
}

// ids returns n message-IDs.
func ids(prefix string, n int) []string {
	var s []string
	for i := range n {
		s = append(s, fmt.Sprintf("%s%d@test", prefix, i))
	}
	return s
}

// TestMaxDownloads checks that a Client runs up to its limit of downloads
// at once, each on its own connection, and that the rest wait.
func TestMaxDownloads(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	dialer := &recordingDialer{}
	c := dialTest(t, addr, WithMaxDownloads(3), WithDialer(dialer))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := startDownloads(c, ctx, ids("a", 5)...)
	g.waitStarted(t, 3)
	g.expectNoStart(t)
	Assert.That(g.peakDownloads()).IsEqualTo(3)
	Assert.That(openConns(c)).IsEqualTo(3)

	g.open()
	for _, d := range collect(t, results, 5) {
		Assert.That(d.err).IsOk()
		Assert.That(d.body).IsEqualTo("body of <" + d.id + ">\n")
	}
	Assert.That(g.peakDownloads()).IsEqualTo(3)
	Assert.That(dialer.calls()).IsEqualTo(3)
	Assert.That(openConns(c)).IsEqualTo(3)
}

// TestWithMaxDownloadsInvalid checks that values below 1 are ignored.
func TestWithMaxDownloadsInvalid(t *testing.T) {
	Assert := assert.With(t)

	c := &Client{maxDownloads: 1}
	WithMaxDownloads(0)(c)
	WithMaxDownloads(-1)(c)
	Assert.That(c.maxDownloads).IsEqualTo(1)
	WithMaxDownloads(4)(c)
	WithMaxDownloads(0)(c)
	Assert.That(c.maxDownloads).IsEqualTo(4)
}

// TestGlobalMaxDownloads checks that SetMaxDownloads limits downloads
// across Clients, and that Authenticate is not held back by it.
func TestGlobalMaxDownloads(t *testing.T) {
	Assert := assert.With(t)
	setMaxDownloads(t, 2)

	g := newGate()
	defer g.open()
	serve := func(i int, tc *textproto.Conn) { g.serve(t, i, tc) }
	c1 := dialTest(t, fakeServerN(t, nil, 2, serve), WithMaxDownloads(2))
	c2 := dialTest(t, fakeServerN(t, nil, 2, serve), WithMaxDownloads(2))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r1 := startDownloads(c1, ctx, ids("one", 2)...)
	r2 := startDownloads(c2, ctx, ids("two", 2)...)
	g.waitStarted(t, 2)
	g.expectNoStart(t)
	Assert.That(g.peakDownloads()).IsEqualTo(2)

	// Logging in is not a download.
	c3 := dialTest(t, fakeServer(t, nil, func(tc *textproto.Conn) { g.serve(t, 0, tc) }))
	Assert.That(c3.Authenticate(ctx, testUser, testPassword)).IsOk()

	g.open()
	for _, d := range append(collect(t, r1, 2), collect(t, r2, 2)...) {
		Assert.That(d.err).IsOk()
		Assert.That(d.body).IsEqualTo("body of <" + d.id + ">\n")
	}
	Assert.That(g.peakDownloads()).IsEqualTo(2)
}

// TestGlobalMaxDownloadsRaised checks that raising the global limit lets
// waiting downloads start.
func TestGlobalMaxDownloadsRaised(t *testing.T) {
	Assert := assert.With(t)
	setMaxDownloads(t, 1)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	c := dialTest(t, addr, WithMaxDownloads(3))

	results := startDownloads(c, context.Background(), ids("a", 3)...)
	g.waitStarted(t, 1)
	g.expectNoStart(t)
	SetMaxDownloads(3)
	g.waitStarted(t, 2)
	Assert.That(g.peakDownloads()).IsEqualTo(3)

	g.open()
	for _, d := range collect(t, results, 3) {
		Assert.That(d.err).IsOk()
	}
}

// TestNewConnectionsLogIn checks that connections opened after
// Authenticate log in before their first download.
func TestNewConnectionsLogIn(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	c := dialTest(t, addr, WithMaxDownloads(2))
	Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()

	results := startDownloads(c, context.Background(), ids("a", 2)...)
	g.waitStarted(t, 2)
	g.open()
	for _, d := range collect(t, results, 2) {
		Assert.That(d.err).IsOk()
	}
	for i := range 2 {
		lines := g.lines(i)
		Assert.That(len(lines)).IsEqualTo(3)
		stopOnFailure(t)
		Assert.That(lines[0]).IsEqualTo("AUTHINFO USER " + testUser)
		Assert.That(lines[1]).IsEqualTo("AUTHINFO PASS " + testPassword)
		Assert.That(lines[2]).HasPrefix("BODY <a")
	}
}

// TestNewConnectionLoginRejected checks that a download whose new
// connection fails to log in returns the server's reply and closes that
// connection, and that the other downloads are not affected.
func TestNewConnectionLoginRejected(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) {
		if i == 0 {
			g.serve(t, i, tc)
			return
		}
		greet(tc)
		if expectLine(t, tc, "AUTHINFO USER "+testUser) {
			_ = tc.PrintfLine("502 Too many connections")
		}
		// Closed without QUIT.
		waitForClose(tc)
	})
	dialer := &recordingDialer{}
	c := dialTest(t, addr, WithMaxDownloads(2), WithDialer(dialer))
	Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()

	first := startDownloads(c, context.Background(), "first@test")
	g.waitStarted(t, 1)

	_, err := c.Body(context.Background(), "second@test", io.Discard)
	var nntpErr *Error
	Assert.That(err).IsErrorAs(&nntpErr)
	stopOnFailure(t)
	Assert.That(nntpErr.Code).IsEqualTo(StatusPermanentlyUnavailable)
	Assert.That(openConns(c)).IsEqualTo(1)

	g.open()
	d := collect(t, first, 1)[0]
	Assert.That(d.err).IsOk()
	Assert.That(d.body).IsEqualTo("body of <first@test>\n")

	// The next download gets the connection that logged in.
	var buf bytes.Buffer
	_, err = c.Body(context.Background(), "third@test", &buf)
	Assert.That(err).IsOk()
	Assert.That(buf.String()).IsEqualTo("body of <third@test>\n")
	Assert.That(dialer.calls()).IsEqualTo(2)
}

// TestAuthenticateAgain checks that Authenticate with the credentials the
// Client already has sends nothing, even when every connection has logged
// in.
func TestAuthenticateAgain(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	c := dialTest(t, addr, WithMaxDownloads(2))
	Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()

	results := startDownloads(c, context.Background(), ids("a", 2)...)
	g.waitStarted(t, 2)
	g.open()
	for _, d := range collect(t, results, 2) {
		Assert.That(d.err).IsOk()
	}

	Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()
	Assert.That(c.Close()).IsOk()
	for i := range 2 {
		lines := g.lines(i)
		Assert.That(len(lines)).IsEqualTo(4)
		stopOnFailure(t)
		Assert.That(lines[0]).IsEqualTo("AUTHINFO USER " + testUser)
		Assert.That(lines[2]).HasPrefix("BODY <a")
		Assert.That(lines[3]).IsEqualTo("QUIT")
	}
}

// TestAuthenticateNewCredentials checks that Authenticate with other
// credentials logs in a connection that has not logged in, opening one if
// there is none, and closes the connections that logged in with the old
// credentials.
func TestAuthenticateNewCredentials(t *testing.T) {
	const otherUser = "bob"

	t.Run("idle connection not logged in", func(t *testing.T) {
		Assert := assert.With(t)

		g := newGate()
		defer g.open()
		addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
		dialer := &recordingDialer{}
		c := dialTest(t, addr, WithMaxDownloads(2), WithDialer(dialer))

		// Two connections, neither logged in.
		results := startDownloads(c, context.Background(), ids("a", 2)...)
		g.waitStarted(t, 2)
		g.open()
		for _, d := range collect(t, results, 2) {
			Assert.That(d.err).IsOk()
		}

		Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()
		Assert.That(c.Authenticate(context.Background(), otherUser, testPassword)).IsOk()
		// The connection that logged in as testUser is closed.
		Assert.That(openConns(c)).IsEqualTo(1)

		// The download uses the connection that logged in as otherUser.
		_, err := c.Body(context.Background(), "b@test", io.Discard)
		Assert.That(err).IsOk()
		Assert.That(dialer.calls()).IsEqualTo(2)

		Assert.That(c.Close()).IsOk()
		var users []string
		for i := range 2 {
			lines := g.lines(i)
			Assert.That(len(lines)).IsGreaterThan(2)
			stopOnFailure(t)
			users = append(users, lines[1])
			if lines[1] == "AUTHINFO USER "+otherUser {
				Assert.That(lines[len(lines)-2]).IsEqualTo("BODY <b@test>")
				Assert.That(lines[len(lines)-1]).IsEqualTo("QUIT")
			} else {
				// Closed without QUIT.
				Assert.That(lines[len(lines)-1]).HasPrefix("AUTHINFO PASS ")
			}
		}
		slices.Sort(users)
		Assert.That(users).IsEqualTo([]string{"AUTHINFO USER " + testUser, "AUTHINFO USER " + otherUser})
	})

	t.Run("every connection logged in", func(t *testing.T) {
		Assert := assert.With(t)

		g := newGate()
		defer g.open()
		addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
		dialer := &recordingDialer{}
		c := dialTest(t, addr, WithDialer(dialer))

		Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()
		Assert.That(c.Authenticate(context.Background(), otherUser, testPassword)).IsOk()
		Assert.That(openConns(c)).IsEqualTo(1)
		Assert.That(dialer.calls()).IsEqualTo(2)

		g.open()
		_, err := c.Body(context.Background(), "b@test", io.Discard)
		Assert.That(err).IsOk()
		Assert.That(c.Close()).IsOk()

		// The first connection was closed without QUIT.
		Assert.That(g.lines(0)).IsEqualTo([]string{"AUTHINFO USER " + testUser, "AUTHINFO PASS " + testPassword})
		Assert.That(g.lines(1)).IsEqualTo([]string{
			"AUTHINFO USER " + otherUser, "AUTHINFO PASS " + testPassword, "BODY <b@test>", "QUIT",
		})
	})

	t.Run("busy connection", func(t *testing.T) {
		Assert := assert.With(t)

		g := newGate()
		defer g.open()
		addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
		c := dialTest(t, addr, WithMaxDownloads(2))

		Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()
		first := startDownloads(c, context.Background(), "first@test")
		g.waitStarted(t, 1)
		Assert.That(c.Authenticate(context.Background(), otherUser, testPassword)).IsOk()

		// The download finishes on its connection, which is then closed.
		g.open()
		Assert.That(collect(t, first, 1)[0].err).IsOk()
		Assert.That(openConns(c)).IsEqualTo(1)
		Assert.That(c.Close()).IsOk()
		Assert.That(g.lines(0)).IsEqualTo([]string{
			"AUTHINFO USER " + testUser, "AUTHINFO PASS " + testPassword, "BODY <first@test>",
		})
	})
}

// TestIdleConnectionClosedByServer checks that a download whose idle
// connection the server has closed runs again on a new connection, which
// logs in.
func TestIdleConnectionClosedByServer(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) {
			greet(tc)
			expectLine(t, tc, "AUTHINFO USER "+testUser)
			_ = tc.PrintfLine("381 Password required")
			expectLine(t, tc, "AUTHINFO PASS "+testPassword)
			_ = tc.PrintfLine("281 Authentication accepted")
			if i == 0 {
				// Idle too long: hang up.
				return
			}
			expectFetch(t, tc, m, testMessageID, "whole\r\n.\r\n")
			expectQuit(t, tc)
		})
		dialer := &recordingDialer{}
		c := dialTest(t, addr, WithDialer(dialer))
		Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()

		var buf bytes.Buffer
		_, err := m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(buf.String()).HasSuffix("whole\n")
		Assert.That(dialer.calls()).IsEqualTo(2)
	})
}

// TestNewConnectionLostNotRetried checks that a download is not run again
// when a connection opened for it breaks.
func TestNewConnectionLostNotRetried(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) {
		if i == 0 {
			g.serve(t, i, tc)
			return
		}
		greet(tc)
		expectLine(t, tc, "BODY <second@test>")
	})
	dialer := &recordingDialer{}
	c := dialTest(t, addr, WithMaxDownloads(2), WithDialer(dialer))

	first := startDownloads(c, context.Background(), "first@test")
	g.waitStarted(t, 1)

	_, err := c.Body(context.Background(), "second@test", io.Discard)
	Assert.That(err).IsError()
	Assert.That(dialer.calls()).IsEqualTo(2)

	g.open()
	Assert.That(collect(t, first, 1)[0].err).IsOk()
}

// TestReconnectLogsIn checks that the connection that replaces a broken one
// logs in before its download.
func TestReconnectLogsIn(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) {
		greet(tc)
		expectLine(t, tc, "AUTHINFO USER "+testUser)
		_ = tc.PrintfLine("381 Password required")
		expectLine(t, tc, "AUTHINFO PASS "+testPassword)
		_ = tc.PrintfLine("281 Authentication accepted")
		if i == 0 {
			// Cut the body short.
			expectFetch(t, tc, fetchMethods[1], testMessageID, "first line\r\n")
			return
		}
		expectFetch(t, tc, fetchMethods[1], testMessageID, "whole\r\n.\r\n")
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)
	Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()

	_, err := c.Body(context.Background(), testMessageID, io.Discard)
	Assert.That(err).Wraps(io.ErrUnexpectedEOF)
	Assert.That(isOpen(c)).IsFalse()

	var buf bytes.Buffer
	_, err = c.Body(context.Background(), testMessageID, &buf)
	Assert.That(err).IsOk()
	Assert.That(buf.String()).IsEqualTo("whole\n")
}

// TestWaitContext checks that a download waiting for a connection gives up
// when its context is done, without opening one, and leaves the Client
// usable.
func TestWaitContext(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServer(t, nil, func(tc *textproto.Conn) { g.serve(t, 0, tc) })
	dialer := &recordingDialer{}
	c := dialTest(t, addr, WithDialer(dialer))

	first := startDownloads(c, context.Background(), "first@test")
	g.waitStarted(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	_, err := c.Body(ctx, "second@test", io.Discard)
	Assert.That(err).Wraps(context.DeadlineExceeded)
	Assert.That(err.Error()).HasPrefix("nntp: ")

	g.open()
	Assert.That(collect(t, first, 1)[0].err).IsOk()
	var buf bytes.Buffer
	_, err = c.Body(context.Background(), "third@test", &buf)
	Assert.That(err).IsOk()
	Assert.That(buf.String()).IsEqualTo("body of <third@test>\n")
	Assert.That(dialer.calls()).IsEqualTo(1)
}

// TestWaitGlobalContext checks that a download waiting for a global slot
// gives up when its context is done, and gives back its Client's slot.
func TestWaitGlobalContext(t *testing.T) {
	Assert := assert.With(t)
	setMaxDownloads(t, 1)

	g := newGate()
	defer g.open()
	serve := func(i int, tc *textproto.Conn) { g.serve(t, i, tc) }
	c1 := dialTest(t, fakeServer(t, nil, func(tc *textproto.Conn) { serve(0, tc) }))
	c2 := dialTest(t, fakeServer(t, nil, func(tc *textproto.Conn) { serve(1, tc) }))

	first := startDownloads(c1, context.Background(), "first@test")
	g.waitStarted(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), waitTime)
	defer cancel()
	_, err := c2.Body(ctx, "second@test", io.Discard)
	Assert.That(err).Wraps(context.DeadlineExceeded)

	g.open()
	Assert.That(collect(t, first, 1)[0].err).IsOk()
	_, err = c2.Body(context.Background(), "third@test", io.Discard)
	Assert.That(err).IsOk()
}

// TestCloseWakesWaiters checks that Close interrupts the downloads in
// progress and makes those waiting for a connection, or a global slot,
// return ErrClosed.
func TestCloseWakesWaiters(t *testing.T) {
	Assert := assert.With(t)
	setMaxDownloads(t, 2)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	c := dialTest(t, addr, WithMaxDownloads(3))

	// Two downloads in progress fill the global limit; a third holds one of
	// c's slots and waits for a global one; a fourth waits for c's.
	results := startDownloads(c, context.Background(), ids("a", 4)...)
	g.waitStarted(t, 2)
	g.expectNoStart(t)
	Assert.That(downloads.getActive()).IsEqualTo(2)
	Assert.That(len(c.slots)).IsEqualTo(3)

	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		Assert.That(err).IsOk()
	case <-time.After(2 * time.Second):
		t.Fatal("Close is waiting for the downloads")
	}
	for _, d := range collect(t, results, 4) {
		Assert.That(d.err).Wraps(ErrClosed)
	}
	Assert.That(openConns(c)).IsEqualTo(0)
	Assert.That(downloads.getActive()).IsEqualTo(0)
	Assert.That(len(c.slots)).IsEqualTo(0)
}

// TestCloseIdleConnections checks that Close says QUIT on every idle
// connection.
func TestCloseIdleConnections(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) { g.serve(t, i, tc) })
	c := dialTest(t, addr, WithMaxDownloads(3))

	results := startDownloads(c, context.Background(), ids("a", 3)...)
	g.waitStarted(t, 3)
	g.open()
	for _, d := range collect(t, results, 3) {
		Assert.That(d.err).IsOk()
	}
	Assert.That(c.Close()).IsOk()
	Assert.That(openConns(c)).IsEqualTo(0)
	for i := range 3 {
		lines := g.lines(i)
		Assert.That(len(lines)).IsEqualTo(2)
		stopOnFailure(t)
		Assert.That(lines[1]).IsEqualTo("QUIT")
	}
}

// TestNewConnectionRefused checks that a download whose new connection is
// refused returns the server's greeting, and that the next download can
// open one.
func TestNewConnectionRefused(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	addr := fakeServerN(t, nil, 3, func(i int, tc *textproto.Conn) {
		if i == 1 {
			_ = tc.PrintfLine("400 Too many connections")
			return
		}
		g.serve(t, i, tc)
	})
	c := dialTest(t, addr, WithMaxDownloads(2))

	first := startDownloads(c, context.Background(), "first@test")
	g.waitStarted(t, 1)

	_, err := c.Body(context.Background(), "second@test", io.Discard)
	var nntpErr *Error
	Assert.That(err).IsErrorAs(&nntpErr)
	stopOnFailure(t)
	Assert.That(nntpErr.Code).IsEqualTo(StatusServiceUnavailable)
	Assert.That(openConns(c)).IsEqualTo(1)

	// The failed call gave back its slot: this one opens the third
	// connection.
	third := startDownloads(c, context.Background(), "third@test")
	g.waitStarted(t, 1)
	g.open()
	for _, d := range append(collect(t, first, 1), collect(t, third, 1)...) {
		Assert.That(d.err).IsOk()
	}
	Assert.That(openConns(c)).IsEqualTo(2)
}

// TestCloseAbortsDial checks that Close aborts a connection being opened,
// and that its download returns ErrClosed.
func TestCloseAbortsDial(t *testing.T) {
	Assert := assert.With(t)

	g := newGate()
	defer g.open()
	accepted := make(chan struct{})
	addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) {
		if i == 1 {
			// Never greet.
			close(accepted)
			waitForClose(tc)
			return
		}
		g.serve(t, i, tc)
	})
	c := dialTest(t, addr, WithMaxDownloads(2))

	results := startDownloads(c, context.Background(), ids("a", 2)...)
	g.waitStarted(t, 1)
	<-accepted

	Assert.That(c.Close()).IsOk()
	for _, d := range collect(t, results, 2) {
		Assert.That(d.err).Wraps(ErrClosed)
	}
	Assert.That(openConns(c)).IsEqualTo(0)
}

func ExampleWithMaxDownloads() {
	ctx := context.Background()

	// At most 30 downloads at once across all Clients.
	SetMaxDownloads(30)

	// Up to 20 connections to this server.
	client, err := Dial(ctx, "news.example:563", WithTLS(nil), WithMaxDownloads(20))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()
	if err := client.Authenticate(ctx, "user", "password"); err != nil {
		fmt.Println(err)
		return
	}

	// Segment IDs from an NZB file.
	segments := []string{"part1of3.abc@news.example", "part2of3.abc@news.example", "part3of3.abc@news.example"}
	bodies := make([]bytes.Buffer, len(segments))
	errs := make([]error, len(segments))
	var wg sync.WaitGroup
	for i, id := range segments {
		wg.Go(func() {
			_, errs[i] = client.Body(ctx, id, &bodies[i])
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			fmt.Println(segments[i], err)
		}
	}
}
