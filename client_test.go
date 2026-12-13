package nntp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/textproto"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

func TestDial(t *testing.T) {
	greetings := map[string]string{
		"posting allowed":    "200 news.example InterNetNews server ready",
		"posting prohibited": "201 news.example ready (no posting)",
		"code only":          "200",
		"empty message":      "201 ",
	}
	for name, greeting := range greetings {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(tc *textproto.Conn) {
				_ = tc.PrintfLine("%s", greeting)
				expectQuit(t, tc)
			})
			c, err := Dial(context.Background(), addr)
			Assert.That(err).IsOk()
			Assert.That(c).IsNotNil()
			stopOnFailure(t)

			Assert.That(isOpen(c)).IsTrue()
			Assert.That(c.Close()).IsOk()
			Assert.That(isOpen(c)).IsFalse()
		})
	}
}

// TestDialGreetingError checks that a server that refuses service in its
// greeting is reported as an *Error.
func TestDialGreetingError(t *testing.T) {
	tests := map[string]struct {
		greeting string
		code     int
		message  string
	}{
		"temporarily unavailable": {"400 Service temporarily unavailable", StatusServiceUnavailable, "Service temporarily unavailable"},
		"permanently unavailable": {"502 Access denied", StatusPermanentlyUnavailable, "Access denied"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(conn *textproto.Conn) {
				_ = conn.PrintfLine("%s", tc.greeting)
				// The client closes the connection without QUIT.
				_, err := conn.ReadLine()
				assert.With(t).That(err).Wraps(io.EOF)
			})
			c, err := Dial(context.Background(), addr)
			Assert.That(c).IsNil()
			var nntpErr *Error
			Assert.That(err).IsErrorAs(&nntpErr)
			stopOnFailure(t)
			Assert.That(nntpErr.Code).IsEqualTo(tc.code)
			Assert.That(nntpErr.Message).IsEqualTo(tc.message)
		})
	}
}

func TestDialBadGreeting(t *testing.T) {
	tests := map[string]struct {
		greeting string // sent as is; "" closes the connection instead
		want     error  // nil for any error
	}{
		"informational": {"100 help text follows\r\n", ErrUnexpectedResponse},
		"other success": {"281 Authentication accepted\r\n", ErrUnexpectedResponse},
		"continuation":  {"381 password please\r\n", ErrUnexpectedResponse},
		"not a reply":   {"hello there\r\n", ErrUnexpectedResponse},
		"short":         {"20\r\n", ErrUnexpectedResponse},
		"multi-line":    {"200-news.example\r\n200 ready\r\n", ErrUnexpectedResponse},
		"four digits":   {"2000 ready\r\n", ErrUnexpectedResponse},
		"code too high": {"600 ready\r\n", ErrUnexpectedResponse},
		"empty line":    {"\r\n", ErrUnexpectedResponse},
		"closed":        {"", io.EOF},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(conn *textproto.Conn) {
				writeRaw(conn, tc.greeting)
			})
			c, err := Dial(context.Background(), addr)
			Assert.That(c).IsNil()
			Assert.That(err).IsError()
			if tc.want != nil {
				Assert.That(err).Wraps(tc.want)
			}
			var nntpErr *Error
			Assert.That(err).IsNotErrorAs(&nntpErr)
		})
	}
}

func TestDialInvalidAddress(t *testing.T) {
	tests := map[string]string{
		"empty":        "",
		"no port":      "news.example",
		"empty port":   "news.example:",
		"empty host":   ":119",
		"bad brackets": "[::1:119",
		"too many":     "news.example:119:119",
	}
	for name, addr := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			dialer := &recordingDialer{}
			c, err := Dial(context.Background(), addr, WithDialer(dialer))
			Assert.That(c).IsNil()
			Assert.That(err).Wraps(ErrInvalidAddress)
			Assert.That(err.Error()).HasPrefix("nntp: invalid address")
			Assert.That(dialer.calls()).IsEqualTo(0)
		})
	}
}

func TestDialRefused(t *testing.T) {
	Assert := assert.With(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	Assert.That(err).IsOk()
	stopOnFailure(t)
	addr := ln.Addr().String()
	ln.Close()

	c, err := Dial(context.Background(), addr)
	Assert.That(c).IsNil()
	Assert.That(err).IsError()
	var opErr *net.OpError
	Assert.That(err).IsErrorAs(&opErr)
	Assert.That(err.Error()).HasPrefix("nntp: ")
}

// TestDialContext checks that the context bounds waiting for the greeting.
func TestDialContext(t *testing.T) {
	tests := map[string]struct {
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		"deadline": {
			func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 50*time.Millisecond)
			},
			context.DeadlineExceeded,
		},
		"cancel": {
			func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(50*time.Millisecond, cancel)
				return ctx, cancel
			},
			context.Canceled,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			// The server never greets.
			addr := fakeServer(t, nil, waitForClose)
			ctx, cancel := tc.ctx()
			defer cancel()
			start := time.Now()
			c, err := Dial(ctx, addr)
			Assert.That(c).IsNil()
			Assert.That(err).Wraps(tc.want)
			Assert.That(time.Since(start) < serverTimeout).IsTrue()
		})
	}
}

func TestDialContextDone(t *testing.T) {
	Assert := assert.With(t)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dialer := &recordingDialer{}
	c, err := Dial(ctx, "127.0.0.1:1", WithDialer(dialer))
	Assert.That(c).IsNil()
	Assert.That(err).Wraps(context.Canceled)
}

func TestDialTLS(t *testing.T) {
	serverCfg, roots := testCert(t)
	tests := map[string]string{
		"IP address": "127.0.0.1",
		"host name":  "localhost",
	}
	for name, host := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			serverNames := make(chan string, 1)
			cfg := serverCfg.Clone()
			cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				serverNames <- hello.ServerName
				return nil, nil
			}
			addr := fakeServer(t, cfg, func(tc *textproto.Conn) {
				greet(tc)
				expectQuit(t, tc)
			})
			_, port, _ := net.SplitHostPort(addr)

			clientCfg := &tls.Config{RootCAs: roots}
			c := dialTest(t, net.JoinHostPort(host, port), WithTLS(clientCfg))
			Assert.That(c.Close()).IsOk()
			// The caller's configuration is not modified.
			Assert.That(clientCfg.ServerName).IsEqualTo("")
			// SNI carries host names but not IP addresses.
			want := host
			if net.ParseIP(host) != nil {
				want = ""
			}
			Assert.That(<-serverNames).IsEqualTo(want)
		})
	}
}

// TestDialTLSServerName checks that a ServerName given in the configuration
// is used instead of the address's host.
func TestDialTLSServerName(t *testing.T) {
	Assert := assert.With(t)

	serverCfg, roots := testCert(t)
	addr := fakeServer(t, serverCfg, greet)

	// The certificate is valid for 127.0.0.1 but not for news.example.
	_, err := Dial(context.Background(), addr, WithTLS(&tls.Config{RootCAs: roots, ServerName: "news.example"}))
	var verifyErr *tls.CertificateVerificationError
	Assert.That(err).IsErrorAs(&verifyErr)
	Assert.That(err.Error()).HasPrefix("nntp: TLS handshake: ")
}

func TestDialTLSUntrusted(t *testing.T) {
	Assert := assert.With(t)

	serverCfg, _ := testCert(t)
	addr := fakeServer(t, serverCfg, greet)

	// The default configuration trusts only the system's roots.
	c, err := Dial(context.Background(), addr, WithTLS(nil))
	Assert.That(c).IsNil()
	var verifyErr *tls.CertificateVerificationError
	Assert.That(err).IsErrorAs(&verifyErr)
}

// TestDialTLSPlainServer checks that a TLS client gives up on a server that
// does not speak TLS within the context's deadline.
func TestDialTLSPlainServer(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		waitForClose(tc)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	c, err := Dial(ctx, addr, WithTLS(nil))
	Assert.That(c).IsNil()
	Assert.That(err).IsError()
}

// recordingDialer is a Dialer that records its calls and dials with a
// net.Dialer. It is safe for concurrent use.
type recordingDialer struct {
	mu      sync.Mutex
	n       int
	network string
	addr    string
}

func (d *recordingDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	d.mu.Lock()
	d.n++
	d.network, d.addr = network, addr
	d.mu.Unlock()
	return (&net.Dialer{}).DialContext(ctx, network, addr)
}

// calls returns the number of calls to DialContext.
func (d *recordingDialer) calls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n
}

func TestWithDialer(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectQuit(t, tc)
	})
	dialer := &recordingDialer{}
	dialTest(t, addr, WithDialer(nil), WithDialer(dialer), WithDialer(nil))
	Assert.That(dialer.calls()).IsEqualTo(1)
	Assert.That(dialer.network).IsEqualTo("tcp")
	Assert.That(dialer.addr).IsEqualTo(addr)
}

func TestClose(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectQuit(t, tc)
		// Nothing follows QUIT.
		_, err := tc.ReadLine()
		assert.With(t).That(err).Wraps(io.EOF)
	})
	c := dialTest(t, addr)
	Assert.That(c.Close()).IsOk()
	Assert.That(c.Close()).IsOk()

	ctx := context.Background()
	Assert.That(c.Authenticate(ctx, "user", "pass")).Wraps(ErrClosed)
	n, err := c.Article(ctx, "a@b", io.Discard)
	Assert.That(err).Wraps(ErrClosed)
	Assert.That(n).IsEqualTo(0)
	_, err = c.Body(ctx, "a@b", io.Discard)
	Assert.That(err).Wraps(ErrClosed)
}

// TestCloseServerGone checks that Close succeeds when the server has
// already closed the connection.
func TestCloseServerGone(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, greet)
	c := dialTest(t, addr)
	time.Sleep(20 * time.Millisecond)
	Assert.That(c.Close()).IsOk()
	Assert.That(isOpen(c)).IsFalse()
}

// TestCloseInterruptsCall checks that Close stops a call that is waiting
// on a stalled server and has no deadline, instead of waiting for it.
func TestCloseInterruptsCall(t *testing.T) {
	serverCfg, roots := testCert(t)
	tests := map[string]struct {
		serverCfg *tls.Config
		opts      []Option
	}{
		"plain": {nil, nil},
		"TLS":   {serverCfg, []Option{WithTLS(&tls.Config{RootCAs: roots})}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			stalled := make(chan struct{})
			addr := fakeServer(t, tc.serverCfg, func(conn *textproto.Conn) {
				greet(conn)
				if expectLine(t, conn, "BODY "+testMessageID) {
					_ = conn.PrintfLine("222 0 %s", testMessageID)
					writeRaw(conn, "first line\r\n")
				}
				// The rest of the body never comes.
				close(stalled)
				waitForClose(conn)
			})
			c := dialTest(t, addr, tc.opts...)

			fetched := make(chan error, 1)
			go func() {
				_, err := c.Body(context.Background(), testMessageID, io.Discard)
				fetched <- err
			}()
			// Body holds the lock once the server has its command.
			<-stalled

			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			select {
			case err := <-closed:
				Assert.That(err).IsOk()
			case <-time.After(2 * time.Second):
				t.Fatal("Close is waiting for the download")
			}
			select {
			case err := <-fetched:
				Assert.That(err).Wraps(ErrClosed)
			case <-time.After(2 * time.Second):
				t.Fatal("Body was not interrupted")
			}
			Assert.That(isOpen(c)).IsFalse()
			_, err := c.Body(context.Background(), testMessageID, io.Discard)
			Assert.That(err).Wraps(ErrClosed)
			Assert.That(c.Close()).IsOk()
		})
	}
}

// TestParseStatusLine checks the parsing of reply status lines.
func TestParseStatusLine(t *testing.T) {
	tests := map[string]struct {
		code int
		msg  string
		ok   bool
	}{
		"430 No Such Article": {430, "No Such Article", true},
		"430":                 {430, "", true},
		"430 ":                {430, "", true},
		"430  two spaces":     {430, " two spaces", true},
		"100 help":            {100, "help", true},
		"599 x":               {599, "x", true},
		"":                    {0, "", false},
		"43":                  {0, "", false},
		"4300":                {0, "", false},
		"430-more":            {0, "", false},
		"430\tNo":             {0, "", false},
		"099 x":               {0, "", false},
		"600 x":               {0, "", false},
		"4a0 x":               {0, "", false},
		" 430 x":              {0, "", false},
	}
	for line, want := range tests {
		t.Run(line, func(t *testing.T) {
			Assert := assert.With(t)
			code, msg, ok := parseStatusLine(line)
			Assert.That(ok).IsEqualTo(want.ok)
			Assert.That(code).IsEqualTo(want.code)
			Assert.That(msg).IsEqualTo(want.msg)
		})
	}
}

// TestConcurrentUse checks that concurrent calls are run one at a time, so
// that each gets its own reply.
func TestConcurrentUse(t *testing.T) {
	Assert := assert.With(t)

	const calls = 8
	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		for range calls {
			line, err := tc.ReadLine()
			if err != nil {
				t.Errorf("server: %v", err)
				return
			}
			id := strings.TrimPrefix(line, "BODY ")
			_ = tc.PrintfLine("222 0 %s", id)
			_ = tc.PrintfLine("body of %s", id)
			_ = tc.PrintfLine(".")
		}
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)

	var wg sync.WaitGroup
	bodies := make([]bytes.Buffer, calls)
	errs := make([]error, calls)
	for i := range calls {
		wg.Go(func() {
			_, errs[i] = c.Body(context.Background(), fmt.Sprintf("%d@test", i), &bodies[i])
		})
	}
	wg.Wait()
	for i := range calls {
		Assert.That(errs[i]).IsOk()
		Assert.That(bodies[i].String()).IsEqualTo(fmt.Sprintf("body of <%d@test>\n", i))
	}
}

func ExampleDial() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	client, err := Dial(ctx, "news.example:563", WithTLS(nil))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer client.Close()

	if err := client.Authenticate(ctx, "user", "password"); err != nil {
		fmt.Println(err)
		return
	}

	// A segment ID from an NZB file; angle brackets are optional.
	n, err := client.Body(ctx, "part1of10.abc@news.example", os.Stdout)
	var nntpErr *Error
	switch {
	case errors.As(err, &nntpErr) && nntpErr.Code == StatusNoSuchArticle:
		fmt.Println("the server does not have the article")
	case err != nil:
		fmt.Println(err)
	default:
		fmt.Println(n, "bytes")
	}
}
