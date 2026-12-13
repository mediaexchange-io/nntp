package nntp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Errors returned by Dial and the Client's methods. They are wrapped with
// details, so test for them with errors.Is.
var (
	// ErrInvalidAddress reports an address that is not of the form
	// host:port. It is returned without contacting the server.
	ErrInvalidAddress = errors.New("nntp: invalid address")

	// ErrUnexpectedResponse reports a reply the client did not expect, such
	// as a success code that belongs to another command, or a line that is
	// not a status line at all. The connection is closed, because the client
	// can no longer tell where the next reply starts.
	ErrUnexpectedResponse = errors.New("nntp: unexpected response")

	// ErrClosed reports a call on a Client whose connection is closed,
	// either by Close or after an error that left it unusable. It is also
	// what a call returns when Close interrupts it.
	ErrClosed = errors.New("nntp: connection closed")
)

// quitTimeout bounds how long Close waits for the server to acknowledge
// QUIT.
const quitTimeout = 5 * time.Second

// Dialer opens network connections. *net.Dialer implements it, as do the
// dialers of many proxy packages.
type Dialer interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
}

// Client is a connection to an NNTP server. Create one with Dial.
//
// A Client is safe for concurrent use, but NNTP handles one command at a
// time, so concurrent calls are run one after another. Open several Clients
// to download in parallel.
//
// A failure reply from the server (an *Error) leaves the connection usable.
// Any other error, such as a network error, a cancelled context, a
// malformed or unexpected reply, or an article cut short, leaves the client
// unsure of where the next reply starts: the Client closes the connection,
// and later calls return ErrClosed. Dial again to reconnect.
type Client struct {
	// dialer opens the connection. It is never nil.
	dialer Dialer

	// useTLS reports whether the connection is wrapped in TLS, with
	// tlsConfig as its configuration (nil for the default).
	useTLS    bool
	tlsConfig *tls.Config

	// mu serializes commands and guards conn and text.
	mu sync.Mutex

	// netConn is the connection Dial opened. It is set before c is shared
	// and never changed, so that Close can close it without holding mu, to
	// interrupt a call in progress.
	netConn net.Conn

	// closing is set by Close. Calls that start after it return ErrClosed.
	closing atomic.Bool

	// conn is the network connection, nil once it is closed.
	conn net.Conn

	// text reads and writes protocol lines on conn. It is nil once conn
	// is closed.
	text *textproto.Conn
}

// Option configures a Client. Pass options to Dial.
type Option func(*Client)

// WithTLS makes Dial wrap the connection in TLS before reading the
// server's greeting ("implicit TLS", normally on port 563). cfg configures
// TLS; a nil cfg uses the defaults, which verify the server's certificate
// against the system's roots. If cfg does not set ServerName, Dial uses the
// host from its address. cfg is not modified.
func WithTLS(cfg *tls.Config) Option {
	return func(c *Client) {
		c.useTLS = true
		c.tlsConfig = cfg
	}
}

// WithDialer makes Dial open the connection with d instead of a zero
// net.Dialer, for example to set a local address or keep-alive, or to go
// through a proxy. A nil d is ignored.
func WithDialer(d Dialer) Option {
	return func(c *Client) {
		if d != nil {
			c.dialer = d
		}
	}
}

// Dial connects to the NNTP server at addr and reads its greeting,
// configured by opts, which are applied in order.
//
// addr is host:port, such as "news.example:119", or "news.example:563"
// with WithTLS. A host:port that net.SplitHostPort rejects, or whose host or
// port is empty, is reported as ErrInvalidAddress.
//
// ctx bounds connecting, the TLS handshake and reading the greeting; it does
// not affect the Client afterwards. If the server greets with a failure
// reply, such as StatusServiceUnavailable, Dial returns it as an *Error.
//
// Without WithTLS the connection, including the password given to
// Authenticate, is not encrypted.
func Dial(ctx context.Context, addr string, opts ...Option) (*Client, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidAddress, err)
	}
	if host == "" {
		return nil, fmt.Errorf("%w %q: missing host", ErrInvalidAddress, addr)
	}
	if port == "" {
		return nil, fmt.Errorf("%w %q: missing port", ErrInvalidAddress, addr)
	}

	c := &Client{dialer: &net.Dialer{}}
	for _, opt := range opts {
		opt(c)
	}

	conn, err := c.dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("nntp: %w", err)
	}
	if c.useTLS {
		cfg := c.tlsConfig.Clone()
		if cfg == nil {
			cfg = &tls.Config{}
		}
		if cfg.ServerName == "" {
			cfg.ServerName = host
		}
		tlsConn := tls.Client(conn, cfg)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, fmt.Errorf("nntp: TLS handshake: %w", err)
		}
		conn = tlsConn
	}
	c.conn = conn
	c.netConn = conn
	c.text = textproto.NewConn(conn)

	err = c.run(ctx, func() error {
		code, msg, err := c.readReply()
		if err != nil {
			return err
		}
		if code != StatusPostingAllowed && code != StatusPostingProhibited {
			return replyError(code, msg)
		}
		return nil
	})
	if err != nil {
		// run closes the connection after most errors, but not after a
		// failure reply.
		if c.conn != nil {
			c.closeConn()
		}
		return nil, err
	}
	return c, nil
}

// Close sends QUIT to the server, waiting a few seconds at most for its
// reply, and closes the connection. Calling Close again does nothing and
// returns nil.
//
// If a call is in progress, Close interrupts it instead: it closes the
// connection at once, without QUIT, and the call returns ErrClosed. A call
// that is blocked writing to its io.Writer stops only once that write
// returns. Calls that start after Close return ErrClosed.
func (c *Client) Close() error {
	c.closing.Store(true)
	interrupted := false
	if !c.mu.TryLock() {
		// A call holds mu, possibly for a long download. Closing the
		// connection makes its reads and writes fail at once, so that it
		// releases mu.
		if c.netConn != nil {
			_ = c.netConn.Close()
		}
		interrupted = true
		c.mu.Lock()
	}
	defer c.mu.Unlock()
	if c.conn == nil {
		return nil
	}
	if interrupted {
		// The call ended before it noticed the connection was closed, so
		// it left c.conn set. There is nobody left to send QUIT to.
		_ = c.closeConn()
		return nil
	}
	// The reply does not matter: the connection is closed either way.
	_ = c.conn.SetDeadline(time.Now().Add(quitTimeout))
	_, _, _ = c.cmd("QUIT")
	return c.closeConn()
}

// do runs op on the connection, one command at a time; see run.
func (c *Client) do(ctx context.Context, op func() error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil || c.closing.Load() {
		return ErrClosed
	}
	return c.run(ctx, op)
}

// syncedError marks an error after which the connection is still in step
// with the server, so run keeps it open. run returns the error it wraps.
type syncedError struct{ error }

// run runs op, which sends commands and reads replies, with ctx bounding its
// I/O. It closes the connection if op fails in a way that leaves the client
// out of step with the server: anything but an *Error or a syncedError. If
// op failed because Close closed the connection under it, run returns
// ErrClosed.
// c.conn must be open, and c.mu held unless c has not been shared yet.
func (c *Client) run(ctx context.Context, op func() error) error {
	if err := ctx.Err(); err != nil {
		// Nothing has been sent.
		return fmt.Errorf("nntp: %w", err)
	}
	conn := c.conn
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	// Cancelling ctx interrupts any read or write in progress.
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Unix(1, 0))
		close(fired)
	})

	err := op()

	if !stop() {
		// Wait for the deadline to be set before resetting it.
		<-fired
	}
	if err != nil && (ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded)) {
		// The only deadlines set are ctx's. The conn's may pass a moment
		// before ctx reports it.
		cause := ctx.Err()
		if cause == nil {
			cause = context.DeadlineExceeded
		}
		c.closeConn()
		return fmt.Errorf("nntp: %w", cause)
	}
	_ = conn.SetDeadline(time.Time{})

	var synced syncedError
	var nntpErr *Error
	switch {
	case err == nil:
		return nil
	case errors.As(err, &synced):
		return synced.error
	case errors.As(err, &nntpErr):
		return err
	case c.closing.Load():
		// Close closed the connection under op.
		c.closeConn()
		return ErrClosed
	default:
		c.closeConn()
		return err
	}
}

// closeConn closes the connection. c.conn must be open, and c.mu held unless
// c has not been shared yet. That Close already closed it is not an error.
func (c *Client) closeConn() error {
	err := c.text.Close()
	c.conn, c.text = nil, nil
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("nntp: %w", err)
	}
	return nil
}

// cmd sends a command line and reads the status line of the reply.
func (c *Client) cmd(format string, args ...any) (code int, msg string, err error) {
	if err := c.text.PrintfLine(format, args...); err != nil {
		return 0, "", fmt.Errorf("nntp: sending command: %w", err)
	}
	return c.readReply()
}

// readReply reads the status line of a reply, whatever its code.
func (c *Client) readReply() (code int, msg string, err error) {
	line, err := c.text.ReadLine()
	if err != nil {
		return 0, "", fmt.Errorf("nntp: reading reply: %w", err)
	}
	code, msg, ok := parseStatusLine(line)
	if !ok {
		return 0, "", fmt.Errorf("%w: malformed status line %q", ErrUnexpectedResponse, line)
	}
	return code, msg, nil
}

// parseStatusLine splits a status line (RFC 3977 section 3.2): a
// three-digit code from 100 to 599, then, unless the line ends there, a
// space and a message, which may be empty. textproto.Reader.ReadCodeLine is
// not used because it rejects a line that is only a code.
func parseStatusLine(line string) (code int, msg string, ok bool) {
	if len(line) < 3 || (len(line) > 3 && line[3] != ' ') {
		return 0, "", false
	}
	if line[0] < '1' || line[0] > '5' || !isDigit(line[1]) || !isDigit(line[2]) {
		return 0, "", false
	}
	code = int(line[0]-'0')*100 + int(line[1]-'0')*10 + int(line[2]-'0')
	if len(line) > 3 {
		msg = line[4:]
	}
	return code, msg, true
}

func isDigit(b byte) bool { return '0' <= b && b <= '9' }

// replyError returns the error for a reply with an unexpected code: an
// *Error for a failure reply (4xx or 5xx), ErrUnexpectedResponse otherwise.
func replyError(code int, msg string) error {
	if code >= 400 && code < 600 {
		return &Error{Code: code, Message: msg}
	}
	return fmt.Errorf("%w: %d %q", ErrUnexpectedResponse, code, msg)
}
