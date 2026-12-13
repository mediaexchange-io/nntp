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
	// not a status line at all. The connection it came on is closed, because
	// the client can no longer tell where the next reply starts.
	ErrUnexpectedResponse = errors.New("nntp: unexpected response")

	// ErrClosed reports a call on a Client that Close has closed. It is also
	// what a call returns when Close interrupts it, or closes the Client
	// while the call waits for a free download slot.
	ErrClosed = errors.New("nntp: connection closed")
)

// quitTimeout bounds how long Close waits for the server to acknowledge
// QUIT on each connection.
const quitTimeout = 5 * time.Second

// Dialer opens network connections. *net.Dialer implements it, as do the
// dialers of many proxy packages.
type Dialer interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
}

// Client is a pool of connections to one NNTP server. Create one with Dial.
//
// A Client is safe for concurrent use. NNTP handles one command at a time
// on a connection, so the Client runs each call on a connection of its own:
// it opens connections as concurrent calls need them, up to the limit set
// with WithMaxDownloads (one by default), and keeps them open for later
// calls. A call that finds every connection busy waits for one. Article and
// Body downloads are also limited across all Clients by SetMaxDownloads.
//
// After Authenticate succeeds, the Client logs in each of its connections
// with the same username and password before its first download. A
// connection that fails to log in is closed.
//
// A failure reply from the server (an *Error) leaves the connection usable.
// Any other error, such as a network error, a cancelled context, a
// malformed or unexpected reply, or an article cut short, leaves the client
// unsure of where the next reply starts on that connection: the Client
// closes it, and opens a new one for a later call. The Client itself stays
// usable until Close.
//
// Servers often close connections that have been idle for a while. If a
// call's connection was idle and breaks before the server replies to
// anything, the Client closes it and runs the call once more on a new
// connection.
type Client struct {
	// addr is the server's host:port, and host its host.
	addr, host string

	// dialer opens connections. It is never nil.
	dialer Dialer

	// useTLS reports whether connections are wrapped in TLS, with
	// tlsConfig as its configuration (nil for the default).
	useTLS    bool
	tlsConfig *tls.Config

	// maxDownloads is the most calls that may run at once, and so the most
	// connections the Client opens. It is at least 1.
	maxDownloads int

	// slots holds a value for each call that has a connection, or is
	// getting one: it limits them to maxDownloads.
	slots chan struct{}

	// ctx is cancelled by Close, to wake calls waiting for a slot and to
	// abort connections being opened.
	ctx    context.Context
	cancel context.CancelFunc

	// closing is set by Close, before it takes mu.
	closing atomic.Bool

	// active counts the calls that hold a connection, or are opening one,
	// so that Close can wait for them. It is incremented only with mu held
	// and closed false.
	active sync.WaitGroup

	// mu guards the fields below.
	mu sync.Mutex

	// closed is set by Close. Connections are no longer handed out.
	closed bool

	// idle holds the open connections no call is using. The last one is
	// the most recently used, and is used first.
	idle []*conn

	// busy holds the connections calls are using.
	busy map[*conn]struct{}

	// user and pass are the credentials of the last successful
	// Authenticate, if gen is not 0. gen counts the changes of credentials:
	// connections that logged in with an older gen are closed rather than
	// reused.
	user, pass string
	gen        int
}

// conn is one connection to the server. While a call uses it, only that
// call touches it, except that Close may close netConn under it.
type conn struct {
	client *Client

	// netConn is the network connection. It is set when the conn is
	// created and never changed, so that Close can close it to interrupt a
	// call that is using it.
	netConn net.Conn

	// text reads and writes protocol lines on netConn. It is nil once the
	// connection is closed.
	text *textproto.Conn

	// authGen is the Client's gen when the connection logged in, or 0 if
	// it has not.
	authGen int

	// replied reports whether a reply line has been read in the current
	// run.
	replied bool
}

// Option configures a Client. Pass options to Dial.
type Option func(*Client)

// WithTLS makes the Client wrap each connection in TLS before reading the
// server's greeting ("implicit TLS", normally on port 563). cfg configures
// TLS; a nil cfg uses the defaults, which verify the server's certificate
// against the system's roots. If cfg does not set ServerName, the host from
// Dial's address is used. cfg is not modified.
func WithTLS(cfg *tls.Config) Option {
	return func(c *Client) {
		c.useTLS = true
		c.tlsConfig = cfg
	}
}

// WithDialer makes the Client open connections with d instead of a zero
// net.Dialer, for example to set a local address or keep-alive, or to go
// through a proxy. A nil d is ignored.
func WithDialer(d Dialer) Option {
	return func(c *Client) {
		if d != nil {
			c.dialer = d
		}
	}
}

// WithMaxDownloads sets the most calls the Client runs at the same time,
// and so the most connections it opens to the server, to n. The default is
// 1: calls run one after another on a single connection. A value below 1 is
// ignored.
//
// Connections are opened only when concurrent calls need them, and each
// counts against the provider's connection limit, so n should not exceed
// it. SetMaxDownloads limits downloads across all Clients as well.
func WithMaxDownloads(n int) Option {
	return func(c *Client) {
		if n >= 1 {
			c.maxDownloads = n
		}
	}
}

// Dial connects to the NNTP server at addr and reads its greeting,
// configured by opts, which are applied in order. Dial opens the Client's
// first connection; it opens more later if WithMaxDownloads allows them and
// concurrent calls need them.
//
// addr is host:port, such as "news.example:119", or "news.example:563"
// with WithTLS. A host:port that net.SplitHostPort rejects, or whose host or
// port is empty, is reported as ErrInvalidAddress.
//
// ctx bounds connecting, the TLS handshake and reading the greeting; it does
// not affect the Client afterwards. If the server greets with a failure
// reply, such as StatusServiceUnavailable, Dial returns it as an *Error.
//
// Without WithTLS the connections, including the password given to
// Authenticate, are not encrypted.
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

	c := &Client{
		addr:         addr,
		host:         host,
		dialer:       &net.Dialer{},
		maxDownloads: 1,
		busy:         make(map[*conn]struct{}),
	}
	for _, opt := range opts {
		opt(c)
	}
	c.slots = make(chan struct{}, c.maxDownloads)
	c.ctx, c.cancel = context.WithCancel(context.Background())

	cn, err := c.dialConn(ctx)
	if err != nil {
		c.cancel()
		return nil, err
	}
	c.idle = append(c.idle, cn)
	return c, nil
}

// dialConn opens a connection and reads the server's greeting. ctx bounds
// it, and Close aborts it.
func (c *Client) dialConn(ctx context.Context) (*conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()

	nc, err := c.dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		return nil, fmt.Errorf("nntp: %w", err)
	}
	if c.useTLS {
		cfg := c.tlsConfig.Clone()
		if cfg == nil {
			cfg = &tls.Config{}
		}
		if cfg.ServerName == "" {
			cfg.ServerName = c.host
		}
		tlsConn := tls.Client(nc, cfg)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, fmt.Errorf("nntp: TLS handshake: %w", err)
		}
		nc = tlsConn
	}
	cn := &conn{client: c, netConn: nc, text: textproto.NewConn(nc)}

	err = cn.run(ctx, func() error {
		code, msg, err := cn.readReply()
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
		if cn.open() {
			cn.closeConn()
		}
		return nil, err
	}
	return cn, nil
}

// Close sends QUIT on each of the Client's connections, waiting a few
// seconds at most for the server's reply, and closes them. Calling Close
// again does nothing and returns nil.
//
// Calls in progress are interrupted instead: Close closes their connections
// at once, without QUIT, and the calls return ErrClosed. A call that is
// blocked writing to its io.Writer stops only once that write returns, and
// Close waits for it. Calls waiting for a free connection, and calls that
// start after Close, return ErrClosed.
func (c *Client) Close() error {
	c.closing.Store(true)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	idle := c.idle
	c.idle = nil
	busy := make([]*conn, 0, len(c.busy))
	for cn := range c.busy {
		busy = append(busy, cn)
	}
	c.mu.Unlock()

	// Wake the calls waiting for a slot, and abort connections being
	// opened.
	c.cancel()
	// Make the reads and writes of the calls in progress fail at once. The
	// calls close their connections when they end.
	for _, cn := range busy {
		_ = cn.netConn.Close()
	}

	errs := make([]error, len(idle))
	var wg sync.WaitGroup
	for i, cn := range idle {
		wg.Go(func() { errs[i] = cn.quit() })
	}
	wg.Wait()
	c.active.Wait()
	return errors.Join(errs...)
}

// do runs op on a connection of its own; see lease.run. A download counts
// against the global limit, and logs the connection in first if
// Authenticate has succeeded and the connection has not logged in yet.
func (c *Client) do(ctx context.Context, download bool, op func(cn *conn) error) error {
	l, err := c.acquire(ctx, download, false)
	if err != nil {
		return err
	}
	defer l.release()
	return l.run(ctx, func(cn *conn) error {
		if download {
			if err := c.ensureLogin(cn); err != nil {
				// A connection that cannot log in is of no use for
				// downloads: close it rather than let later calls pick it
				// up and fail the same way.
				return dropError{err}
			}
		}
		return op(cn)
	})
}

// lease is a connection a call holds, with the slots that let it hold one.
type lease struct {
	c        *Client
	download bool

	// cn is the connection, in c.busy. It is nil if opening a new one
	// failed.
	cn *conn

	// reused reports whether cn was taken from the idle connections rather
	// than opened for this call.
	reused bool
}

// acquire waits for a slot, and for a global download slot if download,
// then returns a lease on an open connection, idle or newly opened. The
// most recently used idle connection is taken, or, if notLoggedIn, the most
// recently used one that has not logged in, if any. The caller must call
// release.
func (c *Client) acquire(ctx context.Context, download, notLoggedIn bool) (*lease, error) {
	if c.closing.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("nntp: %w", err)
	}

	select {
	case c.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, fmt.Errorf("nntp: %w", ctx.Err())
	case <-c.ctx.Done():
		return nil, ErrClosed
	}
	// The global slot is taken after the Client's own, so that a call
	// waiting for its Client holds no global slot.
	if download {
		if err := downloads.acquire(ctx, c.ctx.Done()); err != nil {
			<-c.slots
			if errors.Is(err, ErrClosed) {
				return nil, ErrClosed
			}
			return nil, fmt.Errorf("nntp: %w", err)
		}
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		if download {
			downloads.release()
		}
		<-c.slots
		return nil, ErrClosed
	}
	c.active.Add(1)
	l := &lease{c: c, download: download}
	if n := len(c.idle); n > 0 {
		i := n - 1
		if notLoggedIn {
			for j := n - 1; j >= 0; j-- {
				if c.idle[j].authGen == 0 {
					i = j
					break
				}
			}
		}
		l.cn, l.reused = c.idle[i], true
		c.idle = append(c.idle[:i], c.idle[i+1:]...)
		c.busy[l.cn] = struct{}{}
	}
	c.mu.Unlock()

	if l.cn == nil {
		// Each connection is idle or in use by a call that holds a slot,
		// so opening one only when none is idle keeps them to
		// maxDownloads.
		if err := l.dial(ctx); err != nil {
			l.release()
			return nil, err
		}
	}
	return l, nil
}

// dial opens a new connection for the lease, in place of its current one,
// which must be closed or nil.
func (l *lease) dial(ctx context.Context) error {
	c := l.c
	if l.cn != nil {
		c.mu.Lock()
		delete(c.busy, l.cn)
		c.mu.Unlock()
		l.cn = nil
	}
	l.reused = false

	cn, err := c.dialConn(ctx)
	if err == nil {
		c.mu.Lock()
		if c.closed {
			cn.closeConn()
			err = ErrClosed
		} else {
			c.busy[cn] = struct{}{}
			l.cn = cn
		}
		c.mu.Unlock()
	}
	if err != nil && c.closing.Load() {
		return ErrClosed
	}
	return err
}

// run runs op on the lease's connection; see conn.run. If the connection
// was idle and breaks before the server replies to anything, the server has
// most likely closed it while it was idle: run opens a new connection and
// runs op once more on it. Nothing op does before the server's first reply
// can have taken effect, so running it again is safe.
func (l *lease) run(ctx context.Context, op func(cn *conn) error) error {
	err := l.cn.run(ctx, func() error { return op(l.cn) })
	if err == nil || !l.reused || l.cn.open() || l.cn.replied || ctx.Err() != nil || l.c.closing.Load() {
		return err
	}
	if err := l.dial(ctx); err != nil {
		return err
	}
	return l.cn.run(ctx, func() error { return op(l.cn) })
}

// release gives back the lease's connection and slots. The connection goes
// back to the idle ones if it is open, the Client is not closed, and it has
// not logged in with credentials that Authenticate has since replaced.
func (l *lease) release() {
	c := l.c
	c.mu.Lock()
	if cn := l.cn; cn != nil {
		delete(c.busy, cn)
		if cn.open() {
			// If the Client is closed, Close has already closed netConn.
			if c.closed || (cn.authGen != 0 && cn.authGen != c.gen) {
				cn.closeConn()
			} else {
				c.idle = append(c.idle, cn)
			}
		}
	}
	c.mu.Unlock()
	c.active.Done()
	if l.download {
		downloads.release()
	}
	<-c.slots
}

// ensureLogin logs cn in with the credentials of the last successful
// Authenticate, unless it has already logged in or there are none. A
// connection that logged in with older credentials is used as it is, and
// closed when the call releases it.
func (c *Client) ensureLogin(cn *conn) error {
	if cn.authGen != 0 {
		return nil
	}
	c.mu.Lock()
	user, pass, gen := c.user, c.pass, c.gen
	c.mu.Unlock()
	if gen == 0 {
		return nil
	}
	if err := cn.login(user, pass); err != nil {
		return err
	}
	cn.authGen = gen
	return nil
}

// syncedError marks an error after which the connection is still in step
// with the server, so run keeps it open. run returns the error it wraps.
type syncedError struct{ error }

// dropError marks an error after which the connection must be closed,
// even if the error it wraps is an *Error or a syncedError. run returns the
// error it wraps.
type dropError struct{ error }

func (e dropError) Unwrap() error { return e.error }

// run runs op, which sends commands and reads replies, with ctx bounding its
// I/O. It closes the connection if op fails in a way that leaves the client
// out of step with the server: anything but an *Error or a syncedError. If
// op failed because Close closed the connection under it, run returns
// ErrClosed. The connection must be open, and used by no one else.
func (cn *conn) run(ctx context.Context, op func() error) error {
	cn.replied = false
	if err := ctx.Err(); err != nil {
		// Nothing has been sent.
		return fmt.Errorf("nntp: %w", err)
	}
	nc := cn.netConn
	if deadline, ok := ctx.Deadline(); ok {
		_ = nc.SetDeadline(deadline)
	}
	// Cancelling ctx interrupts any read or write in progress.
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = nc.SetDeadline(time.Unix(1, 0))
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
		cn.closeConn()
		return fmt.Errorf("nntp: %w", cause)
	}
	_ = nc.SetDeadline(time.Time{})

	var drop dropError
	keep := true
	if errors.As(err, &drop) {
		err, keep = drop.error, false
	}
	var synced syncedError
	if errors.As(err, &synced) {
		err = synced.error
	} else {
		var nntpErr *Error
		keep = keep && errors.As(err, &nntpErr)
	}
	switch {
	case err == nil:
		return nil
	case keep:
		return err
	case cn.client.closing.Load():
		// Close closed the connection under op.
		cn.closeConn()
		return ErrClosed
	default:
		cn.closeConn()
		return err
	}
}

// open reports whether the connection is open.
func (cn *conn) open() bool { return cn.text != nil }

// closeConn closes the connection, which must be open. That Close already
// closed it is not an error.
func (cn *conn) closeConn() error {
	err := cn.text.Close()
	cn.text = nil
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("nntp: %w", err)
	}
	return nil
}

// quit sends QUIT, waiting quitTimeout at most for the reply, and closes
// the connection, which must be open.
func (cn *conn) quit() error {
	// The reply does not matter: the connection is closed either way.
	_ = cn.netConn.SetDeadline(time.Now().Add(quitTimeout))
	_, _, _ = cn.cmd("QUIT")
	return cn.closeConn()
}

// cmd sends a command line and reads the status line of the reply.
func (cn *conn) cmd(format string, args ...any) (code int, msg string, err error) {
	if err := cn.text.PrintfLine(format, args...); err != nil {
		return 0, "", fmt.Errorf("nntp: sending command: %w", err)
	}
	return cn.readReply()
}

// readReply reads the status line of a reply, whatever its code.
func (cn *conn) readReply() (code int, msg string, err error) {
	line, err := cn.text.ReadLine()
	if err != nil {
		return 0, "", fmt.Errorf("nntp: reading reply: %w", err)
	}
	cn.replied = true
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
