package nntp

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrInvalidArgument reports a username or password that cannot be sent: an
// empty username, a username or password that contains CR, LF or NUL, or an
// empty password when the server asks for one. Except in that last case it
// is returned without contacting the server. Its message never includes the
// password.
var ErrInvalidArgument = errors.New("nntp: invalid argument")

// Authenticate logs in with username and password, using AUTHINFO USER and
// AUTHINFO PASS (RFC 4643). Most Usenet providers require it before
// they serve articles. Call it before downloading.
//
// Authenticate logs in one connection, choosing one that has not logged in
// yet if there is one. Once it succeeds, the Client keeps the username and
// password, and logs in each of its other connections with them before its
// first download, including connections it opens later. A download whose
// connection fails to log in returns that error, and the connection is
// closed.
//
// Calling Authenticate again with the same username and password does
// nothing and returns nil. Calling it with others logs in a connection that
// has not logged in, opening a new one if every connection has; once it
// succeeds, the connections that logged in with the old credentials are
// closed, at once if they are idle and otherwise when their call ends.
//
// If the server accepts the username alone, the password is not sent, and
// may be empty. If it is empty and the server asks for one, Authenticate
// returns ErrInvalidArgument, and the connection stays usable. Without
// WithTLS the password is sent unencrypted.
//
// A rejected login is returned as an *Error, normally with code
// StatusAuthRejected; StatusAuthOutOfSequence means the connection has
// already logged in, and StatusPermanentlyUnavailable that the server does
// not allow it. The connection stays usable after these, and the Client
// keeps the credentials of the last successful Authenticate, if any. Errors
// never include the password.
//
// Authenticate counts against the Client's limit on concurrent calls (see
// WithMaxDownloads), but not against SetMaxDownloads.
func (c *Client) Authenticate(ctx context.Context, username, password string) error {
	if username == "" {
		return fmt.Errorf("%w: empty username", ErrInvalidArgument)
	}
	if err := checkCredential("username", username); err != nil {
		return err
	}
	// An empty password is checked only if the server asks for one.
	if err := checkCredential("password", password); err != nil {
		return err
	}
	if c.closing.Load() {
		return ErrClosed
	}
	if c.hasLogin(username, password) {
		return nil
	}

	l, err := c.acquire(ctx, false, true)
	if err != nil {
		return err
	}
	defer l.release()
	if l.cn.authGen != 0 {
		// Every connection has logged in. A connection cannot log in
		// twice (the server would answer StatusAuthOutOfSequence), so
		// log in a new one in its place.
		if c.hasLogin(username, password) {
			// A concurrent Authenticate did it already.
			return nil
		}
		l.cn.closeConn()
		if err := l.dial(ctx); err != nil {
			return err
		}
	}
	return l.run(ctx, func(cn *conn) error {
		if err := cn.login(username, password); err != nil {
			return err
		}
		c.loggedIn(cn, username, password)
		return nil
	})
}

// hasLogin reports whether username and password are the credentials of
// the last successful Authenticate.
func (c *Client) hasLogin(username, password string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen != 0 && c.user == username && c.pass == password
}

// loggedIn records that cn, which the caller holds, has logged in with
// username and password. If they are new credentials, it closes the idle
// connections that logged in with the old ones; release closes the others.
func (c *Client) loggedIn(cn *conn, username, password string) {
	c.mu.Lock()
	if c.gen == 0 || c.user != username || c.pass != password {
		c.user, c.pass = username, password
		c.gen++
	}
	cn.authGen = c.gen
	var stale []*conn
	idle := c.idle[:0]
	for _, other := range c.idle {
		if other.authGen != 0 && other.authGen != c.gen {
			stale = append(stale, other)
		} else {
			idle = append(idle, other)
		}
	}
	clear(c.idle[len(idle):])
	c.idle = idle
	c.mu.Unlock()

	// They no longer belong to the Client, so Close does not see them.
	for _, other := range stale {
		_ = other.closeConn()
	}
}

// login sends AUTHINFO USER, and AUTHINFO PASS if the server asks for it.
func (cn *conn) login(username, password string) error {
	code, msg, err := cn.cmd("AUTHINFO USER %s", username)
	if err != nil {
		return err
	}
	switch code {
	case StatusAuthAccepted:
		return nil
	case StatusPasswordRequired:
	default:
		return replyError(code, msg)
	}
	if password == "" {
		// The reply has been read: the connection is in step.
		return syncedError{fmt.Errorf("%w: the server asks for a password, but it is empty", ErrInvalidArgument)}
	}

	code, msg, err = cn.cmd("AUTHINFO PASS %s", password)
	if err != nil {
		return err
	}
	if code != StatusAuthAccepted {
		return replyError(code, msg)
	}
	return nil
}

// checkCredential reports whether value, the named credential, can be sent
// on an AUTHINFO command line. It does not check that value is not empty.
// The error does not include value.
func checkCredential(name, value string) error {
	if strings.ContainsAny(value, "\r\n\x00") {
		return fmt.Errorf("%w: %s contains CR, LF or NUL", ErrInvalidArgument, name)
	}
	return nil
}
