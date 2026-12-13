package nntp

import (
	"context"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

const (
	testUser     = "alice"
	testPassword = "s3cret pass phrase"
)

func TestAuthenticate(t *testing.T) {
	tests := map[string]func(t *testing.T, tc *textproto.Conn){
		"username only": func(t *testing.T, tc *textproto.Conn) {
			expectLine(t, tc, "AUTHINFO USER "+testUser)
			_ = tc.PrintfLine("281 Authentication accepted")
		},
		"username and password": func(t *testing.T, tc *textproto.Conn) {
			expectLine(t, tc, "AUTHINFO USER "+testUser)
			_ = tc.PrintfLine("381 Password required")
			expectLine(t, tc, "AUTHINFO PASS "+testPassword)
			_ = tc.PrintfLine("281 Authentication accepted")
		},
	}
	for name, script := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(tc *textproto.Conn) {
				greet(tc)
				script(t, tc)
				expectQuit(t, tc)
			})
			c := dialTest(t, addr)
			Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).IsOk()
			Assert.That(isOpen(c)).IsTrue()
		})
	}
}

// TestAuthenticateRejected checks that failure replies are returned as an
// *Error and leave the connection usable.
func TestAuthenticateRejected(t *testing.T) {
	tests := map[string]struct {
		pass bool   // whether the server asks for the password
		line string // the failure reply
		code int
	}{
		"bad password":    {true, "481 Authentication failed", StatusAuthRejected},
		"bad username":    {false, "481 Authentication rejected", StatusAuthRejected},
		"out of sequence": {false, "482 Authentication commands issued out of sequence", StatusAuthOutOfSequence},
		"needs TLS":       {false, "483 Encryption required", StatusEncryptionRequired},
		"not allowed":     {false, "502 Command unavailable", StatusPermanentlyUnavailable},
		"password failed": {true, "502 Password rejected", StatusPermanentlyUnavailable},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(conn *textproto.Conn) {
				greet(conn)
				expectLine(t, conn, "AUTHINFO USER "+testUser)
				if tc.pass {
					_ = conn.PrintfLine("381 Password required")
					expectLine(t, conn, "AUTHINFO PASS "+testPassword)
				}
				_ = conn.PrintfLine("%s", tc.line)
				expectQuit(t, conn)
			})
			c := dialTest(t, addr)
			err := c.Authenticate(context.Background(), testUser, testPassword)
			var nntpErr *Error
			Assert.That(err).IsErrorAs(&nntpErr)
			stopOnFailure(t)
			Assert.That(nntpErr.Code).IsEqualTo(tc.code)
			Assert.That(err.Error()).IsEqualTo("nntp: " + tc.line)
			Assert.That(strings.Contains(err.Error(), testPassword)).IsFalse()
			Assert.That(isOpen(c)).IsTrue()
		})
	}
}

// TestAuthenticateUnexpectedReply checks that replies that are neither
// success nor failure close the connection.
func TestAuthenticateUnexpectedReply(t *testing.T) {
	tests := map[string]struct {
		pass bool   // whether the server asks for the password
		line string // the unexpected reply
	}{
		"greeting after USER":  {false, "200 Hello"},
		"article after USER":   {false, "220 0 <a@b>"},
		"password after PASS":  {true, "381 Password required"},
		"informational":        {false, "100 Help text follows"},
		"greeting after PASS":  {true, "201 Hello"},
		"continuation on PASS": {true, "340 Send article"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(conn *textproto.Conn) {
				greet(conn)
				expectLine(t, conn, "AUTHINFO USER "+testUser)
				if tc.pass {
					_ = conn.PrintfLine("381 Password required")
					expectLine(t, conn, "AUTHINFO PASS "+testPassword)
				}
				_ = conn.PrintfLine("%s", tc.line)
				waitForClose(conn)
			})
			c := dialTest(t, addr)
			err := c.Authenticate(context.Background(), testUser, testPassword)
			Assert.That(err).Wraps(ErrUnexpectedResponse)
			Assert.That(strings.Contains(err.Error(), testPassword)).IsFalse()
			Assert.That(isOpen(c)).IsFalse()
			Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).Wraps(ErrClosed)
		})
	}
}

// TestAuthenticateInvalidArgument checks that credentials that cannot be
// sent are rejected before anything is sent.
func TestAuthenticateInvalidArgument(t *testing.T) {
	tests := map[string]struct {
		username string
		password string
	}{
		"empty username":   {"", testPassword},
		"CRLF in username": {"alice\r\nQUIT", testPassword},
		"LF in username":   {"alice\nQUIT", testPassword},
		"CR in password":   {testUser, "secret\rQUIT"},
		"LF in password":   {testUser, "secret\nQUIT"},
		"NUL in password":  {testUser, "secret\x00"},
		"both empty":       {"", ""},
		"CRLF in both":     {"a\r\n", "secret\r\n"},
		"NUL in username":  {"\x00", testPassword},
		"password is CRLF": {testUser, "\r\n"},
		"trailing LF":      {testUser + "\n", testPassword},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			// Nothing is sent before QUIT.
			addr := fakeServer(t, nil, func(conn *textproto.Conn) {
				greet(conn)
				expectQuit(t, conn)
			})
			c := dialTest(t, addr)
			err := c.Authenticate(context.Background(), tc.username, tc.password)
			Assert.That(err).Wraps(ErrInvalidArgument)
			if tc.password != "" {
				Assert.That(strings.Contains(err.Error(), tc.password)).IsFalse()
			}
			Assert.That(isOpen(c)).IsTrue()
		})
	}
}

// TestAuthenticateNoPassword checks that an empty password is allowed for
// a server that accepts the username alone, and is reported, without being
// sent, to a server that asks for a password.
func TestAuthenticateNoPassword(t *testing.T) {
	t.Run("not asked for", func(t *testing.T) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			if expectLine(t, tc, "AUTHINFO USER "+testUser) {
				_ = tc.PrintfLine("281 Authentication accepted")
			}
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		Assert.That(c.Authenticate(context.Background(), testUser, "")).IsOk()
		Assert.That(isOpen(c)).IsTrue()
	})

	t.Run("asked for", func(t *testing.T) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			if expectLine(t, tc, "AUTHINFO USER "+testUser) {
				_ = tc.PrintfLine("381 Password required")
			}
			// No AUTHINFO PASS is sent.
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		err := c.Authenticate(context.Background(), testUser, "")
		Assert.That(err).Wraps(ErrInvalidArgument)
		var nntpErr *Error
		Assert.That(err).IsNotErrorAs(&nntpErr)
		Assert.That(isOpen(c)).IsTrue()
	})
}

// TestAuthenticateSpaces checks that a password with spaces is sent as is.
func TestAuthenticateSpaces(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectLine(t, tc, "AUTHINFO USER first last")
		_ = tc.PrintfLine("381 Password required")
		expectLine(t, tc, "AUTHINFO PASS  two  spaces ")
		_ = tc.PrintfLine("281 Authentication accepted")
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)
	Assert.That(c.Authenticate(context.Background(), "first last", " two  spaces ")).IsOk()
}

func TestAuthenticateContext(t *testing.T) {
	Assert := assert.With(t)

	// The server never answers the password.
	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectLine(t, tc, "AUTHINFO USER "+testUser)
		_ = tc.PrintfLine("381 Password required")
		waitForClose(tc)
	})
	c := dialTest(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := c.Authenticate(ctx, testUser, testPassword)
	Assert.That(err).Wraps(context.DeadlineExceeded)
	Assert.That(isOpen(c)).IsFalse()
}

// TestAuthenticateContextDone checks that a context that is already done
// sends nothing and leaves the connection usable.
func TestAuthenticateContextDone(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	Assert.That(c.Authenticate(ctx, testUser, testPassword)).Wraps(context.Canceled)
	Assert.That(isOpen(c)).IsTrue()
}

// TestAuthenticateConnectionLost checks that a server that hangs up is
// reported and closes the Client.
func TestAuthenticateConnectionLost(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectLine(t, tc, "AUTHINFO USER "+testUser)
	})
	c := dialTest(t, addr)
	err := c.Authenticate(context.Background(), testUser, testPassword)
	Assert.That(err).IsError()
	Assert.That(err).DoesNotWrap(ErrClosed)
	Assert.That(isOpen(c)).IsFalse()
	Assert.That(c.Authenticate(context.Background(), testUser, testPassword)).Wraps(ErrClosed)
}
