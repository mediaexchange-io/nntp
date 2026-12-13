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
// they serve articles.
//
// If the server accepts the username alone, the password is not sent, and
// may be empty. If it is empty and the server asks for one, Authenticate
// returns ErrInvalidArgument, and the connection stays usable. Without
// WithTLS the password is sent unencrypted.
//
// A rejected login is returned as an *Error, normally with code
// StatusAuthRejected; StatusAuthOutOfSequence means the client has already
// authenticated, and StatusPermanentlyUnavailable that the server does not
// allow it. The connection stays usable after these. Errors never include
// the password.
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
	return c.do(ctx, func() error {
		code, msg, err := c.cmd("AUTHINFO USER %s", username)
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

		code, msg, err = c.cmd("AUTHINFO PASS %s", password)
		if err != nil {
			return err
		}
		if code != StatusAuthAccepted {
			return replyError(code, msg)
		}
		return nil
	})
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
