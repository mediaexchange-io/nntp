package nntp

import "fmt"

// NNTP status codes used by this package, from RFC 3977 and, for the
// authentication codes, RFC 4643.
const (
	StatusPostingAllowed         = 200 // Service available, posting allowed
	StatusPostingProhibited      = 201 // Service available, posting prohibited
	StatusArticleFollows         = 220 // Article follows (ARTICLE)
	StatusBodyFollows            = 222 // Body follows (BODY)
	StatusAuthAccepted           = 281 // Authentication accepted
	StatusPasswordRequired       = 381 // Password required
	StatusServiceUnavailable     = 400 // Service temporarily unavailable
	StatusNoSuchArticle          = 430 // No article with that message-id
	StatusAuthRequired           = 480 // Authentication required
	StatusAuthRejected           = 481 // Authentication failed or rejected
	StatusAuthOutOfSequence      = 482 // Authentication commands issued out of sequence
	StatusEncryptionRequired     = 483 // Encryption or stronger authentication required
	StatusUnknownCommand         = 500 // Unknown command
	StatusSyntaxError            = 501 // Syntax error in command
	StatusPermanentlyUnavailable = 502 // Service or command permanently unavailable
)

// Error is a failure reply (a 4xx or 5xx status) from the server, such as
//
//	430 No Such Article Found
//
// Code is the status code, which the Status* constants name, and Message the
// rest of the reply line, as the server sent it. Check for a particular
// failure with errors.As:
//
//	var nntpErr *nntp.Error
//	if errors.As(err, &nntpErr) && nntpErr.Code == nntp.StatusNoSuchArticle {
//		// The server does not have the article.
//	}
//
// A failure reply leaves the connection usable, except when it is the
// server's greeting.
type Error struct {
	Code    int
	Message string
}

// Error implements the error interface.
func (e *Error) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("nntp: %d", e.Code)
	}
	return fmt.Sprintf("nntp: %d %s", e.Code, e.Message)
}
