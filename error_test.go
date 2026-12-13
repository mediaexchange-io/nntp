package nntp

import (
	"testing"

	"github.com/aegisdesign-io/assert"
)

func TestError(t *testing.T) {
	tests := map[string]struct {
		err  *Error
		want string
	}{
		"message":    {&Error{Code: StatusNoSuchArticle, Message: "No Such Article Found"}, "nntp: 430 No Such Article Found"},
		"no message": {&Error{Code: StatusAuthRejected}, "nntp: 481"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.With(t).That(tc.err.Error()).IsEqualTo(tc.want)
		})
	}
}

// TestReplyError checks how replies with an unexpected code are reported.
func TestReplyError(t *testing.T) {
	tests := map[string]struct {
		code    int
		failure bool // whether the reply is an *Error
	}{
		"informational": {100, false},
		"success":       {200, false},
		"continuation":  {381, false},
		"lowest 4xx":    {400, true},
		"highest 5xx":   {599, true},
		"out of range":  {600, false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			err := replyError(tc.code, "text")
			var nntpErr *Error
			if tc.failure {
				Assert.That(err).IsErrorAs(&nntpErr)
				Assert.That(err).DoesNotWrap(ErrUnexpectedResponse)
			} else {
				Assert.That(err).IsNotErrorAs(&nntpErr)
				Assert.That(err).Wraps(ErrUnexpectedResponse)
			}
		})
	}
}
