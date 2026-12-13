package nntp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
)

// ErrInvalidMessageID reports a message-ID that cannot be sent to the
// server. It is returned without contacting the server.
var ErrInvalidMessageID = errors.New("nntp: invalid message-ID")

// maxMessageIDLen is the longest message-ID RFC 3977 allows, angle brackets
// included.
const maxMessageIDLen = 250

// Article downloads the article with the given message-ID, headers and body,
// using the ARTICLE command, and writes it to w. It returns the number of
// bytes written.
//
// messageID may be given with its angle brackets, as in
// "<part1of10.abc@news.example>", or without them, as NZB files list
// segments: "part1of10.abc@news.example". Surrounding white space is
// removed. A message-ID that is empty, has unbalanced brackets, holds
// characters other than printable US-ASCII (or a '<' or '>' inside the
// brackets), or is longer than 250 bytes with its brackets is reported as
// ErrInvalidMessageID.
//
// The article is written as the server sends it, minus the dot-stuffing of
// the NNTP transfer encoding and the terminating "." line, except that line
// endings are written as LF rather than CRLF. The headers end at the first
// empty line. yEnc-encoded data never holds a bare CR or LF, so this does not
// affect decoding it.
//
// If the server does not have the article, Article returns an *Error with
// code StatusNoSuchArticle; servers that require authentication answer
// StatusAuthRequired. If writing to w fails, Article reads the rest of the
// article from the server, so that the connection stays usable, and returns
// the write error. If the download fails partway, w holds part of the
// article.
//
// Article may be called from several goroutines at once: up to the limits
// set by WithMaxDownloads and SetMaxDownloads, the downloads run at the
// same time, each on its own connection, and the others wait for a free
// one. ctx also bounds that wait.
//
// Every download counts in the speed and totals Stats returns. To follow
// the parts of a multi-part file together, pass a ctx from WithTransfer.
func (c *Client) Article(ctx context.Context, messageID string, w io.Writer) (int64, error) {
	return c.fetch(ctx, "ARTICLE", StatusArticleFollows, messageID, w)
}

// Body downloads the body of the article with the given message-ID, using
// the BODY command, and writes it to w. It returns the number of bytes
// written. It is the command to use for binary downloads, which need only
// the body.
//
// It works as Article does, except that it writes only the body.
func (c *Client) Body(ctx context.Context, messageID string, w io.Writer) (int64, error) {
	return c.fetch(ctx, "BODY", StatusBodyFollows, messageID, w)
}

// fetch sends the command verb for the article messageID, expecting the
// code want followed by the article's data, which it copies to w.
func (c *Client) fetch(ctx context.Context, verb string, want int, messageID string, w io.Writer) (int64, error) {
	id, err := normalizeMessageID(messageID)
	if err != nil {
		return 0, err
	}
	tr := transferFrom(ctx)
	tr.begin()
	// counted is the bytes received, which differs from n, the bytes
	// written, if w fails.
	var n, counted int64
	err = c.do(ctx, true, func(cn *conn) error {
		global.active.Add(1)
		defer global.active.Add(-1)
		tr.callStarted()
		defer tr.callEnded()

		code, msg, err := cn.cmd("%s %s", verb, id)
		if err != nil {
			return err
		}
		if code != want {
			return replyError(code, msg)
		}

		data := &countingReader{r: cn.text.DotReader(), tr: tr, n: &counted}
		ew := &errWriter{w: w}
		n, err = io.Copy(ew, data)
		if err == nil {
			return nil
		}
		if ew.err == nil && !errors.Is(err, io.ErrShortWrite) {
			return fmt.Errorf("nntp: reading %s: %w", id, err)
		}
		// w failed: read the rest so that the connection stays in step.
		if _, err := io.Copy(io.Discard, data); err != nil {
			return fmt.Errorf("nntp: reading %s: %w", id, err)
		}
		return syncedError{fmt.Errorf("nntp: writing %s: %w", id, err)}
	})
	tr.partEnded(id, counted, err == nil)
	return n, err
}

// errWriter records the error of the Writer it wraps.
type errWriter struct {
	w   io.Writer
	err error
}

func (ew *errWriter) Write(p []byte) (int, error) {
	n, err := ew.w.Write(p)
	if err != nil {
		ew.err = err
	}
	return n, err
}

// normalizeMessageID returns messageID with surrounding white space removed
// and angle brackets added if it has none, or ErrInvalidMessageID if the
// result is not a message-ID that can be sent.
func normalizeMessageID(messageID string) (string, error) {
	invalid := func(reason string) error {
		return fmt.Errorf("%w %q: %s", ErrInvalidMessageID, messageID, reason)
	}
	id := strings.TrimSpace(messageID)
	if id == "" {
		return "", invalid("empty")
	}
	opened, closed := strings.HasPrefix(id, "<"), strings.HasSuffix(id, ">")
	switch {
	case !opened && !closed:
		id = "<" + id + ">"
	case opened != closed:
		return "", invalid("unbalanced angle brackets")
	}
	inner := id[1 : len(id)-1]
	if inner == "" {
		return "", invalid("empty")
	}
	for i := 0; i < len(inner); i++ {
		// RFC 3977 section 3.6: printable US-ASCII, no '>' inside. '<' is
		// rejected too: it is almost certainly a mistake.
		if b := inner[i]; b <= ' ' || b >= 0x7f || b == '<' || b == '>' {
			return "", invalid("must hold only printable US-ASCII characters")
		}
	}
	if len(id) > maxMessageIDLen {
		return "", invalid(fmt.Sprintf("longer than %d bytes", maxMessageIDLen))
	}
	return id, nil
}
