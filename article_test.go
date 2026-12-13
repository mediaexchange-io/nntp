package nntp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/textproto"
	"strings"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

const testMessageID = "<part1of10.abc123@news.example>"

// fetchMethod is Article or Body, with the command it sends and the code
// that introduces its data.
type fetchMethod struct {
	name  string
	verb  string
	code  int
	fetch func(c *Client, ctx context.Context, messageID string, w io.Writer) (int64, error)
}

var fetchMethods = []fetchMethod{
	{"Article", "ARTICLE", StatusArticleFollows, (*Client).Article},
	{"Body", "BODY", StatusBodyFollows, (*Client).Body},
}

// forEachMethod runs test as a subtest for Article and for Body.
func forEachMethod(t *testing.T, test func(t *testing.T, m fetchMethod)) {
	for _, m := range fetchMethods {
		t.Run(m.name, func(t *testing.T) { test(t, m) })
	}
}

// expectFetch expects the method's command for id and answers with its
// success code followed by raw, sent as is.
func expectFetch(t *testing.T, tc *textproto.Conn, m fetchMethod, id, raw string) {
	t.Helper()
	if expectLine(t, tc, m.verb+" "+id) {
		_ = tc.PrintfLine("%d 0 %s", m.code, id)
		writeRaw(tc, raw)
	}
}

func TestFetch(t *testing.T) {
	// The wire form, with CRLF line endings and dot-stuffing.
	const article = "Path: news.example!not-for-mail\r\n" +
		"From: poster@example.com\r\n" +
		"Subject: [1/10] - \"file.rar\" yEnc (1/10)\r\n" +
		"Message-ID: " + testMessageID + "\r\n" +
		"\r\n" +
		"=ybegin part=1 line=128 size=10 name=file.rar\r\n" +
		"..starts with a dot\r\n" +
		"...two dots\r\n" +
		". \r\n" +
		"\r\n" +
		"=yend size=10 part=1\r\n" +
		".\r\n"
	const want = "Path: news.example!not-for-mail\n" +
		"From: poster@example.com\n" +
		"Subject: [1/10] - \"file.rar\" yEnc (1/10)\n" +
		"Message-ID: " + testMessageID + "\n" +
		"\n" +
		"=ybegin part=1 line=128 size=10 name=file.rar\n" +
		".starts with a dot\n" +
		"..two dots\n" +
		" \n" +
		"\n" +
		"=yend size=10 part=1\n"

	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			expectFetch(t, tc, m, testMessageID, article)
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		var buf bytes.Buffer
		n, err := m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(buf.String()).IsEqualTo(want)
		Assert.That(n).IsEqualTo(int64(len(want)))
		Assert.That(isOpen(c)).IsTrue()
	})
}

// TestFetchEmpty checks an article with no data at all.
func TestFetchEmpty(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			expectFetch(t, tc, m, testMessageID, ".\r\n")
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		var buf bytes.Buffer
		n, err := m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(n).IsEqualTo(0)
		Assert.That(buf.Len()).IsEqualTo(0)
	})
}

// TestFetchBareLF checks that data from a server that ends lines with LF
// alone is decoded too.
func TestFetchBareLF(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			expectFetch(t, tc, m, testMessageID, "line one\n..dot\n.\n")
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		var buf bytes.Buffer
		_, err := m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(buf.String()).IsEqualTo("line one\n.dot\n")
	})
}

// TestFetchLarge downloads a yEnc-like body of about 1 MiB.
func TestFetchLarge(t *testing.T) {
	// Lines of 128 bytes of any value but NUL, CR and LF, as yEnc sends
	// them; some start with a dot.
	rng := rand.New(rand.NewPCG(1, 2))
	var want bytes.Buffer
	for want.Len() < 1<<20 {
		line := make([]byte, 128)
		for i := range line {
			b := byte(rng.IntN(256))
			for b == 0 || b == '\r' || b == '\n' {
				b = byte(rng.IntN(256))
			}
			line[i] = b
		}
		if rng.IntN(10) == 0 {
			line[0] = '.'
		}
		want.Write(line)
		want.WriteByte('\n')
	}

	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			if expectLine(t, tc, m.verb+" "+testMessageID) {
				_ = tc.PrintfLine("%d 0 %s", m.code, testMessageID)
				// DotWriter sends CRLF line endings and dot-stuffs.
				w := tc.DotWriter()
				_, _ = w.Write(want.Bytes())
				_ = w.Close()
			}
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		var buf bytes.Buffer
		n, err := m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(n).IsEqualTo(int64(want.Len()))
		Assert.That(bytes.Equal(buf.Bytes(), want.Bytes())).IsTrue()
	})
}

// TestFetchMessageIDForms checks the message-IDs that are accepted and the
// form they are sent in.
func TestFetchMessageIDForms(t *testing.T) {
	longest := "<" + strings.Repeat("a", maxMessageIDLen-2) + ">"
	tests := map[string]struct {
		id   string
		sent string
	}{
		"brackets":         {testMessageID, testMessageID},
		"NZB segment":      {"part1of10.abc123@news.example", testMessageID},
		"white space":      {" \tpart1of10.abc123@news.example\r\n", testMessageID},
		"bracketed spaces": {" " + testMessageID + " ", testMessageID},
		"punctuation":      {"!#$%&'*+-/=?^_`{|}~\"(),.:;[]\\@x", "<!#$%&'*+-/=?^_`{|}~\"(),.:;[]\\@x>"},
		"no at sign":       {"abc", "<abc>"},
		"longest":          {longest, longest},
		"longest bare":     {longest[1 : len(longest)-1], longest},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(conn *textproto.Conn) {
				greet(conn)
				expectFetch(t, conn, fetchMethods[1], tc.sent, "body\r\n.\r\n")
				expectQuit(t, conn)
			})
			c := dialTest(t, addr)
			var buf bytes.Buffer
			_, err := c.Body(context.Background(), tc.id, &buf)
			Assert.That(err).IsOk()
			Assert.That(buf.String()).IsEqualTo("body\n")
		})
	}
}

// TestFetchInvalidMessageID checks that message-IDs that cannot be sent are
// rejected before anything is sent.
func TestFetchInvalidMessageID(t *testing.T) {
	tests := map[string]string{
		"empty":            "",
		"blank":            " \t\r\n",
		"empty brackets":   "<>",
		"no closing":       "<abc@x",
		"no opening":       "abc@x>",
		"open bracket":     "<",
		"close bracket":    ">",
		"space":            "abc def@x",
		"tab":              "<abc\tdef@x>",
		"command":          "abc@x>\r\nQUIT\r\n<x",
		"CRLF":             "abc\r\n@x",
		"NUL":              "abc\x00@x",
		"DEL":              "abc\x7f@x",
		"non-ASCII":        "café@x",
		"inner open":       "<a<b@x>",
		"inner close":      "<a>b@x>",
		"nested":           "<<abc@x>>",
		"too long":         "<" + strings.Repeat("a", maxMessageIDLen-1) + ">",
		"too long bare":    strings.Repeat("a", maxMessageIDLen-1),
		"brackets reverse": ">abc<",
	}
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		// Nothing is sent before QUIT.
		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		for name, id := range tests {
			t.Run(name, func(t *testing.T) {
				Assert := assert.With(t)

				var buf bytes.Buffer
				n, err := m.fetch(c, context.Background(), id, &buf)
				Assert.That(err).Wraps(ErrInvalidMessageID)
				Assert.That(err.Error()).HasPrefix("nntp: invalid message-ID")
				Assert.That(n).IsEqualTo(0)
				Assert.That(buf.Len()).IsEqualTo(0)
			})
		}
		assert.With(t).That(isOpen(c)).IsTrue()
	})
}

// TestFetchNoSuchArticle checks that a missing article is reported as an
// *Error and leaves the connection usable.
func TestFetchNoSuchArticle(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			if expectLine(t, tc, m.verb+" <missing@x>") {
				_ = tc.PrintfLine("430 No Such Article Found")
			}
			expectFetch(t, tc, m, testMessageID, "found\r\n.\r\n")
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		var buf bytes.Buffer
		n, err := m.fetch(c, context.Background(), "missing@x", &buf)
		var nntpErr *Error
		Assert.That(err).IsErrorAs(&nntpErr)
		stopOnFailure(t)
		Assert.That(nntpErr.Code).IsEqualTo(StatusNoSuchArticle)
		Assert.That(err.Error()).IsEqualTo("nntp: 430 No Such Article Found")
		Assert.That(n).IsEqualTo(0)
		Assert.That(buf.Len()).IsEqualTo(0)

		n, err = m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(n).IsEqualTo(6)
		Assert.That(buf.String()).IsEqualTo("found\n")
	})
}

// TestFetchFailureCodeOnly checks that a failure reply without a message
// is still an *Error and leaves the connection usable.
func TestFetchFailureCodeOnly(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			if expectLine(t, tc, m.verb+" <missing@x>") {
				writeRaw(tc, "430\r\n")
			}
			expectFetch(t, tc, m, testMessageID, "found\r\n.\r\n")
			expectQuit(t, tc)
		})
		c := dialTest(t, addr)
		_, err := m.fetch(c, context.Background(), "missing@x", io.Discard)
		var nntpErr *Error
		Assert.That(err).IsErrorAs(&nntpErr)
		stopOnFailure(t)
		Assert.That(nntpErr.Code).IsEqualTo(StatusNoSuchArticle)
		Assert.That(nntpErr.Message).IsEqualTo("")
		Assert.That(err.Error()).IsEqualTo("nntp: 430")
		Assert.That(isOpen(c)).IsTrue()

		var buf bytes.Buffer
		_, err = m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(buf.String()).IsEqualTo("found\n")
	})
}

// TestFetchFailureReplies checks other failure replies.
func TestFetchFailureReplies(t *testing.T) {
	tests := map[string]int{
		"480 Authentication required":         StatusAuthRequired,
		"483 Encryption required":             StatusEncryptionRequired,
		"500 Unknown command":                 StatusUnknownCommand,
		"501 Syntax error":                    StatusSyntaxError,
		"502 Permission denied":               StatusPermanentlyUnavailable,
		"400 Service temporarily unavailable": StatusServiceUnavailable,
		"423 No article with that number":     423,
	}
	for line, code := range tests {
		t.Run(line, func(t *testing.T) {
			Assert := assert.With(t)

			addr := fakeServer(t, nil, func(tc *textproto.Conn) {
				greet(tc)
				if expectLine(t, tc, "ARTICLE "+testMessageID) {
					_ = tc.PrintfLine("%s", line)
				}
				expectQuit(t, tc)
			})
			c := dialTest(t, addr)
			_, err := c.Article(context.Background(), testMessageID, io.Discard)
			var nntpErr *Error
			Assert.That(err).IsErrorAs(&nntpErr)
			stopOnFailure(t)
			Assert.That(nntpErr.Code).IsEqualTo(code)
			Assert.That(isOpen(c)).IsTrue()
		})
	}
}

// TestFetchUnexpectedReply checks that a success code for another command,
// which may be followed by data the client cannot tell apart from the next
// reply, closes the connection.
func TestFetchUnexpectedReply(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		other := fetchMethods[0]
		if other.verb == m.verb {
			other = fetchMethods[1]
		}
		tests := map[string]int{
			"other command": other.code,
			"head":          221,
			"stat":          223,
			"informational": 100,
			"continuation":  340,
		}
		for name, code := range tests {
			t.Run(name, func(t *testing.T) {
				Assert := assert.With(t)

				addr := fakeServer(t, nil, func(tc *textproto.Conn) {
					greet(tc)
					if expectLine(t, tc, m.verb+" "+testMessageID) {
						_ = tc.PrintfLine("%d 0 %s", code, testMessageID)
						writeRaw(tc, "data\r\n.\r\n")
					}
					waitForClose(tc)
				})
				c := dialTest(t, addr)
				var buf bytes.Buffer
				_, err := m.fetch(c, context.Background(), testMessageID, &buf)
				Assert.That(err).Wraps(ErrUnexpectedResponse)
				Assert.That(buf.Len()).IsEqualTo(0)
				Assert.That(isOpen(c)).IsFalse()
			})
		}
	})
}

// failingWriter accepts limit bytes, then fails.
type failingWriter struct {
	limit   int
	written int
}

var errWriteFailed = errors.New("disk full")

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		n := w.limit - w.written
		w.written = w.limit
		return n, errWriteFailed
	}
	w.written += len(p)
	return len(p), nil
}

// shortWriter reports writing less than it was given, without an error.
type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) / 2, nil }

// TestFetchWriterError checks that a failing writer is reported, and that
// the rest of the article is read so the connection stays usable.
func TestFetchWriterError(t *testing.T) {
	data := strings.Repeat("0123456789abcdef0123456789abcdef\r\n", 4096) + ".\r\n"
	tests := map[string]struct {
		w    io.Writer
		want error
	}{
		"error":       {&failingWriter{limit: 1000}, errWriteFailed},
		"short write": {shortWriter{}, io.ErrShortWrite},
	}
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				Assert := assert.With(t)

				addr := fakeServer(t, nil, func(conn *textproto.Conn) {
					greet(conn)
					expectFetch(t, conn, m, testMessageID, data)
					expectFetch(t, conn, m, "<next@x>", "next\r\n.\r\n")
					expectQuit(t, conn)
				})
				c := dialTest(t, addr)
				_, err := m.fetch(c, context.Background(), testMessageID, tc.w)
				Assert.That(err).Wraps(tc.want)
				Assert.That(err.Error()).HasPrefix("nntp: writing " + testMessageID + ": ")
				Assert.That(isOpen(c)).IsTrue()

				var buf bytes.Buffer
				_, err = m.fetch(c, context.Background(), "next@x", &buf)
				Assert.That(err).IsOk()
				Assert.That(buf.String()).IsEqualTo("next\n")
			})
		}
	})
}

// TestFetchWriterErrorThenTruncated checks that a connection lost while
// reading the rest of the article after a writer error closes the Client.
func TestFetchWriterErrorThenTruncated(t *testing.T) {
	Assert := assert.With(t)

	data := strings.Repeat("0123456789abcdef0123456789abcdef\r\n", 4096)
	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectFetch(t, tc, fetchMethods[1], testMessageID, data)
	})
	c := dialTest(t, addr)
	_, err := c.Body(context.Background(), testMessageID, &failingWriter{limit: 10})
	Assert.That(err).Wraps(io.ErrUnexpectedEOF)
	Assert.That(err).DoesNotWrap(errWriteFailed)
	Assert.That(isOpen(c)).IsFalse()
}

// TestFetchTruncated checks that an article cut short is reported and
// closes its connection, and that the next call opens a new one.
func TestFetchTruncated(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServerN(t, nil, 2, func(i int, tc *textproto.Conn) {
			greet(tc)
			if i == 0 {
				expectFetch(t, tc, m, testMessageID, "first line\r\nsecond")
				return
			}
			// The next call opens a new connection.
			expectFetch(t, tc, m, testMessageID, "whole\r\n.\r\n")
			expectQuit(t, tc)
		})
		dialer := &recordingDialer{}
		c := dialTest(t, addr, WithDialer(dialer))
		var buf bytes.Buffer
		n, err := m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).Wraps(io.ErrUnexpectedEOF)
		Assert.That(err.Error()).HasPrefix("nntp: reading " + testMessageID + ": ")
		Assert.That(n).IsEqualTo(int64(buf.Len()))
		Assert.That(strings.HasPrefix(buf.String(), "first line\n")).IsTrue()
		Assert.That(isOpen(c)).IsFalse()

		buf.Reset()
		_, err = m.fetch(c, context.Background(), testMessageID, &buf)
		Assert.That(err).IsOk()
		Assert.That(buf.String()).IsEqualTo("whole\n")
		Assert.That(dialer.calls()).IsEqualTo(2)
	})
}

// TestFetchContext checks that the context interrupts a download that
// stalls, and closes its connection.
func TestFetchContext(t *testing.T) {
	forEachMethod(t, func(t *testing.T, m fetchMethod) {
		Assert := assert.With(t)

		addr := fakeServer(t, nil, func(tc *textproto.Conn) {
			greet(tc)
			expectFetch(t, tc, m, testMessageID, "first line\r\n")
			waitForClose(tc)
		})
		c := dialTest(t, addr)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		var buf bytes.Buffer
		_, err := m.fetch(c, ctx, testMessageID, &buf)
		Assert.That(err).Wraps(context.DeadlineExceeded)
		Assert.That(buf.String()).IsEqualTo("first line\n")
		Assert.That(isOpen(c)).IsFalse()
	})
}

// TestFetchCancel checks that cancelling the context interrupts a
// download.
func TestFetchCancel(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		// The server never answers.
		expectLine(t, tc, "BODY "+testMessageID)
		waitForClose(tc)
	})
	c := dialTest(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err := c.Body(ctx, testMessageID, io.Discard)
	Assert.That(err).Wraps(context.Canceled)
	Assert.That(isOpen(c)).IsFalse()
}

// TestFetchContextLater checks that a context's deadline applies only to its
// call: a later call without one is not affected.
func TestFetchContextLater(t *testing.T) {
	Assert := assert.With(t)

	addr := fakeServer(t, nil, func(tc *textproto.Conn) {
		greet(tc)
		expectFetch(t, tc, fetchMethods[1], testMessageID, "one\r\n.\r\n")
		if expectLine(t, tc, "BODY <two@x>") {
			// Answer after the first call's deadline has passed.
			time.Sleep(150 * time.Millisecond)
			_ = tc.PrintfLine("222 0 <two@x>")
			writeRaw(tc, "two\r\n.\r\n")
		}
		expectQuit(t, tc)
	})
	c := dialTest(t, addr)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := c.Body(ctx, testMessageID, io.Discard)
	Assert.That(err).IsOk()

	var buf bytes.Buffer
	_, err = c.Body(context.Background(), "two@x", &buf)
	Assert.That(err).IsOk()
	Assert.That(buf.String()).IsEqualTo("two\n")
}
