package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"net"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
	"github.com/mediaexchange-io/nntp"
)

const testMessageID = "<part1of10.abc@news.example>"

// newServer starts a fake NNTP server that accepts one connection and
// records the commands it receives. It logs in alice/secret, and the
// username token without a password. It has one article, testMessageID, and
// answers 430 for any other.
func newServer(t *testing.T) (addr string, commands func() []string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.With(t).That(err).IsOk()
	if t.Failed() {
		t.FailNow()
	}

	var got []string
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		tc := textproto.NewConn(conn)
		_ = tc.PrintfLine("200 news.example ready")
		for {
			line, err := tc.ReadLine()
			if err != nil {
				return
			}
			got = append(got, line)
			switch line {
			case "AUTHINFO USER alice":
				_ = tc.PrintfLine("381 Password required")
			case "AUTHINFO USER token":
				_ = tc.PrintfLine("281 Authentication accepted")
			case "AUTHINFO PASS secret":
				_ = tc.PrintfLine("281 Authentication accepted")
			case "ARTICLE " + testMessageID:
				_ = tc.PrintfLine("220 0 %s", testMessageID)
				_ = tc.PrintfLine("Subject: test")
				_ = tc.PrintfLine("")
				_ = tc.PrintfLine("..body")
				_ = tc.PrintfLine(".")
			case "BODY " + testMessageID:
				_ = tc.PrintfLine("222 0 %s", testMessageID)
				_ = tc.PrintfLine("..body")
				_ = tc.PrintfLine(".")
			case "QUIT":
				_ = tc.PrintfLine("205 bye")
				return
			default:
				if strings.HasPrefix(line, "AUTHINFO") {
					_ = tc.PrintfLine("481 Authentication failed")
				} else {
					_ = tc.PrintfLine("430 No Such Article Found")
				}
			}
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String(), func() []string {
		<-done
		return got
	}
}

// clearEnv unsets the environment variables the command reads.
func clearEnv(t *testing.T) {
	for _, name := range []string{"NNTP_ADDR", "NNTP_USER", "NNTP_PASS"} {
		t.Setenv(name, "")
	}
}

func runCLI(args ...string) (stdout, stderr string, err error) {
	var out, errOut bytes.Buffer
	err = run(context.Background(), args, &out, &errOut)
	return out.String(), errOut.String(), err
}

func TestFetchCommands(t *testing.T) {
	tests := map[string]struct {
		args     []string
		pass     string // $NNTP_PASS
		want     string
		commands []string
	}{
		"article": {
			[]string{"article", testMessageID},
			"",
			"Subject: test\n\n.body\n",
			[]string{"ARTICLE " + testMessageID, "QUIT"},
		},
		"body": {
			[]string{"body", "part1of10.abc@news.example"},
			"",
			".body\n",
			[]string{"BODY " + testMessageID, "QUIT"},
		},
		"login": {
			[]string{"body", "-user", "alice", testMessageID},
			"secret",
			".body\n",
			[]string{"AUTHINFO USER alice", "AUTHINFO PASS secret", "BODY " + testMessageID, "QUIT"},
		},
		"login without password": {
			[]string{"body", "-user", "token", testMessageID},
			"",
			".body\n",
			[]string{"AUTHINFO USER token", "BODY " + testMessageID, "QUIT"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)
			clearEnv(t)
			t.Setenv("NNTP_PASS", tc.pass)

			addr, commands := newServer(t)
			args := append([]string{tc.args[0], "-addr", addr}, tc.args[1:]...)
			stdout, _, err := runCLI(args...)
			Assert.That(err).IsOk()
			Assert.That(stdout).IsEqualTo(tc.want)
			Assert.That(commands()).IsEqualTo(tc.commands)
		})
	}
}

// TestEnvironment checks that the address and credentials are read from the
// environment when their flags are not given.
func TestEnvironment(t *testing.T) {
	Assert := assert.With(t)

	addr, commands := newServer(t)
	t.Setenv("NNTP_ADDR", addr)
	t.Setenv("NNTP_USER", "alice")
	t.Setenv("NNTP_PASS", "secret")
	stdout, _, err := runCLI("body", testMessageID)
	Assert.That(err).IsOk()
	Assert.That(stdout).IsEqualTo(".body\n")
	Assert.That(commands()).IsEqualTo([]string{"AUTHINFO USER alice", "AUTHINFO PASS secret", "BODY " + testMessageID, "QUIT"})
}

func TestOutputFile(t *testing.T) {
	Assert := assert.With(t)
	clearEnv(t)

	addr, _ := newServer(t)
	path := filepath.Join(t.TempDir(), "segment.bin")
	stdout, _, err := runCLI("body", "-addr", addr, "-o", path, testMessageID)
	Assert.That(err).IsOk()
	Assert.That(stdout).IsEqualTo("Saved " + path + " (6 bytes)\n")
	data, err := os.ReadFile(path)
	Assert.That(err).IsOk()
	Assert.That(string(data)).IsEqualTo(".body\n")
}

// TestOutputFileExists checks that an existing file is never overwritten.
func TestOutputFileExists(t *testing.T) {
	Assert := assert.With(t)
	clearEnv(t)

	addr, commands := newServer(t)
	path := filepath.Join(t.TempDir(), "segment.bin")
	Assert.That(os.WriteFile(path, []byte("keep"), 0o644)).IsOk()
	_, _, err := runCLI("body", "-addr", addr, "-o", path, testMessageID)
	Assert.That(err).Wraps(os.ErrExist)
	data, _ := os.ReadFile(path)
	Assert.That(string(data)).IsEqualTo("keep")
	Assert.That(commands()).IsEqualTo([]string{"QUIT"})
}

// TestOutputFileRemoved checks that a failed download leaves no file
// behind.
func TestOutputFileRemoved(t *testing.T) {
	Assert := assert.With(t)
	clearEnv(t)

	addr, _ := newServer(t)
	path := filepath.Join(t.TempDir(), "segment.bin")
	_, _, err := runCLI("body", "-addr", addr, "-o", path, "missing@news.example")
	var nntpErr *nntp.Error
	Assert.That(err).IsErrorAs(&nntpErr)
	_, err = os.Stat(path)
	Assert.That(err).Wraps(os.ErrNotExist)
}

func TestErrors(t *testing.T) {
	tests := map[string]struct {
		args []string
		pass string // $NNTP_PASS
		want string
	}{
		"no such article":  {[]string{"article", "missing@news.example"}, "", "nntp: 430 No Such Article Found"},
		"bad login":        {[]string{"body", "-user", "alice", testMessageID}, "wrong", "nntp: 481 Authentication failed"},
		"missing password": {[]string{"body", "-user", "alice", testMessageID}, "", "nntp: invalid argument: the server asks for a password, but it is empty"},
		"no message-ID":    {[]string{"body"}, "", "missing message-ID"},
		"two message-IDs":  {[]string{"body", "a@b", "c@d"}, "", `unexpected argument "c@d"`},
		"bad message-ID":   {[]string{"body", "a b"}, "", `nntp: invalid message-ID "a b": must hold only printable US-ASCII characters`},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			Assert := assert.With(t)
			clearEnv(t)
			t.Setenv("NNTP_PASS", tc.pass)

			addr, _ := newServer(t)
			args := append([]string{tc.args[0], "-addr", addr}, tc.args[1:]...)
			_, _, err := runCLI(args...)
			Assert.That(err).IsError()
			stopOnFailure(t)
			Assert.That(err.Error()).IsEqualTo(tc.want)
		})
	}
}

func TestNoAddress(t *testing.T) {
	Assert := assert.With(t)
	clearEnv(t)

	_, _, err := runCLI("body", testMessageID)
	Assert.That(err).IsError()
	stopOnFailure(t)
	Assert.That(err.Error()).IsEqualTo("no server address: pass -addr or set NNTP_ADDR")
}

func TestUsage(t *testing.T) {
	Assert := assert.With(t)
	clearEnv(t)

	stdout, _, err := runCLI("help")
	Assert.That(err).IsOk()
	Assert.That(stdout).HasPrefix("Usage: nntp <command>")
	Assert.That(strings.Contains(stdout, "article")).IsTrue()

	_, stderr, err := runCLI()
	Assert.That(err).Wraps(errUsage)
	Assert.That(stderr).HasPrefix("Usage: nntp <command>")

	_, stderr, err = runCLI("post")
	Assert.That(err).Wraps(errUsage)
	Assert.That(stderr).HasPrefix(`nntp: unknown command "post"`)

	_, _, err = runCLI("body", "-nope")
	Assert.That(err).Wraps(errUsage)

	// The password cannot be given on the command line.
	_, _, err = runCLI("body", "-pass", "secret", testMessageID)
	Assert.That(err).Wraps(errUsage)
}

// TestHelpHidesPassword checks that -h does not print the password from
// the environment.
func TestHelpHidesPassword(t *testing.T) {
	Assert := assert.With(t)
	t.Setenv("NNTP_PASS", "hunter2")

	c := newCLI("body", " <message-id>")
	var out bytes.Buffer
	c.fs.SetOutput(&out)
	err := c.parse([]string{"-h"})
	Assert.That(errors.Is(err, flag.ErrHelp)).IsTrue()
	Assert.That(strings.Contains(out.String(), "hunter2")).IsFalse()
	Assert.That(strings.Contains(out.String(), "-pass")).IsFalse()
	Assert.That(strings.Contains(out.String(), "$NNTP_PASS")).IsTrue()
}

func TestWithDefaultPort(t *testing.T) {
	tests := map[string]struct {
		addr   string
		useTLS bool
		want   string
	}{
		"plain":          {"news.example", false, "news.example:119"},
		"TLS":            {"news.example", true, "news.example:563"},
		"port kept":      {"news.example:8119", true, "news.example:8119"},
		"IPv6":           {"::1", false, "[::1]:119"},
		"IPv6 brackets":  {"[::1]", true, "[::1]:563"},
		"IPv6 with port": {"[::1]:443", true, "[::1]:443"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.With(t).That(withDefaultPort(tc.addr, tc.useTLS)).IsEqualTo(tc.want)
		})
	}
}

func stopOnFailure(t *testing.T) {
	t.Helper()
	if t.Failed() {
		t.FailNow()
	}
}
