// Command nntp is a small command-line client that demonstrates the nntp
// library: it connects to a server, logs in if given a username, and
// downloads an article or its body by message-ID.
//
// Usage:
//
//	nntp <command> [flags] <message-id>
//
// The server's address and the username are read from the -addr and -user
// flags, or from the NNTP_ADDR and NNTP_USER environment variables. The
// password is read only from NNTP_PASS: there is no flag for it, because
// other users of the machine can see a command's arguments. Run
// "nntp <command> -h" for the flags a command accepts.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mediaexchange-io/nntp"
)

// command is one subcommand: its name, a one-line summary for the usage
// message, and the function that runs it.
type command struct {
	name    string
	summary string
	run     func(ctx context.Context, args []string, stdout io.Writer) error
}

var commands = []command{
	{"article", "download an article, headers and body", runFetch("article", (*nntp.Client).Article)},
	{"body", "download the body of an article", runFetch("body", (*nntp.Client).Body)},
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	switch {
	case errors.Is(err, flag.ErrHelp):
	case errors.Is(err, errUsage):
		os.Exit(2)
	case err != nil:
		// The library's errors already name it.
		msg := err.Error()
		if !strings.HasPrefix(msg, "nntp: ") {
			msg = "nntp: " + msg
		}
		fmt.Fprintln(os.Stderr, msg)
		os.Exit(1)
	}
}

// errUsage reports a command line that could not be parsed; the reason has
// already been printed.
var errUsage = errors.New("usage error")

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		usage(stderr)
		return errUsage
	}
	name := args[0]
	if name == "help" || name == "-h" || name == "-help" || name == "--help" {
		usage(stdout)
		return nil
	}
	for _, cmd := range commands {
		if cmd.name == name {
			return cmd.run(ctx, args[1:], stdout)
		}
	}
	fmt.Fprintf(stderr, "nntp: unknown command %q\n\n", name)
	usage(stderr)
	return errUsage
}

func usage(w io.Writer) {
	fmt.Fprintln(w, "Usage: nntp <command> [flags] <message-id>")
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Commands:")
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	for _, cmd := range commands {
		fmt.Fprintf(tw, "  %s\t%s\n", cmd.name, cmd.summary)
	}
	tw.Flush()
	fmt.Fprintln(w)
	fmt.Fprintln(w, `Run "nntp <command> -h" for a command's flags.`)
	fmt.Fprintln(w, "The address and username default to $NNTP_ADDR and $NNTP_USER.")
	fmt.Fprintln(w, "The password is read from $NNTP_PASS.")
}

// cli holds a subcommand's flag set and the connection flags every
// subcommand accepts.
type cli struct {
	fs   *flag.FlagSet
	addr string
	user string
	// pass is the password, from $NNTP_PASS. It has no flag, so that it
	// never appears in a command line that other users can see.
	pass    string
	useTLS  bool
	timeout time.Duration
	set     map[string]bool
}

func newCLI(name, args string) *cli {
	c := &cli{fs: flag.NewFlagSet(name, flag.ContinueOnError)}
	c.fs.StringVar(&c.addr, "addr", "", "server `host[:port]`; the port defaults to 119, or 563 with -tls (default $NNTP_ADDR)")
	c.fs.StringVar(&c.user, "user", "", "`username` to log in with, with the password from $NNTP_PASS if the server asks for one; no login without it (default $NNTP_USER)")
	c.fs.BoolVar(&c.useTLS, "tls", false, "connect with TLS")
	c.fs.DurationVar(&c.timeout, "timeout", time.Minute, "time limit for the whole download; 0 for none")
	c.fs.Usage = func() {
		out := c.fs.Output()
		fmt.Fprintf(out, "Usage: nntp %s [flags]%s\n\nFlags:\n", name, args)
		c.fs.PrintDefaults()
	}
	return c
}

// parse parses args and records which flags were given.
func (c *cli) parse(args []string) error {
	if err := c.fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return errUsage
	}
	c.set = make(map[string]bool)
	c.fs.Visit(func(f *flag.Flag) { c.set[f.Name] = true })
	// The environment is read here rather than used as the flags' defaults,
	// so that -h prints only the variables' names.
	for flagName, env := range map[string]string{"addr": "NNTP_ADDR", "user": "NNTP_USER"} {
		if !c.set[flagName] {
			_ = c.fs.Set(flagName, os.Getenv(env))
		}
	}
	c.pass = os.Getenv("NNTP_PASS")
	return nil
}

// connect dials the server and logs in if a username was given.
func (c *cli) connect(ctx context.Context) (*nntp.Client, error) {
	if c.addr == "" {
		return nil, errors.New("no server address: pass -addr or set NNTP_ADDR")
	}
	var opts []nntp.Option
	if c.useTLS {
		opts = append(opts, nntp.WithTLS(nil))
	}
	client, err := nntp.Dial(ctx, withDefaultPort(c.addr, c.useTLS), opts...)
	if err != nil {
		return nil, err
	}
	if c.user != "" {
		if err := client.Authenticate(ctx, c.user, c.pass); err != nil {
			client.Close()
			return nil, err
		}
	}
	return client, nil
}

// withDefaultPort returns addr with the default NNTP port added if it has
// none: 563 with TLS, 119 without.
func withDefaultPort(addr string, useTLS bool) string {
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr
	}
	port := "119"
	if useTLS {
		port = "563"
	}
	host := strings.TrimSuffix(strings.TrimPrefix(addr, "["), "]")
	return net.JoinHostPort(host, port)
}

// fetchFunc is Client.Article or Client.Body.
type fetchFunc func(c *nntp.Client, ctx context.Context, messageID string, w io.Writer) (int64, error)

// runFetch returns the run function of a command that downloads with fetch.
func runFetch(name string, fetch fetchFunc) func(context.Context, []string, io.Writer) error {
	return func(ctx context.Context, args []string, stdout io.Writer) error {
		c := newCLI(name, " <message-id>")
		var output string
		c.fs.StringVar(&output, "o", "", "write to `file`, which must not exist, instead of standard output")
		if err := c.parse(args); err != nil {
			return err
		}
		switch c.fs.NArg() {
		case 0:
			return errors.New("missing message-ID")
		case 1:
		default:
			return fmt.Errorf("unexpected argument %q", c.fs.Arg(1))
		}
		messageID := c.fs.Arg(0)

		if c.timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, c.timeout)
			defer cancel()
		}
		client, err := c.connect(ctx)
		if err != nil {
			return err
		}
		defer client.Close()

		if output == "" {
			_, err := fetch(client, ctx, messageID, stdout)
			return err
		}

		// O_EXCL: never overwrite a file that is already there.
		f, err := os.OpenFile(output, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return err
		}
		n, err := fetch(client, ctx, messageID, f)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			os.Remove(output)
			return err
		}
		_, err = fmt.Fprintf(stdout, "Saved %s (%d bytes)\n", output, n)
		return err
	}
}
