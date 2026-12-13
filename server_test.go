package nntp

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/textproto"
	"sync"
	"testing"
	"time"

	"github.com/aegisdesign-io/assert"
)

// stopOnFailure stops the test if it has failed so far, so that later
// assertions do not dereference nil values.
func stopOnFailure(t *testing.T) {
	t.Helper()
	if t.Failed() {
		t.FailNow()
	}
}

// serverTimeout bounds every fake server conversation, so that a test that
// goes wrong fails instead of hanging.
const serverTimeout = 10 * time.Second

// fakeServer starts a server on a loopback port that accepts one
// connection and runs handler on it in its own goroutine, wrapping the
// connection in TLS if cfg is not nil. It returns the server's address. The
// test's cleanup closes the listener and waits for handler to return, so
// close the Client (which dialTest arranges) before that.
func fakeServer(t *testing.T, cfg *tls.Config, handler func(tc *textproto.Conn)) string {
	t.Helper()
	return fakeServerN(t, cfg, 1, func(_ int, tc *textproto.Conn) { handler(tc) })
}

// fakeServerN is fakeServer for a server that accepts up to n connections.
// It runs handler on each in its own goroutine, with i counting the
// connections from 0 in the order they were accepted.
func fakeServerN(t *testing.T, cfg *tls.Config, n int, handler func(i int, tc *textproto.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	assert.With(t).That(err).IsOk()
	stopOnFailure(t)
	if cfg != nil {
		ln = tls.NewListener(ln, cfg)
	}

	var handlers sync.WaitGroup
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer handlers.Wait()
		for i := range n {
			conn, err := ln.Accept()
			if err != nil {
				// The test ended without connecting.
				return
			}
			handlers.Go(func() {
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(serverTimeout))
				handler(i, textproto.NewConn(conn))
			})
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
	})
	return ln.Addr().String()
}

// greet sends the greeting of a server that allows posting.
func greet(tc *textproto.Conn) {
	_ = tc.PrintfLine("200 news.example ready")
}

// expectLine reads a line from the client and checks that it is want.
func expectLine(t *testing.T, tc *textproto.Conn, want string) bool {
	t.Helper()
	line, err := tc.ReadLine()
	if err != nil {
		t.Errorf("server: reading %q: %v", want, err)
		return false
	}
	assert.With(t).That(line).IsEqualTo(want)
	return line == want
}

// expectQuit expects the client's QUIT and acknowledges it.
func expectQuit(t *testing.T, tc *textproto.Conn) {
	t.Helper()
	if expectLine(t, tc, "QUIT") {
		_ = tc.PrintfLine("205 bye")
	}
}

// waitForClose reads from the client until it closes the connection.
func waitForClose(tc *textproto.Conn) {
	for {
		if _, err := tc.ReadLine(); err != nil {
			return
		}
	}
}

// writeRaw sends s to the client as it is, without any encoding.
func writeRaw(tc *textproto.Conn, s string) {
	_, _ = tc.W.WriteString(s)
	_ = tc.W.Flush()
}

// dialTest dials addr and closes the Client when the test ends.
func dialTest(t *testing.T, addr string, opts ...Option) *Client {
	t.Helper()
	c, err := Dial(context.Background(), addr, opts...)
	assert.With(t).That(err).IsOk()
	stopOnFailure(t)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// isOpen reports whether the Client has an open connection.
func isOpen(c *Client) bool {
	return openConns(c) > 0
}

// openConns returns the number of open connections the Client holds, idle
// or in use.
func openConns(c *Client) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(c.idle)
	for cn := range c.busy {
		if cn.open() {
			n++
		}
	}
	return n
}

// setMaxDownloads sets the global download limit for the test, and
// restores the previous one when it ends.
func setMaxDownloads(t *testing.T, n int) {
	t.Helper()
	old := MaxDownloads()
	SetMaxDownloads(n)
	t.Cleanup(func() { SetMaxDownloads(old) })
}

// testCert returns a TLS configuration for a server with a self-signed
// certificate for localhost and 127.0.0.1, and a pool of roots that trusts
// it.
func testCert(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()
	Assert := assert.With(t)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	Assert.That(err).IsOk()
	stopOnFailure(t)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "nntp test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	Assert.That(err).IsOk()
	stopOnFailure(t)
	cert, err := x509.ParseCertificate(der)
	Assert.That(err).IsOk()
	stopOnFailure(t)

	roots := x509.NewCertPool()
	roots.AddCert(cert)
	cfg := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}},
	}
	return cfg, roots
}
