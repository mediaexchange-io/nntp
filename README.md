[![Tests](https://github.com/mediaexchange-io/nntp/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/mediaexchange-io/nntp/actions/workflows/test.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/mediaexchange-io/nntp/badges/coverage.json)](https://github.com/mediaexchange-io/nntp/actions/workflows/test.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/mediaexchange-io/nntp.svg)](https://pkg.go.dev/github.com/mediaexchange-io/nntp)

# nntp

Client library for accessing Usenet (NNTP) servers.

## Features

* Connect over plain TCP or implicit TLS (port 563), through any `DialContext` dialer.
* Log in with `AUTHINFO USER`/`AUTHINFO PASS` (RFC 4643).
* Download an article (`ARTICLE`) or just its body (`BODY`) by message-ID, streamed
  to an `io.Writer`. Message-IDs may be given without angle brackets, as NZB files
  list segments.
* Run several downloads at once: each `Client` opens up to `WithMaxDownloads(n)`
  connections to its server, and `SetMaxDownloads(n)` caps the downloads running
  across all Clients.
* Monitor the download speed across all Clients, and the speed, progress, ETA and
  total time of each multi-part file, by tagging its parts' calls with a `Transfer`.
* Every call takes a `context.Context` that bounds its network I/O.
* Server failure replies come back as `*nntp.Error` with the status code; the connection
  stays usable after them. A broken connection is replaced on the next call, and a call
  whose idle connection the server has since closed runs again on a new one.

## Usage

```go
import "github.com/mediaexchange-io/nntp"

client, err := nntp.Dial(ctx, "news.example:563", nntp.WithTLS(nil))
if err != nil {
    // errors.Is(err, nntp.ErrInvalidAddress), a network or TLS error, or an
    // *nntp.Error if the server refused service in its greeting.
}
defer client.Close()

if err := client.Authenticate(ctx, "username", "password"); err != nil {
    // An *nntp.Error with Code nntp.StatusAuthRejected for bad credentials.
}

// Download the body of an NZB segment; angle brackets are optional.
n, err := client.Body(ctx, "part1of10.abc@news.example", w)
var nntpErr *nntp.Error
switch {
case errors.As(err, &nntpErr) && nntpErr.Code == nntp.StatusNoSuchArticle:
    // The server does not have the article; the client can still be used.
case err != nil:
    // A network error, cancelled context or broken reply. That connection is
    // closed; the Client opens a new one, and logs it in, for the next call.
}
```

`Article` works the same way and writes the headers too. The data is written
without the NNTP dot-stuffing and with LF line endings.

### Concurrent downloads

A `Client` is safe for concurrent use. By default it has a single connection
and runs calls one after another. `WithMaxDownloads(n)` lets it open up to `n`
connections, as concurrent calls need them; calls beyond that wait for a free
connection (or until their context is done). Each connection logs in with the
credentials of the last successful `Authenticate` before its first download; one
that the server refuses to log in (for example "502 Too many connections") is
closed. Calling `Authenticate` again with the same credentials does nothing; with
new ones, the connections logged in with the old ones are closed. Keep `n` within
your provider's connection limit.

`SetMaxDownloads(n)` limits the `Article` and `Body` calls running at once across
every `Client` in the process, on top of each Client's own limit. It defaults to
no limit and can be changed at any time.

```go
nntp.SetMaxDownloads(30) // across all Clients

client, err := nntp.Dial(ctx, "news.example:563", nntp.WithTLS(nil), nntp.WithMaxDownloads(20))
// ... Authenticate as above ...

var wg sync.WaitGroup
for _, id := range segmentIDs {
    wg.Go(func() {
        var buf bytes.Buffer
        if _, err := client.Body(ctx, id, &buf); err != nil {
            // handle err
        }
        // decode buf
    })
}
wg.Wait()
```

### Progress and speed

`nntp.Stats()` returns the speed and totals of every download in the process: bytes
received, the rate over the last 5 seconds, and the downloads in progress. To follow
one multi-part file, create a `Transfer` with its number of parts and total size (both
from the NZB; 0 if unknown) and pass it in the context of each part's call:

```go
tr := nntp.NewTransfer("file.rar", len(segmentIDs), totalBytes)
tctx := nntp.WithTransfer(ctx, tr)
for _, id := range segmentIDs {
    wg.Go(func() { client.Body(tctx, id, &buf) /* ... */ })
}

// Poll, for example once a second:
s := tr.Stats()
fmt.Printf("%s: %d/%d parts, %.1f MB/s, ETA %v; all downloads: %.1f MB/s\n",
    s.Name, s.PartsDone, s.Parts, s.Rate/1e6, s.ETA, nntp.Stats().Rate/1e6)
```

A `Transfer` completes once all its parts have been downloaded, or when `Finish` is
called (for example when some parts are missing); `Elapsed` then holds the total time.
`ETA` is `nntp.UnknownETA` until it can be estimated: from the declared size, or from
the average size of the parts done so far.

### Command line

`make build` builds `nntp`, a small demo:

```sh
export NNTP_ADDR=news.example NNTP_USER=username NNTP_PASS=password
./nntp body -tls -o segment.bin part1of10.abc@news.example
./nntp article -tls '<part1of10.abc@news.example>'
```

The password is read only from `NNTP_PASS`: there is no flag for it, since
other users of the machine can see a command's arguments.

## Contributing

 1.  Fork it
 2.  Create a feature branch (`git checkout -b new-feature`)
 3.  Commit changes (`git commit -am "Added new feature xyz"`)
 4.  Push the branch (`git push origin new-feature`)
 5.  Create a new pull request.

## Maintainers

* [MediaExchange.io](http://github.com/mediaexchange-io)

## License

Copyright 2026 MediaExchange.io

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
