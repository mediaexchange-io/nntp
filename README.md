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
* Every call takes a `context.Context` that bounds its network I/O.
* Server failure replies come back as `*nntp.Error` with the status code; the connection
  stays usable after them.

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
    // A network error, cancelled context or broken reply. The connection is
    // closed and later calls return nntp.ErrClosed: Dial again.
}
```

`Article` works the same way and writes the headers too. The data is written
without the NNTP dot-stuffing and with LF line endings.

A `Client` runs one command at a time; open several clients to download in parallel.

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
