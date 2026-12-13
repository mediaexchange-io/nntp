// Package nntp is a minimal client for Netnews (NNTP) servers, such as
// Usenet providers. It connects, authenticates and downloads articles by
// message-ID, and nothing more.
//
// [Dial] connects to a server and reads its greeting. Pass [WithTLS] for a
// server that expects TLS from the start (usually on port 563), and
// [WithDialer] to choose how the connection is opened.
// [Client.Authenticate] logs in with a username and password (AUTHINFO
// USER/PASS, RFC 4643). [Client.Article] downloads an article, headers and
// body, and [Client.Body] only its body, which is what binary downloads use;
// both take the message-ID with or without its angle brackets, so the
// segment IDs of an NZB file can be passed as they are. [Client.Close] says
// goodbye and closes the connections.
//
//	client, err := nntp.Dial(ctx, "news.example:563", nntp.WithTLS(nil))
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//	if err := client.Authenticate(ctx, "user", "password"); err != nil {
//		return err
//	}
//	n, err := client.Body(ctx, "part1of10.abc@news.example", w)
//
// # Concurrent downloads
//
// A [Client] is safe for concurrent use. By default it has one connection,
// and runs concurrent calls one after another. [WithMaxDownloads] lets it
// open up to n connections to the server, as concurrent calls need them, so
// that up to n downloads run at the same time; the others wait for a free
// connection. Once [Client.Authenticate] succeeds, every connection the
// Client opens logs in with the same credentials. [SetMaxDownloads] limits
// the downloads running at once across all Clients in the process, for
// example to bound the memory and bandwidth used when downloading from
// several servers.
//
//	nntp.SetMaxDownloads(20) // across all Clients; the default is no limit
//	client, err := nntp.Dial(ctx, "news.example:563", nntp.WithTLS(nil), nntp.WithMaxDownloads(8))
//
// # Progress and speed
//
// [Stats] returns the download speed and totals across all Clients: the
// bytes received, the rate over the last 5 seconds, and the downloads in
// progress. To follow the parts of one multi-part file, such as the
// segments of a file in an NZB, create a [Transfer] with the number of parts
// and their total size, and tag each part's call with [WithTransfer].
// [Transfer.Stats] returns its speed, parts done, estimated time left, and,
// once every part is downloaded or [Transfer.Finish] is called, the total
// time it took. Both are snapshots, to poll, for example once a second.
//
//	tr := nntp.NewTransfer("file.rar", len(segments), totalBytes)
//	ctx := nntp.WithTransfer(ctx, tr)
//	// ... client.Body(ctx, segment, w) for each segment, concurrently ...
//	s := tr.Stats()
//	fmt.Printf("%d/%d parts, %.1f MB/s, ETA %v\n", s.PartsDone, s.Parts, s.Rate/1e6, s.ETA)
//
// # Errors
//
// Every method takes a context that bounds its network I/O, and its wait
// for a free connection. Cancelling it interrupts the method and closes the
// connection the method was using. [Client.Close] also interrupts methods in
// progress or waiting, which then return [ErrClosed].
//
// The server's failure replies, such as "430 No Such Article", are returned
// as an [*Error] holding the status code, which the Status* constants name;
// they leave the connection usable. Any other error during a command closes
// that connection; the Client opens a new one for a later call. Servers
// often close idle connections: a call whose idle connection breaks before
// the server replies runs once more on a new connection. Arguments
// that cannot be sent are reported as [ErrInvalidAddress],
// [ErrInvalidArgument] or [ErrInvalidMessageID] before anything is sent.
//
// Protocol references: RFC 3977 (NNTP) and RFC 4643 (NNTP authentication).
package nntp
