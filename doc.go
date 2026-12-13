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
// goodbye and closes the connection.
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
// Every method takes a context that bounds its network I/O. Cancelling it
// interrupts the method and closes the connection. [Client.Close] also
// interrupts a method in progress, which then returns [ErrClosed].
//
// The server's failure replies, such as "430 No Such Article", are returned
// as an [*Error] holding the status code, which the Status* constants name;
// they leave the connection usable. Any other error during a command closes
// the connection, and later calls return [ErrClosed]. Arguments that cannot be
// sent are reported as [ErrInvalidAddress], [ErrInvalidArgument] or
// [ErrInvalidMessageID] before anything is sent.
//
// Protocol references: RFC 3977 (NNTP) and RFC 4643 (NNTP authentication).
package nntp
