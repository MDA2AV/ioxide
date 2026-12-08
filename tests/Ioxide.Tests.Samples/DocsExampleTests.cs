using System.Runtime.InteropServices;
using ioxide;
using ioxide.tls;

namespace Ioxide.Tests;

/// <summary>
/// The connection handler docs/learn/tls.html teaches, as the page shows it, served in process on one TLS port. Feed and
/// TakeOneRequest, which the page leaves to the reader, frame requests out of a carry here.
/// </summary>
internal static class DocsExampleTests
{
    public static void Register(Runner runner)
    {
        runner.Sample("docs/learn/tls.html: its handler answers a request that rode in with the client's Finished, and ends with its close_notify after the client's", () =>
        {
            (string cert, string key) = TestCert.Ensure();
            var options = new TlsOptions { CertificatePath = cert, KeyPath = key, Alpn = ["http/1.1"] };
            int port = TestServer.Start(async conn =>
            {
                try
                {
                    await Handle(conn, conn.ListenerPort);
                }
                catch (IOException)
                {
                    // the harness probes the port with a raw TCP connection, which fails the handshake
                }
            }, r => TlsService.Start(r, options));

            using RawTlsStream client = RawTlsStream.ConnectWithFinished(port, after: default, request: Http1.Request("/"), alpn: "http/1.1");
            client.Socket.ReceiveTimeout = 10_000;
            var http = new Http1(client);
            TlsH1.Ok("ok")(http.Next());
            http.Send("/");
            TlsH1.Ok("ok")(http.Next());

            client.SendCloseNotify();
            TlsEnd.Of(client, http).IsClean();
        });
    }

    private static readonly byte[] response = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"u8.ToArray();

    // The page's handler, its TLS port the one given.
    private static async Task Handle(TcpConnection conn, int tlsPort)
    {
        var carry = new List<byte>();
        void Feed(ReadOnlySpan<byte> bytes) => carry.AddRange(bytes);
        bool TakeOneRequest()
        {
            int end = CollectionsMarshal.AsSpan(carry).IndexOf("\r\n\r\n"u8);
            if (end < 0)
            {
                return false;
            }
            carry.RemoveRange(0, end + 4);
            return true;
        }

        // From docs/learn/tls.html, "The handler".
        TlsSession? tls = null;
        try
        {
            if (conn.ListenerPort == tlsPort)
            {
                tls = await conn.Reactor.GetService<TlsService>().AcceptAsync(conn);

                // The client's first request can arrive bundled with its Finished -
                // anything already decrypted during the handshake is here.
                Feed(tls.DrainPlaintext());
            }

            bool ended = false;
            while (true)
            {
                // Answer what is buffered before reading more - the handshake's leftovers first. Per
                // REQUEST, not per read: TLS hands back RECORDS, not requests, so a request split across
                // two records decrypts twice - and one response per decrypt is two responses to one
                // request. Feed() is doing the accumulating.
                while (TakeOneRequest())
                {
                    if (tls is null) conn.Write(response);   // the plaintext port
                    else tls.Write(conn, response);          // correct in either TLS backend
                }
                await conn.FlushAsync();       // ordinary io_uring send, once per batch

                if (ended)
                {
                    // close_notify, then the FIN. Only on this clean end: it tells the client every
                    // answer came whole, so a connection that fails ends with the FIN alone.
                    tls?.ShutdownWrite();
                    return;
                }

                var snapshot = await conn.ReadAsync();
                unsafe   // item.Ptr is the ring's buffer; no await in here
                {
                    while (conn.TryGetItem(snapshot, out var item))
                    {
                        if (!item.HasBuffer) continue;
                        // TLS: the session decrypts; plaintext: item.AsSpan()
                        Feed(tls != null ? tls.Decrypt(item.Ptr, item.Len) : item.AsSpan());
                        conn.ReturnBuffer(in item);
                    }
                }

                // The end is acted on at the top, once what came with it is answered.
                ended = snapshot.IsClosed || (tls?.Closed ?? false);
            }
        }
        finally
        {
            tls?.Dispose();
        }
    }
}
