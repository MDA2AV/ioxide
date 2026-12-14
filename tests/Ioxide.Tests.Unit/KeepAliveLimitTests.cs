using System.Runtime.CompilerServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// The keep-alive limit as an HTTP/1 server, or a protocol of its own, sees it: <see cref="TcpConnection.CountRequest"/>
/// says which request is a connection's last. On a reactor that never runs, whose clock stays where its construction read
/// it, so a connection's age is set rather than waited for. Http2KeepAliveLimitTests (E2E) has ioxide.http2 over sockets.
/// </summary>
internal static class KeepAliveLimitTests
{
    public static void Register(Runner runner)
    {
        runner.Test("keep-alive limit: control: with neither limit set, the default, no request is the last, however old the connection", () =>
        {
            TcpConnection conn = Connection(new TcpOptions(), ageMs: 24 * 3600 * 1000);
            Assert.Equal("more, more, more", Count(conn, 3));
            conn.Dispose();
        });

        runner.Test("keep-alive limit: with MaxRequestsPerConnection 3, the third request is the last, and so is every one after it, the count staying at 3", () =>
        {
            TcpConnection conn = Connection(new TcpOptions { MaxRequestsPerConnection = 3 }, ageMs: 0);
            Assert.Equal("more, more, last, last, last", Count(conn, 5));
            Assert.Equal(3, RequestsOf(conn));   // counted on, it would wrap past int.MaxValue and say "more" again
            conn.Dispose();
        });

        runner.Test("keep-alive limit: with MaxConnectionAgeMs 300, a request is the last once the connection is 300 ms old, whatever it counted, and not before", () =>
        {
            var tcp = new TcpOptions { MaxConnectionAgeMs = 300 };
            TcpConnection young = Connection(tcp, ageMs: 299);
            Assert.Equal("more, more, more", Count(young, 3));
            TcpConnection old = Connection(tcp, ageMs: 300);
            Assert.Equal("last, last", Count(old, 2));
            young.Dispose();
            old.Dispose();
        });

        runner.Test("keep-alive limit: a pooled connection's next life counts its requests from none", () =>
        {
            TcpConnection conn = Connection(new TcpOptions { MaxRequestsPerConnection = 2 }, ageMs: 0);
            Assert.Equal("more, last", Count(conn, 2));
            conn.Clear();
            Assert.Equal("more, last", Count(conn, 2));
            conn.Dispose();
        });
    }

    private static string Count(TcpConnection conn, int requests)
        => string.Join(", ", Enumerable.Range(0, requests).Select(_ => conn.CountRequest() ? "last" : "more"));

    // Accepted ageMs before the reactor's clock, as the accept stamps it. fd -1: nothing here touches a socket.
    private static TcpConnection Connection(TcpOptions tcp, long ageMs)
    {
        var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = tcp, Udp = null });
        return new TcpConnection(reactor, -1, 64, 8) { AcceptedMs = reactor.NowMs - ageMs };
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_requests")]
    private static extern ref int RequestsOf(TcpConnection conn);
}
