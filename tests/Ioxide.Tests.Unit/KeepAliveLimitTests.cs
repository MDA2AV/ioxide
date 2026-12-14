using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// The keep-alive limit as an HTTP/1 server, or a protocol of its own, sees it: <see cref="TcpConnection.CountRequest"/>
/// says which request is a connection's last, and <see cref="TcpConnection.HasKeepAliveLimit"/> whether any can be. On a
/// reactor that never runs, whose clock stays where its construction read it, so a connection's age is set rather than
/// waited for. Http2KeepAliveLimitTests (E2E) has ioxide.http2 over sockets.
/// </summary>
internal static class KeepAliveLimitTests
{
    private const int Day = 24 * 3600 * 1000;

    public static void Register(Runner runner)
    {
        runner.Test("keep-alive limit: control: with neither limit set, the default, no request is the last, however many and however old the connection", () =>
        {
            TcpConnection conn = Connection(new TcpOptions(), ageMs: Day);
            Assert.True(!conn.HasKeepAliveLimit, "a connection with neither limit set says it has one");
            for (int i = 1; i <= 100_000; i++)
            {
                Assert.True(!conn.CountRequest(), $"request {i} was the last with no limit set");
            }
            conn.Dispose();
        });

        runner.Test("keep-alive limit: with MaxRequestsPerConnection 3, the third request is the last, and so is every one after it", () =>
        {
            TcpConnection conn = Connection(new TcpOptions { MaxRequestsPerConnection = 3 }, ageMs: 0);
            Assert.True(conn.HasKeepAliveLimit, "a connection with MaxRequestsPerConnection set says it has no limit");
            Assert.Equal("more, more, last, last, last", Count(conn, 5));
            conn.Dispose();
        });

        runner.Test("keep-alive limit: with MaxConnectionAgeMs 300, a request is the last once the connection is 300 ms old, whatever it counted, and not before", () =>
        {
            var tcp = new TcpOptions { MaxConnectionAgeMs = 300 };
            TcpConnection young = Connection(tcp, ageMs: 299);
            Assert.True(young.HasKeepAliveLimit, "a connection with MaxConnectionAgeMs set says it has no limit");
            Assert.Equal("more, more, more", Count(young, 3));
            TcpConnection old = Connection(tcp, ageMs: 300);
            Assert.Equal("last, last", Count(old, 2));
            young.Dispose();
            old.Dispose();
        });

        runner.Test("keep-alive limit: with both set, the one reached first makes the last request", () =>
        {
            var tcp = new TcpOptions { MaxRequestsPerConnection = 3, MaxConnectionAgeMs = 300 };
            TcpConnection counted = Connection(tcp, ageMs: 0);
            Assert.Equal("more, more, last", Count(counted, 3));
            TcpConnection aged = Connection(tcp, ageMs: Day);
            Assert.Equal("last", Count(aged, 1));
            counted.Dispose();
            aged.Dispose();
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
}
