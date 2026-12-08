using System.Net.Sockets;

namespace Ioxide.Tests;

/// <summary>The Tcp samples: HTTP/1.1 in plaintext, answered a read at a time, and the event feed.</summary>
internal static class TcpSampleTests
{
    public static void Register(Runner runner)
    {
        PlainH1(runner, "tcp/raw", () => Sample.OnTcp("Tcp/Raw"), TlsH1.Ok("ok"), answersInTurn: true);
        PlainH1(runner, "tcp/pipe", () => Sample.OnTcp("Tcp/Pipe"), TlsH1.Ok("ok"), answersInTurn: true);
        PlainH1(runner, "tcp/incremental", () => Sample.OnTcp("Tcp/Incremental"), TlsH1.Ok("ok"), answersInTurn: true);
        PlainH1(runner, "tcp/big", () => Sample.OnTcp("Tcp/Big"), BigBody(100 * 1024), answersInTurn: true);
        PlainH1(runner, "tcp/big (a body past the slab)", () => Sample.OnTcp("Tcp/Big", ("PLAYGROUND_BODY", "300000")),
            BigBody(300_000), answersInTurn: true);
        PlainH1(runner, "tcp/hop", () => Sample.OnTcp("Tcp/Hop"), TlsH1.Ok("ok"));
        PlainH1(runner, "tcp/taskrun", () => Sample.OnTcp("Tcp/TaskRun"), TlsH1.Ok("\"hello world\""));

        runner.Sample("tcp/feed: a request subscribes to the ticks, and the client's FIN ends the connection with the server's FIN", () =>
        {
            int port = Sample.OnTcp("Tcp/Feed", ("PLAYGROUND_INTERVAL_MS", "20"));
            using Socket socket = Tcp.Connect(port);
            using var stream = new NetworkStream(socket);
            var http = new Http1(stream);

            http.Send("/");
            Response head = http.Next();
            Assert.Equal(200, head.Status);
            Assert.Equal("text/event-stream", head.Headers.GetValueOrDefault("content-type"));

            long last = 0;
            for (int i = 0; i < 3; i++)
            {
                string line = http.ReadLine();
                Assert.True(line.StartsWith("data: tick ", StringComparison.Ordinal), $"not a tick: \"{line}\"");
                long tick = long.Parse(line["data: tick ".Length..]);
                Assert.True(tick > last, $"tick {tick} after {last}");
                last = tick;
                Assert.Equal("", http.ReadLine());
            }

            socket.Shutdown(SocketShutdown.Send);
            (_, bool fin) = Tcp.End(http);   // a tick can still be on its way
            Assert.True(fin, "the server reset the connection rather than end it with its FIN");
        });
    }

    // Tcp/Big's body: byte i is i % 251, so a byte out of place shows.
    private static Action<Response> BigBody(int length) => response =>
    {
        Assert.Equal(200, response.Status);
        Assert.Equal(length, response.Body.Length);
        for (int i = 0; i < length; i++)
        {
            Assert.True(response.Body[i] == (byte)(i % 251), $"body byte {i} is {response.Body[i]}, not {i % 251}");
        }
    };

    /// <summary>
    /// A sample that answers each read of HTTP/1.1 in plaintext: the answers on a kept connection, and its end.
    /// </summary>
    /// <param name="answersInTurn">
    /// The handler answers in the turn that brought the request, with nothing awaited before it: only such an answer
    /// beats the end the reactor makes of a connection at the client's FIN, so only such a sample answers a request
    /// that comes with it.
    /// </param>
    public static void PlainH1(Runner runner, string label, Func<int> start, Action<Response> check, string path = "/",
        bool answersInTurn = false)
    {
        runner.Sample($"{label}: answers a request, and the next on the same connection, and the client's FIN ends the connection with the server's FIN", () =>
        {
            using Socket socket = Tcp.Connect(start());
            using var stream = new NetworkStream(socket);
            var http = new Http1(stream);

            http.Send(path);
            check(http.Next());
            http.Send(path);
            check(http.Next());

            socket.Shutdown(SocketShutdown.Send);
            (int extra, bool fin) = Tcp.End(http);
            Assert.True(extra == 0, $"{extra} bytes came after the answers");
            Assert.True(fin, "the server reset the connection rather than end it with its FIN");
        });

        if (!answersInTurn)
        {
            return;
        }

        runner.Sample($"{label}: a request that comes in one read with the client's FIN is answered, then the server's FIN ends the connection", () =>
        {
            using Socket socket = Tcp.Connect(start());
            using var stream = new NetworkStream(socket);
            var http = new Http1(stream);

            http.Send(path);
            check(http.Next());

            Tcp.InOneSegment(socket, () =>
            {
                http.Send(path);
                socket.Shutdown(SocketShutdown.Send);
            });
            Response? answer = http.Read();
            Assert.True(answer is not null, "the request that came with the FIN went unanswered");
            check(answer!);
            (int extra, bool fin) = Tcp.End(http);
            Assert.True(extra == 0, $"{extra} bytes came after the answers");
            Assert.True(fin, "the server reset the connection rather than end it with its FIN");
        });
    }
}
