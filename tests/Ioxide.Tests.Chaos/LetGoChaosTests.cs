using System.Net.Sockets;
using ioxide;
using ioxide.http2;

namespace Ioxide.Tests;

/// <summary>
/// A protocol layer that gives up on a connection lets go of it, and its client can go on sending regardless: held at a
/// gate first, then after the let-go. Each survives by the suite's own test: a fresh, well-formed request is still
/// answered.
/// </summary>
internal static class LetGoChaosTests
{
    public static void Register(Runner runner)
    {
        bool noIncremental = !TestServer.KernelAtLeast(6, 12);

        foreach ((LetGoDriver.Mode mode, LetGoDriver.Ending ending, string name) in LetGoDriver.Cases())
        {
            bool skip = noIncremental && mode == LetGoDriver.Incremental;

            runner.Test($"h2c let-go, a bad connection preface: {name}", () =>
            {
                var gate = new LetGoDriver.Gate();
                int port = TestServer.StartConfigured(gate.Wrap(Http2), LetGoDriver.Configure(mode, ending)).Port;
                LetGoDriver.Check(() => LetGoDriver.Start(port, "NOT THE PREFACE, NOT AT ALL, IT IS NOT\r\n\r\n"u8), () => H2Answers(port), mode, ending, gate);
            }, skip: skip);

            runner.Test($"http/1.1 let-go, headers past the limit: {name}", () =>
            {
                var gate = new LetGoDriver.Gate();
                int port = TestServer.StartConfigured(gate.Wrap(ChaosServer.Http), LetGoDriver.Configure(mode, ending)).Port;

                byte[] tooLong = new byte[ChaosServer.MaxRequestBytes + 1];
                tooLong.AsSpan().Fill((byte)'x');
                LetGoDriver.Check(() => LetGoDriver.Start(port, tooLong), () => LetGoDriver.Answers(() =>
                    Client.Get(port, "/", LetGoDriver.GraceMs).Status == 200), mode, ending, gate);
            }, skip: skip);
        }
    }

    private static async Task Http2(TcpConnection conn)
    {
        await new Http2Connection(conn).RunAsync(_ => Http2Response.Text("ok"));
    }

    private static bool H2Answers(int port) => LetGoDriver.Answers(() =>
    {
        using var client = new H2cClient(port);
        client.Open();
        client.Request(streamId: 1);
        return client.AwaitResponse(streamId: 1);
    });
}
