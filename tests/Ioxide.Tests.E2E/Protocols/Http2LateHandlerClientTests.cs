using System.Net;
using ioxide;
using ioxide.http2;
using ioxide.timer;

namespace Ioxide.Tests;

/// <summary>
/// Handlers that go on after their answer has ended, with HttpClient at the other end. It opens its next stream as soon as
/// an answer ends, and closes the connection whenever it likes: neither may cost a request, or a handler its body.
/// Http2LateHandlerTests (Unit) has what goes over the wire.
/// </summary>
internal static class Http2LateHandlerClientTests
{
    public static void Register(Runner runner)
    {
        runner.Test("h2 late handler: HttpClient with 40 requests at a time, 400 in all, against MaxConcurrentStreams 4 and handlers that go on for 20 ms after their answer, has every one answered", () =>
        {
            int port = TestServer.Start(conn => new Http2Connection(new TcpConnectionDualPipe(conn), new Http2Options { MaxConcurrentStreams = 4 })
                .RunAsync(async (_, _, writer) =>
                {
                    await Answer(writer, 200);
                    await new RingTimer(conn.Reactor).DelayAsync(20);
                }));

            using HttpClient client = Client();
            string url = $"http://127.0.0.1:{port}/";
            client.GetAsync(url).GetAwaiter().GetResult().Dispose();   // so the client has read the limit before it opens many streams
            int failed = 0;
            string? firstFailure = null;
            Task[] running = [.. Enumerable.Range(0, 40).Select(async _ =>
            {
                for (int i = 0; i < 10; i++)
                {
                    try
                    {
                        using HttpResponseMessage response = await client.GetAsync(url);
                        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
                    }
                    catch (Exception e)
                    {
                        Interlocked.Increment(ref failed);
                        Interlocked.CompareExchange(ref firstFailure, e.GetBaseException().Message, null);
                    }
                }
            })];

            Assert.True(Task.WaitAll(running, 60_000), "the requests were not all answered in time");
            Assert.True(failed == 0, $"{failed} of 400 requests failed, the first with: {firstFailure}");
        });

        runner.Test("h2 late handler: a body HttpClient sent whole is read to its end by a handler that answered 202 first, once HttpClient has closed the connection", () =>
        {
            byte[] sent = new byte[100_000];
            new Random(1).NextBytes(sent);
            var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            int port = TestServer.Start(async conn =>
            {
                var closed = new TaskCompletionSource();
                await new Http2Connection(new TcpConnectionDualPipe(conn)).RunAsync(async (_, body, writer) =>
                {
                    await Answer(writer, 202);
                    await closed.Task;
                    try
                    {
                        var read = new MemoryStream();
                        for (ReadOnlyMemory<byte> chunk = await body.ReadAsync(); !chunk.IsEmpty; chunk = await body.ReadAsync())
                        {
                            read.Write(chunk.Span);
                        }
                        received.TrySetResult(read.ToArray());
                    }
                    catch (IOException e)
                    {
                        received.TrySetException(e);
                    }
                });
                closed.SetResult();
            });

            using (HttpClient client = Client())
            {
                using HttpResponseMessage response = client.PostAsync($"http://127.0.0.1:{port}/", new ByteArrayContent(sent)).GetAwaiter().GetResult();
                Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
            }

            Assert.True(received.Task.ContinueWith(_ => { }).Wait(10_000), "the handler never got to the end of the body");
            Assert.True(received.Task.IsCompletedSuccessfully, $"the handler lost the body: {received.Task.Exception?.GetBaseException().Message}");
            Assert.True(received.Task.Result.AsSpan().SequenceEqual(sent), $"the handler read {received.Task.Result.Length} bytes, not the {sent.Length} sent");
        });
    }

    private static ValueTask Answer(Http2ResponseWriter writer, int status)
    {
        writer.WriteHeaders(new Http2Response { Status = status });
        return writer.CompleteAsync();
    }

    private static HttpClient Client() => new(new SocketsHttpHandler())
    {
        DefaultRequestVersion = HttpVersion.Version20,
        DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        Timeout = TimeSpan.FromSeconds(20),
    };
}
