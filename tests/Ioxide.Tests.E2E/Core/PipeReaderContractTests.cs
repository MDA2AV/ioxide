using System.IO.Pipelines;
using System.Buffers;
using System.Net.Sockets;
using System.Text;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// <see cref="TcpConnectionPipeReader"/> against the PipeReader contract, and against the ring it
/// is built on: does <c>AdvanceTo(consumed, examined)</c> mean what Pipelines says it means, and do
/// recv buffers go back as consumption moves through them (#226).
/// </summary>
/// <remarks>
/// Both halves matter for a reader that hands out ring memory rather than copies. Getting
/// <c>examined</c> wrong is a spin - ReadAsync hands back the same bytes forever; getting
/// <c>consumed</c> wrong is either a leak (the buffer never returns to the group) or memory handed
/// back while the caller still holds a slice of it.
///
/// Every handler here ignores its first connection when that connection sends nothing and closes:
/// TestServer proves a port is listening by connecting and dropping, so each server serves one
/// probe that is not the test's.
/// </remarks>
internal static class PipeReaderContractTests
{
    public static void Register(Runner runner)
    {
        runner.Test("pipereader: examined-to-the-end parks the next read instead of respinning it", () =>
        {
            // The contract: having examined everything held, ReadAsync must not come back until
            // there is something NEW. A reader that ignores examined returns the same bytes
            // immediately and an ordinary "read until I have a full frame" loop becomes a spin.
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.Start(async conn =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                try
                {
                    ReadResult first = await reader.ReadAsync();
                    if (first.Buffer.IsEmpty && first.IsCompleted)
                    {
                        return;   // the harness probe
                    }

                    string firstSeen = Text(first.Buffer);

                    // Consumed nothing, examined everything.
                    reader.AdvanceTo(first.Buffer.Start, first.Buffer.End);

                    // Must not complete until the client sends its second chunk.
                    // Shorter than the pause the client takes before its second chunk, so a read
                    // that has not come back by here is parked rather than merely slow.
                    Task<ReadResult> second = reader.ReadAsync().AsTask();
                    bool parked = await Task.WhenAny(second, Task.Delay(300)) != second;

                    ReadResult r = await second;
                    string secondSeen = Text(r.Buffer);
                    reader.AdvanceTo(r.Buffer.End);

                    report.TrySetResult(parked
                        ? $"ok:{firstSeen}:{secondSeen}"
                        : $"the second read returned without new bytes: '{secondSeen}'");
                }
                catch (Exception e)
                {
                    report.TrySetResult($"{e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    reader.Complete();
                }
            });

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            NetworkStream stream = client.GetStream();

            stream.Write("AB"u8);
            Thread.Sleep(900);      // comfortably past the handler's 300ms deadline
            stream.Write("C"u8);

            Assert.True(report.Task.Wait(10_000), "the handler never reported");

            // Unconsumed bytes must come back with the new ones appended, not be dropped.
            Assert.Equal("ok:AB:ABC", report.Task.Result);
        });

        runner.Test("pipereader: consuming part of one recv leaves the rest readable", () =>
        {
            // Header and body arriving in a single recv, with the handler consuming only the header.
            // The held sequence then starts mid-segment, which is where AdvanceTo's offsets have to
            // be rebased onto the sequence start - GetOffset counts from the segment's RunningIndex,
            // not from the sequence's logical start, so without the rebase the byte counters go
            // negative and the next read parks forever on bytes that already arrived.
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.Start(async conn =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                try
                {
                    ReadResult first = await reader.ReadAsync();
                    if (first.Buffer.IsEmpty && first.IsCompleted)
                    {
                        return;
                    }

                    // Wait until the whole "HEAD|BODY" is in one buffer.
                    while (first.Buffer.Length < 9)
                    {
                        reader.AdvanceTo(first.Buffer.Start, first.Buffer.End);
                        first = await reader.ReadAsync();
                    }

                    string whole = Text(first.Buffer);

                    // Consume the header only; the body stays held, mid-segment.
                    reader.AdvanceTo(first.Buffer.GetPosition(5), first.Buffer.GetPosition(5));

                    // The body is unexamined, so this must complete from what is already held.
                    Task<ReadResult> again = reader.ReadAsync().AsTask();
                    bool immediate = await Task.WhenAny(again, Task.Delay(2_000)) == again;

                    if (!immediate)
                    {
                        report.TrySetResult($"parked on bytes already held (saw '{whole}')");
                        return;
                    }

                    ReadResult rest = await again;
                    string body = Text(rest.Buffer);
                    reader.AdvanceTo(rest.Buffer.End);

                    report.TrySetResult($"{whole}|{body}");
                }
                catch (Exception e)
                {
                    report.TrySetResult($"{e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    reader.Complete();
                }
            });

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            client.GetStream().Write("HEAD|BODY"u8);

            Assert.True(report.Task.Wait(10_000), "the handler never reported");
            Assert.Equal("HEAD|BODY|BODY", report.Task.Result);
        });

        runner.Test("pipereader: AdvanceTo refuses a position outside what it handed out, past a recv's end and inside its consumed part", () =>
        {
            // AdvanceTo computes the offsets of one recv's positions itself rather than through
            // ReadOnlySequence.GetOffset, which is also what refused a position the sequence does not
            // hold. They stay refused: past the end of the recv, as consumed and as examined, and
            // before the start of what is left of it once part was consumed. Accepted, any of them
            // moves the byte counters past what is held.
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.Start(async conn =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                try
                {
                    ReadResult first = await reader.ReadAsync();
                    if (first.Buffer.IsEmpty && first.IsCompleted)
                    {
                        return;
                    }
                    while (first.Buffer.Length < 9)
                    {
                        reader.AdvanceTo(first.Buffer.Start, first.Buffer.End);
                        first = await reader.ReadAsync();
                    }

                    // One recv, so these positions take the one-slice path; otherwise this tests nothing new.
                    if (!first.Buffer.IsSingleSegment)
                    {
                        report.TrySetResult("the request arrived in more than one recv");
                        return;
                    }
                    object recv = first.Buffer.Start.GetObject()!;
                    int end = first.Buffer.End.GetInteger();

                    // Reported at once when accepted: the counters are wrong from then on, and the
                    // next read parks on bytes that already arrived.
                    string pastEnd = Refusal(() => reader.AdvanceTo(new SequencePosition(recv, end + 1)));
                    if (pastEnd != "refused")
                    {
                        report.TrySetResult($"past the recv's end: {pastEnd}");
                        return;
                    }

                    string examinedPastEnd = Refusal(() => reader.AdvanceTo(first.Buffer.Start, new SequencePosition(recv, end + 1)));
                    if (examinedPastEnd != "refused")
                    {
                        report.TrySetResult($"examined past the recv's end: {examinedPastEnd}");
                        return;
                    }

                    reader.AdvanceTo(first.Buffer.GetPosition(5));   // the header; the body stays, mid-recv
                    ReadResult rest = await reader.ReadAsync();

                    string beforeStart = Refusal(() => reader.AdvanceTo(new SequencePosition(recv, 2)));
                    if (beforeStart != "refused")
                    {
                        report.TrySetResult($"inside its consumed part: {beforeStart}");
                        return;
                    }

                    string body = Text(rest.Buffer);   // still all there after both refusals
                    reader.AdvanceTo(rest.Buffer.End);

                    report.TrySetResult($"refused|refused|{body}");
                }
                catch (Exception e)
                {
                    report.TrySetResult($"{e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    reader.Complete();
                }
            });

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            client.GetStream().Write("HEAD|BODY"u8);

            Assert.True(report.Task.Wait(10_000), "the handler never reported");
            Assert.Equal("refused|refused|BODY", report.Task.Result);
        });

        runner.Test("pipereader: AdvanceTo refuses a position past the first recv while the reader holds two", () =>
        {
            // With two recvs held, a position on the first is in range only up to the first's own
            // end, not up to everything held: past it, it is refused, and the bytes are all still
            // there. Measured against everything held instead, it would be accepted, and consume
            // bytes of the second recv that it never pointed at.
            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.Start(async conn =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                try
                {
                    ReadResult result = await reader.ReadAsync();
                    if (result.Buffer.IsEmpty && result.IsCompleted)
                    {
                        return;
                    }
                    while (result.Buffer.Length < 5)
                    {
                        reader.AdvanceTo(result.Buffer.Start, result.Buffer.End);   // hold it, wait for more
                        result = await reader.ReadAsync();
                    }

                    // Two recvs, so the first slice is not everything held; otherwise this tests nothing.
                    if (result.Buffer.IsSingleSegment)
                    {
                        report.TrySetResult("the two sends arrived in one recv");
                        return;
                    }
                    object first = result.Buffer.Start.GetObject()!;
                    int firstLength = result.Buffer.First.Length;

                    string pastFirst = Refusal(() => reader.AdvanceTo(new SequencePosition(first, firstLength + 1)));
                    if (pastFirst != "refused")
                    {
                        report.TrySetResult($"past the first recv: {pastFirst}");
                        return;
                    }

                    string all = Text(result.Buffer);   // still all there after the refusal
                    reader.AdvanceTo(result.Buffer.End);

                    report.TrySetResult($"refused|{all}");
                }
                catch (Exception e)
                {
                    report.TrySetResult($"{e.GetType().Name}: {e.Message}");
                }
                finally
                {
                    reader.Complete();
                }
            });

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            NetworkStream stream = client.GetStream();
            stream.Write("AB"u8);
            Thread.Sleep(300);      // its own recv: the reader holds it, examined, until the next arrives
            stream.Write("CDE"u8);

            Assert.True(report.Task.Wait(10_000), "the handler never reported");
            Assert.Equal("refused|ABCDE", report.Task.Result);
        });

        runner.Test("pipereader: recv buffers go back to the ring as consumption passes them", () =>
        {
            // The direct form of "do we release the ring buffers as we advance". The buffer group is
            // deliberately tiny: if a consumed buffer did not return, this exhausts the group within
            // a handful of messages and the connection stalls or is torn down. Surviving far more
            // round trips than the group has slots is the assertion.
            const int slots = 8;
            const int rounds = 2_000;

            var report = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            int port = TestServer.StartConfigured(async conn =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                int served = 0;
                bool isProbe = true;
                try
                {
                    while (true)
                    {
                        ReadResult result = await reader.ReadAsync();

                        if (result.Buffer.IsEmpty && result.IsCompleted)
                        {
                            break;
                        }
                        isProbe = false;

                        // Consume everything: every slice becomes fully consumed, so every buffer
                        // behind it must be handed back.
                        long n = result.Buffer.Length;
                        reader.AdvanceTo(result.Buffer.End);

                        for (long i = 0; i < n; i++)
                        {
                            conn.Write("."u8);
                        }
                        await conn.FlushAsync();

                        served += (int)n;
                        if (result.IsCompleted)
                        {
                            break;
                        }
                    }

                    if (!isProbe)
                    {
                        report.TrySetResult($"served {served}");
                    }
                }
                catch (Exception e)
                {
                    report.TrySetResult($"{e.GetType().Name}: {e.Message} (after {served})");
                }
                finally
                {
                    reader.Complete();
                }
            }, new ServerConfig
            {
                RecvBufferSize = 512,
                RecvSlots = slots,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 64 },
            }).Port;

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            client.ReceiveTimeout = 15_000;
            NetworkStream stream = client.GetStream();

            var one = new byte[1];
            for (int i = 0; i < rounds; i++)
            {
                stream.Write("x"u8);
                Assert.Equal(1, stream.Read(one, 0, 1));
            }

            client.Close();
            Assert.True(report.Task.Wait(10_000), "the handler never reported");

            // Many times the slot count, so the group must have been recycled repeatedly.
            Assert.Equal($"served {rounds}", report.Task.Result);
        });

        runner.Test("pipereader: a recv-queue overflow ends the read with an error, not a clean end, and is logged as IOX-TCP-001", () =>
        {
            using var stderr = new StderrCapture();
            // The overflow dropped data, so the close after it is not the peer's: reported as a clean end,
            // a handler takes a truncated stream for a whole one.
            var parked = new TaskCompletionSource<TcpConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var outcome = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            (int port, _, _) = TestServer.StartConfigured(async conn =>
            {
                var reader = new TcpConnectionPipeReader(conn);
                try
                {
                    ReadResult first = await reader.ReadAsync();
                    reader.AdvanceTo(first.Buffer.End);
                    if (first.IsCompleted)
                    {
                        return;   // the harness's listen probe
                    }
                    parked.TrySetResult(conn);
                    await gate.Task;   // not reading while the flood arrives

                    while (true)
                    {
                        ReadResult read = await reader.ReadAsync();
                        reader.AdvanceTo(read.Buffer.End);
                        if (read.IsCompleted)
                        {
                            outcome.TrySetResult("a clean end");
                            return;
                        }
                    }
                }
                catch (IOException e)
                {
                    outcome.TrySetResult("an error: " + e.Message);
                }
                finally
                {
                    reader.Complete();
                }
            }, new ServerConfig
            {
                RecvBufferSize = 64,
                RecvSlots = 256,
                Tcp = new TcpOptions { WriteSlabSize = 4096, PoolMax = 8, RecvQueueEntries = 8, RecvQueuePauseAt = 4, RecvQueueResumeAt = 2 },
            });

            using var client = new TcpClient();
            client.Connect("127.0.0.1", port);
            NetworkStream stream = client.GetStream();
            stream.Write(new byte[64]);
            Assert.True(parked.Task.Wait(TimeSpan.FromSeconds(10)), "the handler never parked");
            TcpConnection conn = parked.Task.Result;

            stream.Write(new byte[4096]);   // 64-byte buffers: 64 deliveries into an 8-slot queue
            var clock = System.Diagnostics.Stopwatch.StartNew();
            while (!conn.RecvOverflowed && clock.ElapsedMilliseconds < 10_000)
            {
                Thread.Sleep(10);
            }
            Assert.True(conn.RecvOverflowed, "the queue never overflowed");
            Assert.True(stderr.Text.Contains("IOX-TCP-001 recv queue overflow (RecvQueueEntries 8), closing the connection", StringComparison.Ordinal),
                $"stderr had: [{stderr.Text}]");
            gate.SetResult();

            Assert.True(outcome.Task.Wait(TimeSpan.FromSeconds(10)), "the handler never finished reading");
            Assert.True(outcome.Task.Result.StartsWith("an error", StringComparison.Ordinal),
                $"the overflow reached the handler as {outcome.Task.Result}");
        });
    }

    private static string Text(in ReadOnlySequence<byte> buffer) => Encoding.ASCII.GetString(buffer.ToArray());

    // "refused" for the out-of-range refusal ReadOnlySequence makes, and what happened instead otherwise.
    private static string Refusal(Action advance)
    {
        try
        {
            advance();
            return "accepted";
        }
        catch (ArgumentOutOfRangeException)
        {
            return "refused";
        }
        catch (Exception e)
        {
            return $"{e.GetType().Name}: {e.Message}";
        }
    }
}
