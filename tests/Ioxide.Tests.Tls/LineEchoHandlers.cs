using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// A line protocol over TLS for peers that are not HTTP clients: every line the client sends is answered with
/// <c>ack:&lt;line&gt;</c>. Through <see cref="TlsConnectionDualPipe"/> or through the raw session, and either way the
/// server says what happened to each connection in <see cref="ServerLog"/>, so a test can tell a handshake that failed
/// from a read that faulted from a peer that went quiet.
/// </summary>
internal static class LineEchoHandlers
{
    public enum Path
    {
        /// <summary><see cref="TlsConnectionDualPipe"/>, the way an HTTP/2 server or a framework serves.</summary>
        Pipe,

        /// <summary><see cref="TlsSession.Decrypt"/> and <see cref="TlsSession.Write"/> on the ring's own snapshots.</summary>
        Raw,
    }

    public static Func<Reactor, TcpConnection, Task> Create(Path path, ServerLog log)
        => path == Path.Pipe ? (r, c) => ThroughPipe(r, c, log) : (r, c) => ThroughSession(r, c, log);

    private static async Task ThroughPipe(Reactor reactor, TcpConnection connection, ServerLog log)
    {
        TlsSession? session = null;
        TlsConnectionDualPipe? pipe = null;
        try
        {
            try
            {
                session = await reactor.GetService<TlsService>().AcceptAsync(connection);
            }
            catch (Exception e)
            {
                log.Add($"handshake failed: {e.Message}");
                return;
            }

            log.Add(Accepted(session));
            pipe = new TlsConnectionDualPipe(connection, session);
            var line = new StringBuilder();

            try
            {
                while (true)
                {
                    ReadResult read = await pipe.Input.ReadAsync();
                    bool quit = false;
                    foreach (ReadOnlyMemory<byte> segment in read.Buffer)
                    {
                        foreach (string answer in Lines(line, segment.Span))
                        {
                            pipe.Output.Write(Encoding.ASCII.GetBytes(answer));
                            quit |= answer == Bye;
                        }
                    }
                    pipe.Input.AdvanceTo(read.Buffer.End);

                    if (pipe.Output.UnflushedBytes > 0)
                    {
                        await pipe.Output.FlushAsync();
                    }

                    if (quit)
                    {
                        log.Add("quit");
                        return;   // the server ends the connection: the dispose below sends close_notify
                    }

                    if (read.IsCompleted)
                    {
                        log.Add($"eof closed={session.Closed}");
                        return;
                    }
                }
            }
            catch (Exception e)
            {
                log.Add($"fault: {e.Message}");
            }
        }
        finally
        {
            if (pipe is not null)
            {
                await pipe.DisposeAsync();
            }
            else
            {
                session?.Dispose();
            }
            connection.DecRef();
        }
    }

    private static async Task ThroughSession(Reactor reactor, TcpConnection connection, ServerLog log)
    {
        TlsSession? session = null;
        try
        {
            try
            {
                session = await reactor.GetService<TlsService>().AcceptAsync(connection);
            }
            catch (Exception e)
            {
                log.Add($"handshake failed: {e.Message}");
                return;
            }

            log.Add(Accepted(session));
            var line = new StringBuilder();

            try
            {
                // Send first: a request that rode in with the client's Finished is already decrypted.
                if (Answer(session, connection, line, session.DrainPlaintext()))
                {
                    await connection.FlushAsync();
                }

                while (true)
                {
                    RecvSnapshot snapshot = await connection.ReadAsync();
                    bool answered = false;
                    Exception? fault = null;

                    while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
                    {
                        if (!item.HasBuffer)
                        {
                            continue;
                        }

                        try
                        {
                            if (fault is null)
                            {
                                answered |= Answer(session, connection, line, Decrypt(session, item));
                            }
                        }
                        catch (Exception e)
                        {
                            fault = e;
                        }
                        finally
                        {
                            connection.ReturnBuffer(in item);
                        }
                    }

                    if (answered)
                    {
                        await connection.FlushAsync();
                    }

                    if (fault is not null)
                    {
                        throw fault;
                    }

                    if (line.ToString() == QuitMark)
                    {
                        log.Add("quit");
                        return;   // the server ends the connection: the dispose below sends close_notify
                    }

                    if (snapshot.IsClosed || session.Closed)
                    {
                        log.Add($"eof closed={session.Closed}");
                        return;
                    }
                }
            }
            catch (Exception e)
            {
                log.Add($"fault: {e.Message}");
            }
        }
        finally
        {
            session?.Dispose();
            connection.DecRef();
        }
    }

    private static unsafe ReadOnlySpan<byte> Decrypt(TlsSession session, in SpscRecvRing.Item item)
        => session.Decrypt(item.Ptr, item.Len);

    private static bool Answer(TlsSession session, TcpConnection connection, StringBuilder line, ReadOnlySpan<byte> plaintext)
    {
        bool any = false;
        foreach (string answer in Lines(line, plaintext))
        {
            session.Write(connection, Encoding.ASCII.GetBytes(answer));
            any = true;
            if (answer == Bye)
            {
                line.Clear().Append(QuitMark);   // the raw loop ends after this batch's flush
                break;
            }
        }
        return any;
    }

    /// <summary>The answer to a line reading <c>quit</c>: the server says it, then ends the connection itself.</summary>
    public const string Bye = "bye\n";

    private const string QuitMark = "\u0000quit";

    // Whole lines out of what arrived, each answered; a partial one waits in `line` for the rest.
    private static List<string> Lines(StringBuilder line, ReadOnlySpan<byte> bytes)
    {
        var answers = new List<string>();
        foreach (byte b in bytes)
        {
            if (b == (byte)'\n')
            {
                string text = line.ToString().TrimEnd('\r');
                answers.Add(text == "quit" ? Bye : $"ack:{text}\n");
                line.Clear();
                if (text == "quit")
                {
                    break;
                }
            }
            else
            {
                line.Append((char)b);
            }
        }
        return answers;
    }

    private static string Accepted(TlsSession session)
        => $"accepted kernelTx={session.KernelTx} kernelRx={session.KernelRx} version=0x{session.NegotiatedProtocolVersion:x4}";
}

/// <summary>What a server's handlers report, in order, for a test to wait on.</summary>
internal sealed class ServerLog
{
    private readonly ConcurrentQueue<string> _entries = new();

    public void Add(string entry) => _entries.Enqueue(entry);

    public IReadOnlyList<string> Entries => [.. _entries];

    /// <summary>The first entry starting with <paramref name="prefix"/>, waited for; null when none came in time.</summary>
    public string? WaitFor(string prefix, int timeoutMs = 10_000)
    {
        string? found = null;
        SpinWait.SpinUntil(() =>
        {
            found = _entries.FirstOrDefault(e => e.StartsWith(prefix, StringComparison.Ordinal));
            return found is not null;
        }, timeoutMs);
        return found;
    }

    /// <summary>Entries other than the harness's own liveness probe, which connects and hangs up mid-handshake.</summary>
    public IReadOnlyList<string> Real
        => [.. _entries.Where(e => !e.StartsWith("handshake failed: connection closed during TLS handshake", StringComparison.Ordinal))];

    public override string ToString() => string.Join(" | ", Entries);
}
