using System.Buffers;
using System.IO.Pipelines;
using System.Text;
using ioxide;
using ioxide.tls;
using ioxide.utils;

namespace Ioxide.Tests;

/// <summary>
/// What a <see cref="TlsSession"/> decrypted is handed out once. A handler may read the start of a connection through the
/// session and leave the rest to a <see cref="TlsConnectionDualPipe"/>, which then starts where the handler stopped: it
/// used to start with the bytes the handler had just read, so their request was served twice.
/// </summary>
internal static class DrainPlaintextTests
{
    public static void Register(Runner runner, bool ktls)
    {
        foreach ((string mode, bool kernelTx, bool kernelRx) in new[]
        {
            ("BoringSSL", false, false),
            ("kTLS send", true, false),
            ("kTLS send and receive", true, true),
        })
        {
            runner.Test($"tls plaintext once, {mode}: a pipe made after the handler read a request itself starts with the next", () =>
            {
                int port = Start(FirstLineThenPipe, kernelTx, kernelRx);
                using RawTlsStream client = RawTlsStream.Connect(port);
                Check(client, sendFirst: true);
            }, skip: kernelTx && !ktls);

            runner.Test($"tls plaintext once, {mode}: and so it does after one that came with the client's Finished", () =>
            {
                int port = Start(FirstLineThenPipe, kernelTx, kernelRx);
                using RawTlsStream client = RawTlsStream.ConnectWithFinished(port, after: default, request: "first\n"u8);
                Check(client, sendFirst: false);
            }, skip: kernelTx && !ktls);

            foreach (string through in new[] { "Decrypt", "DecryptInto" })
            {
                runner.Test($"tls plaintext once, {mode}: {through} gives what came with the client's Finished to a handler that didn't drain it, and a pipe made later has none of it", () =>
                {
                    int port = Start((connection, session) => UndrainedThenPipe(connection, session, through), kernelTx, kernelRx);
                    using RawTlsStream client = RawTlsStream.ConnectWithFinished(port, after: default, request: "first\n"u8);
                    client.Socket.ReceiveTimeout = 10_000;
                    Assert.Equal("ready\n", Read(client, lines: 1));   // or the second line could come in the handshake too
                    client.Write("second\n"u8);
                    Assert.Equal("raw first\nraw second\n", Read(client, lines: 2));
                    client.Write("third\n"u8);
                    Assert.Equal("pipe third\n", Read(client, lines: 1));
                }, skip: kernelTx && !ktls);
            }
        }
    }

    private static void Check(RawTlsStream client, bool sendFirst)
    {
        client.Socket.ReceiveTimeout = 10_000;
        if (sendFirst)
        {
            client.Write("first\n"u8);
        }
        Assert.Equal("raw first\n", Read(client, lines: 1));

        client.Write("second\n"u8);
        Assert.Equal("pipe second\n", Read(client, lines: 1));
    }

    private static int Start(Func<TcpConnection, TlsSession, Task> serve, bool kernelTx = false, bool kernelRx = false)
    {
        (string certPath, string keyPath) = TestCert.Ensure();
        var options = new TlsOptions { CertificatePath = certPath, KeyPath = keyPath, KernelTx = kernelTx, KernelRx = kernelRx };
        return TestServer.Start(async connection =>
        {
            TlsSession session;
            try
            {
                session = await connection.Reactor.GetService<TlsService>()!.AcceptAsync(connection);
            }
            catch (IOException)
            {
                return;   // the harness probes the port with a raw TCP connection, which fails the handshake
            }

            using (session)
            {
                await serve(connection, session);
            }
        }, r => TlsService.Start(r, options));
    }

    // The first line through the session, drained or decrypted, and answered; the rest through a pipe.
    private static async Task FirstLineThenPipe(TcpConnection connection, TlsSession session)
    {
        var line = new StringBuilder(Encoding.ASCII.GetString(session.DrainPlaintext()));
        while (line.Length == 0)
        {
            if (!await DecryptNext(connection, session, line))
            {
                return;
            }
        }
        session.Write(connection, Encoding.ASCII.GetBytes($"raw {line}"));
        await connection.FlushAsync();

        await RestThroughPipe(connection, session);
    }

    // What comes until the second line, taken through the session by a handler that never asks for what the handshake
    // decrypted, and answered; the rest through a pipe.
    private static async Task UndrainedThenPipe(TcpConnection connection, TlsSession session, string through)
    {
        session.Write(connection, "ready\n"u8);
        await connection.FlushAsync();

        var got = new StringBuilder();
        var into = new Pipe();
        while (!got.ToString().EndsWith("second\n"))
        {
            if (!await DecryptNext(connection, session, got, through == "DecryptInto" ? into : null))
            {
                return;
            }
        }
        foreach (string line in got.ToString().Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            session.Write(connection, Encoding.ASCII.GetBytes($"raw {line}\n"));
        }
        await connection.FlushAsync();
        await RestThroughPipe(connection, session);
    }

    private static async Task RestThroughPipe(TcpConnection connection, TlsSession session)
    {
        await using var pipe = new TlsConnectionDualPipe(connection, session, ownsSession: false);
        while (true)
        {
            ReadResult read = await pipe.Input.ReadAsync();
            if (read.Buffer.IsEmpty && read.IsCompleted)
            {
                return;
            }
            pipe.Output.Write(Encoding.ASCII.GetBytes($"pipe {Encoding.ASCII.GetString(read.Buffer)}"));
            pipe.Input.AdvanceTo(read.Buffer.End);
            await pipe.Output.FlushAsync();
        }
    }

    // Through DecryptInto where it is given a pipe for it, or else Decrypt.
    private static async Task<bool> DecryptNext(TcpConnection connection, TlsSession session, StringBuilder into, Pipe? pipe = null)
    {
        RecvSnapshot snapshot = await connection.ReadAsync();
        while (connection.TryGetItem(snapshot, out SpscRecvRing.Item item))
        {
            if (item.HasBuffer)
            {
                into.Append(pipe is null ? Decrypt(session, item) : DecryptInto(session, item, pipe));
                connection.ReturnBuffer(in item);
            }
        }
        return !snapshot.IsClosed && !session.Closed;
    }

    private static unsafe string Decrypt(TlsSession session, in SpscRecvRing.Item item)
        => Encoding.ASCII.GetString(session.Decrypt(item.Ptr, item.Len));

    private static unsafe string DecryptInto(TlsSession session, in SpscRecvRing.Item item, Pipe pipe)
    {
        int written = session.DecryptInto(item.Ptr, item.Len, pipe.Writer);
        pipe.Writer.FlushAsync().GetAwaiter().GetResult();   // a few bytes, never made to wait
        if (!pipe.Reader.TryRead(out ReadResult read))
        {
            return "";
        }
        string got = Encoding.ASCII.GetString(read.Buffer);
        pipe.Reader.AdvanceTo(read.Buffer.End);
        Assert.Equal(got.Length, written);
        return got;
    }

    private static string Read(RawTlsStream client, int lines)
    {
        var got = new StringBuilder();
        byte[] buffer = new byte[256];
        while (got.ToString().Count(c => c == '\n') < lines)
        {
            int n = client.Read(buffer);
            if (n <= 0)
            {
                break;
            }
            got.Append(Encoding.ASCII.GetString(buffer, 0, n));
        }
        return got.ToString();
    }
}
