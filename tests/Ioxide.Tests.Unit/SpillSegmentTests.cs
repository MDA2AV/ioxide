using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// A Segmented connection's spill segments are its own: each twice the last, kept for its next response and
/// freed when it is recycled. A pool the reactor shared between connections handed one to two of them (#402).
/// They go out UIO_MAXIOV iovecs to a SENDMSG at most (#675), and hold no more than a flush counts.
/// </summary>
internal static unsafe class SpillSegmentTests
{
    private const int Slab = 4096;

    public static void Register(Runner runner)
    {
        runner.Test("tcp: a Segmented connection reuses its spill segments for its next response, and frees them when it is recycled", () =>
        {
            TcpConnection conn = Connection();
            try
            {
                List<nint> first = Spill(conn, 3).Starts;
                conn.CompleteFlush();   // the send is done
                List<nint> second = Spill(conn, 3).Starts;
                conn.CompleteFlush();
                int kept = KeptOf(conn);
                conn.Clear();
                int afterRecycle = KeptOf(conn);

                Assert.True(first.Distinct().Count() == 3, $"{first.Distinct().Count()} distinct segments spilled, not 3: the overflow never ran");
                Assert.True(second.SequenceEqual(first), "the second response spilled into new segments, not the ones the first kept");
                Assert.True(kept == 3, $"{kept} segments kept between responses, not 3");
                Assert.True(afterRecycle == 0, $"{afterRecycle} segments still held after the recycle");
            }
            finally
            {
                conn.Dispose();
            }
        });

        runner.Test("tcp: each spill segment of a Segmented response is twice the last, from twice the slab up to 64 slabs", () =>
        {
            TcpConnection conn = Connection();
            try
            {
                List<int> sizes = Spill(conn, 8).Sizes;
                conn.Clear();

                int[] expected = [2 * Slab, 4 * Slab, 8 * Slab, 16 * Slab, 32 * Slab, 64 * Slab, 64 * Slab, 64 * Slab];
                Assert.True(sizes.SequenceEqual(expected), $"segments of {string.Join(", ", sizes)} bytes, not {string.Join(", ", expected)}");
            }
            finally
            {
                conn.Dispose();
            }
        });

        // The kernel refuses a msghdr of more than UIO_MAXIOV iovecs whole, so a response spilled into 1024 segments or
        // more sent nothing, and its connection was torn down (#675).
        runner.Test("tcp: a Segmented flush's msghdr names 1024 iovecs at most, the most one sendmsg takes, and what a send took moves it on to the rest", () =>
        {
            TcpConnection conn = Connection(64);   // segments of 4 KiB from the sixth on
            try
            {
                var seen = new List<string>();

                Spill(conn, 1023);   // the slab and 1023 segments: one SENDMSG, as before
                BuildIovec(conn);
                Native.iovec* iov = conn.MsgHdr->msg_iov;
                seen.Add(Window(conn, iov));
                conn.CompleteFlush();

                Spill(conn, 1024);   // one more: all of the first 1024, then the one left
                BuildIovec(conn);
                iov = conn.MsgHdr->msg_iov;
                seen.Add(Window(conn, iov));
                conn.AdvanceIov(Bytes(iov, 0, 1024));
                seen.Add(Window(conn, iov));
                conn.CompleteFlush();

                Spill(conn, 1100);   // a short send that stops 10 bytes into the third entry, then all the next SENDMSG named
                BuildIovec(conn);
                iov = conn.MsgHdr->msg_iov;
                seen.Add(Window(conn, iov));
                conn.AdvanceIov(64 + 128 + 10);
                seen.Add($"{Window(conn, iov)} from {conn.MsgHdr->msg_iov->iov_len} bytes");
                conn.AdvanceIov(Bytes(iov, 2, 1026));
                seen.Add(Window(conn, iov));
                conn.CompleteFlush();

                Assert.Equal("0+1024 | 0+1024, 1024+1 | 0+1024, 2+1024 from 246 bytes, 1026+75", $"{seen[0]} | {seen[1]}, {seen[2]} | {seen[3]}, {seen[4]}, {seen[5]}");
            }
            finally
            {
                conn.Dispose();
            }
        });

        // A flush counts what is staged for it in an int (WriteInFlight): past int.MaxValue bytes the count wrapped, and the
        // flush sent part of it as if it were all. The spans here are only advanced over, never written, so the gigabytes
        // they reserve are never touched. Each response begins with the slab full, so a GiB more is asked for of a segment
        // that has other bytes before it: the slab, a GiB and a GiB are a byte past int.MaxValue.
        runner.Test("tcp: under Segmented, a span or write that would take what is staged for one flush past int.MaxValue bytes, the most a flush counts, is refused, as Grow refuses past its cap", () =>
        {
            const int GiB = 1 << 30;
            const int Rest = int.MaxValue - Slab - GiB;   // all that is left after the slab and a GiB: a GiB less the slab and a byte
            TcpConnection conn = Connection();
            try
            {
                var first = new List<string>
                {
                    Ask(conn, 1, Slab),
                    Ask(conn, GiB, GiB),
                    Ask(conn, Rest + 1, 0),   // a byte past it
                    Ask(conn, Rest, Rest),    // all of it, in a segment no bigger than that
                    Ask(conn, 1, 1),
                    WriteOne(conn),
                };
                conn.CompleteFlush();   // sent: the next response counts from nothing

                var second = new List<string>
                {
                    Ask(conn, 1, Slab),
                    Ask(conn, GiB, GiB / 2),   // half of the segment the first one kept
                    Ask(conn, GiB - 1, 0),     // a segment for nearly a GiB more, given back unwritten below
                };
                conn.AdvanceWrite(0);   // as a file read that read nothing does
                second.Add(Ask(conn, GiB / 2, GiB / 2));   // the rest of the first segment, written to again
                second.Add(Ask(conn, Rest, Rest));         // and up to int.MaxValue again, in a segment no bigger than that
                second.Add(Ask(conn, 1, 1));
                conn.CompleteFlush();

                Assert.Equal($"{Slab}, {GiB}, refused, {Rest}, refused, write refused | {Slab}, {GiB}, {GiB - 1}, {GiB / 2}, {Rest}, refused",
                    $"{string.Join(", ", first)} | {string.Join(", ", second)}");
            }
            finally
            {
                conn.Dispose();
            }
        });

        // A Write copies segment by segment, so one past the room left took what fit and was refused only at the next
        // segment, and a caller who flushed and wrote it again sent those bytes twice. It is refused before a byte is taken,
        // whether the span it starts in is full or has room left; one that fits is taken whole, its end in a segment cut to
        // what is left.
        runner.Test("tcp: under Segmented, a Write that would take what is staged for one flush past int.MaxValue bytes is refused whole, taking nothing, and one that fits is taken whole", () =>
        {
            const int GiB = 1 << 30;
            const int Rest = int.MaxValue - Slab - GiB;   // the room after the slab and a GiB
            TcpConnection conn = Connection();
            try
            {
                var seen = new List<string>();

                // The slab, a GiB, then a segment cut to all but 10 bytes of the room, and full: no room in the span.
                conn.Advance(conn.GetSpan(1).Length);
                conn.Advance(conn.GetSpan(GiB).Length);
                conn.Advance(conn.GetSpan(Rest - 10).Length);
                seen.Add($"room {int.MaxValue - Staged(conn)}: {WriteOf(conn, 20)}, {WriteOf(conn, 10)}, {WriteOf(conn, 1)}");
                conn.CompleteFlush();

                // The same room, with 4 bytes of it left in the span: the loop took those, and 6 more in a new segment.
                conn.Advance(conn.GetSpan(1).Length);
                conn.Advance(conn.GetSpan(GiB).Length);
                conn.Advance(conn.GetSpan(Rest - 6).Length - 4);
                seen.Add($"room {int.MaxValue - Staged(conn)}: {WriteOf(conn, 20)}, {WriteOf(conn, 10)}, {WriteOf(conn, 1)}");
                conn.CompleteFlush();

                const string Expected = "room 10: Write(20) refused +0, Write(10) taken +10, Write(1) refused +0";
                Assert.Equal($"{Expected} | {Expected}", string.Join(" | ", seen));
            }
            finally
            {
                conn.Dispose();
            }
        });
    }

    // On a reactor that never runs, as AdapterParkTests uses.
    private static TcpConnection Connection(int slab = Slab)
    {
        var reactor = new Reactor(0, new ServerConfig { ReactorCount = 1, Tcp = null, Udp = null });
        return new TcpConnection(reactor, -1, slab, 8, WriteOverflowStrategy.Segmented);
    }

    // Where the msghdr's entries start in the flush's iovec, and how many it names.
    private static string Window(TcpConnection conn, Native.iovec* iov)
        => $"{conn.MsgHdr->msg_iov - iov}+{conn.MsgHdr->msg_iovlen}";

    // What entries [from, to) of the iovec hold now.
    private static int Bytes(Native.iovec* iov, int from, int to)
    {
        long sum = 0;
        for (int i = from; i < to; i++)
        {
            sum += (long)iov[i].iov_len;
        }
        return (int)sum;
    }

    // A span of `size`, advanced over by `advance`: its length, or the refusal.
    private static string Ask(TcpConnection conn, int size, int advance)
    {
        try
        {
            int length = conn.GetSpan(size).Length;
            conn.Advance(Math.Min(advance, length));
            return $"{length}";
        }
        catch (OutOfMemoryException)
        {
            return "refused";
        }
    }

    private static string WriteOne(TcpConnection conn)
    {
        try
        {
            conn.Write("x"u8);
            return "write taken";
        }
        catch (OutOfMemoryException)
        {
            return "write refused";
        }
    }

    // A Write of `length` bytes: taken or refused, and how much it added to what is staged.
    private static string WriteOf(TcpConnection conn, int length)
    {
        long before = Staged(conn);
        string outcome;
        try
        {
            conn.Write(new byte[length]);
            outcome = "taken";
        }
        catch (OutOfMemoryException)
        {
            outcome = "refused";
        }
        return $"Write({length}) {outcome} +{Staged(conn) - before}";
    }

    // What is staged for the flush, counted from the slab and every chained segment.
    private static long Staged(TcpConnection conn)
    {
        long staged = conn.WriteTail;
        var segments = (Array)typeof(TcpConnection).GetField("_ov", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(conn)!;
        for (int i = 0; i < OvCountOf(conn); i++)
        {
            object segment = segments.GetValue(i)!;
            staged += (int)segment.GetType().GetField("Used")!.GetValue(segment)!;
        }
        return staged;
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ovCount")]
    private static extern ref int OvCountOf(TcpConnection conn);

    [UnsafeAccessor(UnsafeAccessorKind.Method, Name = "BuildIovec")]
    private static extern void BuildIovec(TcpConnection conn);

    // Fills the primary slab and then `segments` spill segments, returning where each starts and its size.
    private static (List<nint> Starts, List<int> Sizes) Spill(TcpConnection conn, int segments)
    {
        conn.Advance(conn.GetSpan(1).Length);
        var starts = new List<nint>();
        var sizes = new List<int>();
        for (int i = 0; i < segments; i++)
        {
            Span<byte> span = conn.GetSpan(1);   // the last one is full, so this is all of the next
            starts.Add((nint)Unsafe.AsPointer(ref MemoryMarshal.GetReference(span)));
            sizes.Add(span.Length);
            conn.Advance(span.Length);
        }
        return (starts, sizes);
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_ovKept")]
    private static extern ref int KeptOf(TcpConnection conn);
}
