using System.Buffers.Text;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace ioxide;

/// <summary>
/// The millisecond clock every timeout and deadline reads: CLOCK_MONOTONIC_COARSE, the clock
/// <see cref="Environment.TickCount64"/> reads, called through the vDSO's own entry point with no
/// runtime shim or libc wrapper in between (~2.1 ns against ~3.6 ns). It returns what
/// Environment.TickCount64 returns, except under an LD_PRELOAD wrapper around libc's
/// clock_gettime (libfaketime), which it bypasses; so ioxide reads only this clock, and hands it
/// to the code it calls as nowMs.
/// </summary>
public static unsafe partial class Native {
    private const int CLOCK_MONOTONIC = 1;
    private const int CLOCK_MONOTONIC_COARSE = 6;
    private const int CLOCK_THREAD_CPUTIME_ID = 3;
    private const int RTLD_LAZY   = 1;
    private const int RTLD_NOLOAD = 4;   // the same on glibc and musl

    // The vDSO's clock_gettime. Null where none is found: Environment.TickCount64 serves.
    private static readonly delegate* unmanaged[SuppressGCTransition]<int, __kernel_timespec*, int> VdsoClock =
        FindVdsoClock();

    // Whether the vDSO reads CLOCK_MONOTONIC itself, off the TSC or the like. On a clocksource it can't read (hpet,
    // acpi_pm, some hypervisors') every read is a syscall, and MonotonicNs reads the coarse clock instead.
    internal static readonly bool FineClockCheap = VdsoClock != null && FineReadNs(VdsoClock) < 75;

    /// <summary>
    /// Milliseconds on CLOCK_MONOTONIC_COARSE, read straight from the vDSO: the clock of every ioxide
    /// timeout and deadline.
    /// </summary>
    public static long MonotonicMs
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (VdsoClock == null)
            {
                return Environment.TickCount64;
            }

            __kernel_timespec ts;
            VdsoClock(CLOCK_MONOTONIC_COARSE, &ts);
            return ts.tv_sec * 1000 + ts.tv_nsec / 1_000_000;
        }
    }

    internal static bool MonotonicMsFromVdso => VdsoClock != null;

    /// <summary>
    /// Nanoseconds on CLOCK_MONOTONIC, from the vDSO (~15 ns a read): the clock <see cref="MonotonicMs"/> reads at a
    /// millisecond's grain, at a nanosecond's. What a reactor that balances accepts times its loop's wait with. Where the
    /// vDSO would make a syscall of every read, <see cref="MonotonicMs"/> in nanoseconds.
    /// </summary>
    internal static long MonotonicNs
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            if (!FineClockCheap)
            {
                return MonotonicMs * 1_000_000;
            }

            __kernel_timespec ts;
            VdsoClock(CLOCK_MONOTONIC, &ts);
            return ts.tv_sec * 1_000_000_000 + ts.tv_nsec;
        }
    }

    /// <summary>What a read of the fine clock costs, in nanoseconds, where there is a vDSO clock.</summary>
    internal static long FineReadNs() => FineReadNs(VdsoClock);

    // Timed by that clock: the least of 16 rounds of 8 reads, which a preemption can only make longer. The clock comes as
    // an argument: read from its field while Native is still being initialized, each read would pay for the runtime's
    // check of that (about 75 ns), and the clock would look like a syscall.
    private static long FineReadNs(delegate* unmanaged[SuppressGCTransition]<int, __kernel_timespec*, int> clock)
    {
        __kernel_timespec ts;
        long best = long.MaxValue;
        for (int round = 0; round < 16; round++)
        {
            clock(CLOCK_MONOTONIC, &ts);
            long from = ts.tv_sec * 1_000_000_000 + ts.tv_nsec;
            for (int i = 0; i < 8; i++)
            {
                clock(CLOCK_MONOTONIC, &ts);
            }
            best = Math.Min(best, ts.tv_sec * 1_000_000_000 + ts.tv_nsec - from);
        }
        return best / 8;
    }

    /// <summary>What the calling thread has spent on a CPU so far, in nanoseconds. A system call.</summary>
    internal static long ThreadCpuNs
    {
        get
        {
            __kernel_timespec ts = default;
            clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
            return ts.tv_sec * 1_000_000_000 + ts.tv_nsec;
        }
    }

    /// <summary>
    /// The calling thread's schedstat file, for <see cref="TryReadSchedStat"/>: it stays that thread's, whichever thread
    /// reads it. -1 where the kernel keeps none (CONFIG_SCHED_INFO off).
    /// </summary>
    internal static int OpenThreadSchedStat() => open("/proc/thread-self/schedstat", O_RDONLY | O_CLOEXEC, 0);

    /// <summary>
    /// What the thread of a schedstat file (<see cref="OpenThreadSchedStat"/>) has spent so far on a CPU and waiting on a
    /// run queue for one, in nanoseconds. A system call; false if the file could not be read.
    /// </summary>
    internal static bool TryReadSchedStat(int fd, out long cpuNs, out long cpuWaitNs)
    {
        byte* text = stackalloc byte[64];
        nint read = pread(fd, text, 64, 0);
        if (read > 0)
        {
            return TryParseSchedStat(new ReadOnlySpan<byte>(text, (int)read), out cpuNs, out cpuWaitNs);
        }
        cpuNs = cpuWaitNs = 0;
        return false;
    }

    // "<on a CPU> <waiting for one> <timeslices>\n", the first two in nanoseconds.
    internal static bool TryParseSchedStat(ReadOnlySpan<byte> text, out long cpuNs, out long cpuWaitNs)
    {
        cpuWaitNs = 0;
        if (!Utf8Parser.TryParse(text, out cpuNs, out int used) || used >= text.Length || text[used] != ' ')
        {
            return false;
        }
        text = text[(used + 1)..];
        return Utf8Parser.TryParse(text, out cpuWaitNs, out used) && used < text.Length && text[used] == ' ';
    }

    [DllImport("libc")] private static extern int clock_gettime(int clock, __kernel_timespec* ts);

    [DllImport("libc")] private static extern nint pread(int fd, byte* buf, nuint count, long offset);

    private static delegate* unmanaged[SuppressGCTransition]<int, __kernel_timespec*, int> FindVdsoClock()
    {
        // Our own dlopen, for RTLD_NOLOAD: it returns only an object already loaded, so a miss loads nothing.
        if (!NativeLibrary.TryGetExport(NativeLibrary.GetMainProgramHandle(), "dlopen", out nint dlopenEntry))
        {
            return null;
        }

        var dlopen = (delegate* unmanaged<byte*, int, nint>)dlopenEntry;
        nint vdso;
        fixed (byte* glibcName = "linux-vdso.so.1\0"u8, muslName = "linux-gate.so.1\0"u8)
        {
            vdso = dlopen(glibcName, RTLD_LAZY | RTLD_NOLOAD);
            if (vdso == 0)
            {
                vdso = dlopen(muslName, RTLD_LAZY | RTLD_NOLOAD);
            }
        }

        // x86_64 exports __vdso_clock_gettime, arm64 __kernel_clock_gettime (vdso(7)).
        if (vdso == 0 ||
            (!NativeLibrary.TryGetExport(vdso, "__vdso_clock_gettime", out nint entry) &&
             !NativeLibrary.TryGetExport(vdso, "__kernel_clock_gettime", out entry)))
        {
            return null;
        }

        var clock = (delegate* unmanaged[SuppressGCTransition]<int, __kernel_timespec*, int>)entry;
        __kernel_timespec ts;
        return clock(CLOCK_MONOTONIC_COARSE, &ts) == 0 && clock(CLOCK_MONOTONIC, &ts) == 0 ? clock : null;
    }
}
