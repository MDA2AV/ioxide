using System.Runtime.InteropServices;

namespace Ioxide.Tests;

/// <summary>
/// A seccomp filter that fails one system call on the calling thread, as a container's profile does, or in place of a kernel
/// too old for it.
/// </summary>
/// <remarks>
/// For the rest of the thread's life, and every thread it creates inherits it: for a thread that ends with its test and
/// starts nothing. No privilege is needed once no_new_privs is set.
/// </remarks>
public static unsafe class Seccomp
{
    // linux/prctl.h and linux/seccomp.h.
    private const int PrSetNoNewPrivs = 38;
    private const int PrSetSeccomp = 22;
    private const nuint SeccompModeFilter = 2;
    private const uint SeccompRetErrno = 0x0005_0000;
    private const uint SeccompRetAllow = 0x7fff_0000;

    // linux/filter.h: load a word of seccomp_data, compare it, return.
    private const ushort BpfLdWAbs = 0x20;
    private const ushort BpfJeqK = 0x15;
    private const ushort BpfRetK = 0x06;
    private const uint SeccompDataNr = 0;      // offsetof(struct seccomp_data, nr)
    private const uint SeccompDataArgs = 16;   // offsetof(struct seccomp_data, args), 8 bytes each

    /// <summary>The numbers in <see cref="Refuse"/> are known for this architecture, and the kernel has seccomp.</summary>
    public static bool Available { get; } =
        RuntimeInformation.ProcessArchitecture is Architecture.X64 or Architecture.Arm64
        && File.ReadAllText("/proc/self/status").Contains("Seccomp:");

    /// <summary>
    /// Fails the system call with <paramref name="errno"/> on this thread from now on, when each of <paramref name="args"/>
    /// has the value given; everything else is allowed. Its number differs per architecture.
    /// </summary>
    public static void Refuse(uint x64, uint arm64, uint errno, params ReadOnlySpan<(int Index, uint Value)> args)
    {
        // The number, then each argument's low word, and the refusal once they all match: a mismatch jumps to the last line.
        int length = 2 + 2 * args.Length + 2;
        SockFilter* program = stackalloc SockFilter[length];
        program[0] = new() { Code = BpfLdWAbs, K = SeccompDataNr };
        program[1] = new() { Code = BpfJeqK, Jf = (byte)(length - 3), K = RuntimeInformation.ProcessArchitecture == Architecture.X64 ? x64 : arm64 };
        for (int i = 0; i < args.Length; i++)
        {
            int at = 2 + 2 * i;
            program[at] = new() { Code = BpfLdWAbs, K = SeccompDataArgs + 8 * (uint)args[i].Index };
            program[at + 1] = new() { Code = BpfJeqK, Jf = (byte)(length - at - 3), K = args[i].Value };
        }
        program[length - 2] = new() { Code = BpfRetK, K = SeccompRetErrno | errno };
        program[length - 1] = new() { Code = BpfRetK, K = SeccompRetAllow };

        var fprog = new SockFprog { Len = (ushort)length, Filter = program };
        if (prctl(PrSetNoNewPrivs, 1, 0, 0, 0) != 0 || prctl(PrSetSeccomp, SeccompModeFilter, (nuint)(&fprog), 0, 0) != 0)
        {
            throw new InvalidOperationException($"no seccomp filter: prctl failed with errno {Marshal.GetLastPInvokeError()}");
        }
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SockFilter
    {
        public ushort Code;
        public byte Jt;
        public byte Jf;
        public uint K;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct SockFprog
    {
        public ushort Len;
        public SockFilter* Filter;
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int prctl(int option, nuint arg2, nuint arg3, nuint arg4, nuint arg5);
}
