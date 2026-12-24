using ioxide;

namespace Ioxide.Tests;

/// <summary>
/// io_uring disabled for real (#427): a seccomp filter fails io_uring_setup with EPERM, as a container
/// runtime's default profile does, and Ring.Create must say what RingSetupMessageTests says it says.
/// </summary>
internal static class RingSetupSeccompTests
{
    private const uint IoUringSetup = 425;   // on every architecture: it is in the generic syscall table
    private const uint Eperm = 1;

    public static void Register(Runner runner)
    {
        runner.Test("ring setup: a ring a seccomp filter refuses says io_uring is disabled", () =>
        {
            string filtered = OnOwnThread(refuseIoUringSetup: true);

            Assert.True(filtered.Contains("errno 1 "), $"the filter's EPERM was not what failed: {filtered}");
            Assert.True(filtered.Contains("disabled"), $"EPERM was not explained: {filtered}");

            // Control: the refusal was the filter's - a thread without one still gets its ring.
            Assert.Equal("created", OnOwnThread(refuseIoUringSetup: false));
        }, skip: !Seccomp.Available);
    }

    // Ring.Create on a thread of its own: "created", or what it threw.
    private static string OnOwnThread(bool refuseIoUringSetup)
    {
        string outcome = "the thread never ran";
        var thread = new Thread(() =>
        {
            try
            {
                if (refuseIoUringSetup)
                {
                    Seccomp.Refuse(IoUringSetup, IoUringSetup, Eperm);
                }
                Ring.Create(16).Dispose();
                outcome = "created";
            }
            catch (InvalidOperationException e)
            {
                outcome = e.Message;
            }
        }) { IsBackground = true, Name = refuseIoUringSetup ? "seccomp-filtered" : "seccomp-control" };

        thread.Start();
        Assert.True(thread.Join(10_000), $"{thread.Name} did not finish");
        return outcome;
    }
}
