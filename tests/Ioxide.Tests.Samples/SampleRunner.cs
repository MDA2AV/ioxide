namespace Ioxide.Tests;

/// <summary>
/// The runner's Test for a test that starts samples: their output goes with its failure. The runner kills them as the test
/// ends, not this body: one the runner calls hung runs on, and would kill the next test's.
/// </summary>
internal static class SampleRunner
{
    public static void Sample(this Runner runner, string name, Action body, int timeoutMs = 120_000) => runner.Test(name, () =>
    {
        try
        {
            body();
        }
        catch (Exception e) when (e is not SkipException && Ioxide.Tests.Sample.Outputs() is { Length: > 0 } outputs)
        {
            throw new Exception(e.Message + outputs, e);
        }
    }, timeoutMs: timeoutMs);

    /// <summary>Skips a test of a sample that needs the kernel's tls module where it isn't loaded.</summary>
    public static void NeedsKtls(string sample)
    {
        if (!Sidecars.KtlsAvailable())
        {
            Ioxide.Tests.Sample.Skip(sample, "needs the kernel's tls module (sudo modprobe tls)");
        }
    }
}
