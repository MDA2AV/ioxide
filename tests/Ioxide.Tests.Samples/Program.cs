namespace Ioxide.Tests;

/// <summary>
/// The Playground samples, each started from its build as a process of its own and driven by a scripted client: what it
/// answers, and how each connection ends. The kTLS cases need the kernel's tls module (sudo modprobe tls) and skip without
/// it; the Postgres and Redis samples need the sidecars the Pg and Redis suites use (IOXIDE_PG_*, IOXIDE_REDIS_*) and skip
/// where none answers.
/// </summary>
internal static class Program
{
    private static int Main()
    {
        var runner = new Runner();
        Console.WriteLine($"kTLS {(Sidecars.KtlsAvailable() ? "available" : "absent - sudo modprobe tls")}\n");

        SampleRunnerTests.Register(runner);
        TcpSampleTests.Register(runner);
        TlsSampleTests.Register(runner);
        Http2SampleTests.Register(runner);
        Http3SampleTests.Register(runner);
        ClientSampleTests.Register(runner);
        DocsExampleTests.Register(runner);

        // Last: a sample added without a test here would go unrun again.
        runner.Test("playground: every sample is started by a test here, or skipped with a reason", () =>
        {
            string[] uncovered = Sample.Uncovered();
            Assert.True(uncovered.Length == 0, $"no test started {string.Join(", ", uncovered)}");
        });

        return runner.Summary();
    }
}
