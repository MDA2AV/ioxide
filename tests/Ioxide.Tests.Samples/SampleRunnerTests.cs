namespace Ioxide.Tests;

/// <summary>The suite's own guarantee: no sample outlives the test that started it, a test called hung included.</summary>
internal static class SampleRunnerTests
{
    public static void Register(Runner runner)
    {
        runner.Sample("samples: a test called hung has its samples killed then, and its body, ending later, kills none of the next test's", () =>
        {
            var inner = new Runner();
            using var release = new ManualResetEventSlim();
            Thread? hung = null;
            int leaked = 0;

            TextWriter console = Console.Out;
            Console.SetOut(TextWriter.Null);   // the hung test's FAIL is this test's doing
            try
            {
                inner.Sample("hung", () =>
                {
                    leaked = Sample.Start("Tcp/Raw", ("PLAYGROUND_PORT", Sample.FreePort().ToString())).Pid;
                    hung = Thread.CurrentThread;
                    release.Wait();
                }, timeoutMs: 2_000);
            }
            finally
            {
                Console.SetOut(console);
            }
            bool leakedRuns = Directory.Exists($"/proc/{leaked}");

            int port = Sample.FreePort();
            int mine = Sample.Start("Tcp/Raw", ("PLAYGROUND_PORT", port.ToString())).ListeningTcp(port).Pid;
            release.Set();
            hung!.Join();   // its body is over, and what runs on its way out
            bool mineRuns = Directory.Exists($"/proc/{mine}");

            Assert.True(leaked != 0 && !leakedRuns && mineRuns,
                $"the hung test's sample {(leakedRuns ? "still runs" : "is gone")}, and this test's {(mineRuns ? "runs" : "was killed as the hung test's body ended")}");
        });
    }
}
