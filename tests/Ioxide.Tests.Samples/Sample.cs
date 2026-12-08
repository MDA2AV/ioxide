using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;

namespace Ioxide.Tests;

/// <summary>
/// A Playground sample, started from its build as a process of its own and configured through the PLAYGROUND_* variables
/// its Env.Override lines read. Killed by its pid when the test that started it ends, whether it passed or not.
/// </summary>
internal sealed class Sample : IDisposable
{
    private static readonly Lock RunningLock = new();
    private static readonly List<Sample> Running = [];
    private static readonly HashSet<string> Covered = [];   // started, or skipped with a reason

    private readonly Process _process;
    private readonly StringBuilder _output = new();
    private readonly Lock _outputLock = new();

    static Sample()
    {
        AppDomain.CurrentDomain.ProcessExit += (_, _) => StopAll();
    }

    private Sample(string name, Process process)
    {
        Name = name;
        _process = process;
    }

    /// <summary>The sample's folder under Playground, as "Tls/Sni".</summary>
    public string Name { get; }

    public int Pid => _process.Id;

    /// <summary>What the sample wrote, stdout and stderr, in the order it came.</summary>
    public string Output
    {
        get
        {
            lock (_outputLock)
            {
                return _output.ToString();
            }
        }
    }

    // tests/Ioxide.Tests.Samples/bin/<configuration>/<tfm>/: the samples were built beside it, in the same configuration.
    private static readonly DirectoryInfo BuildDirectory = new(AppContext.BaseDirectory.TrimEnd('/'));

    private static string RepoRoot => BuildDirectory.Parent!.Parent!.Parent!.Parent!.Parent!.FullName;

    // The muxer of the runtime this suite runs on: a sample's apphost would look for a runtime of its own.
    private static readonly string DotnetHost = FindDotnet();

    private static string FindDotnet()
    {
        string root = Path.GetFullPath(Path.Combine(RuntimeEnvironment.GetRuntimeDirectory(), "..", "..", ".."));
        string muxer = Path.Combine(root, "dotnet");
        return File.Exists(muxer) ? muxer : "dotnet";
    }

    /// <summary>
    /// Starts the sample with the given variables, on two reactors unless they say otherwise. Anything PLAYGROUND_* the
    /// suite itself was started with is left out, so a sample runs on its own literals and these alone.
    /// </summary>
    public static Sample Start(string name, params (string Name, string Value)[] env)
    {
        string dll = Path.Combine(RepoRoot, "Playground", name, "bin", BuildDirectory.Parent!.Name, BuildDirectory.Name,
            $"Playground.{name.Replace('/', '.')}.dll");
        if (!File.Exists(dll))
        {
            throw new Exception($"{name} isn't built at {dll}: building tests/Ioxide.Tests.Samples builds every sample");
        }

        var info = new ProcessStartInfo(DotnetHost)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        info.ArgumentList.Add(dll);
        foreach (string key in info.Environment.Keys.Where(k => k.StartsWith("PLAYGROUND_", StringComparison.Ordinal)).ToList())
        {
            info.Environment.Remove(key);
        }
        info.Environment["PLAYGROUND_REACTORS"] = "2";
        foreach ((string key, string value) in env)
        {
            info.Environment[key] = value;
        }

        var process = new Process { StartInfo = info };
        var sample = new Sample(name, process);
        process.OutputDataReceived += (_, e) => sample.Append(e.Data);
        process.ErrorDataReceived += (_, e) => sample.Append(e.Data);

        lock (RunningLock)
        {
            process.Start();
            Running.Add(sample);
            Covered.Add(name);
        }

        TestServer.Own(sample);   // the runner kills it as the test ends, one it calls hung included
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();
        return sample;
    }

    /// <summary>Starts the sample on a TCP port of its own, PLAYGROUND_PORT, and gives the port once it listens.</summary>
    public static int OnTcp(string name, params (string, string)[] env)
    {
        int port = FreePort();
        Start(name, [("PLAYGROUND_PORT", port.ToString(CultureInfo.InvariantCulture)), .. env]).ListeningTcp(port);
        return port;
    }

    /// <summary>Starts a QUIC sample on a UDP port of its own, PLAYGROUND_QUIC_PORT, and gives the port once it is bound.</summary>
    public static int OnQuic(string name, params (string, string)[] env)
    {
        int port = FreePort();
        Start(name, [("PLAYGROUND_QUIC_PORT", port.ToString(CultureInfo.InvariantCulture)), .. env]).BoundUdp(port);
        return port;
    }

    private void Append(string? line)
    {
        if (line is null)
        {
            return;
        }
        lock (_outputLock)
        {
            _output.AppendLine(line);
        }
    }

    /// <summary>Waits for a TCP listener per reactor on the port, read from /proc rather than probed with a connection.</summary>
    public Sample ListeningTcp(int port, int listeners = 2)
    {
        WaitFor(() => Sockets("tcp", port, listen: true) >= listeners, $"{listeners} listeners on tcp :{port}");
        return this;
    }

    /// <summary>Waits for a UDP socket per reactor on the port.</summary>
    public Sample BoundUdp(int port, int sockets = 2)
    {
        WaitFor(() => Sockets("udp", port, listen: false) >= sockets, $"{sockets} sockets on udp :{port}");
        return this;
    }

    /// <summary>Waits until the sample has written <paramref name="fragment"/>.</summary>
    public Sample Wrote(string fragment, int timeoutMs = 30_000)
    {
        WaitFor(() => Output.Contains(fragment, StringComparison.Ordinal), $"\"{fragment}\" in its output", timeoutMs);
        return this;
    }

    private void WaitFor(Func<bool> done, string what, int timeoutMs = 30_000)
    {
        if (!SpinWait.SpinUntil(() => done() || _process.HasExited, timeoutMs) || !done())
        {
            string state = _process.HasExited ? $"it exited with {_process.ExitCode}" : $"not within {timeoutMs} ms";
            throw new Exception($"{Name}: no {what}, {state}. It wrote:\n{Tail(Output)}");
        }
    }

    /// <summary>Waits for the sample to end by itself, and fails with its output if it doesn't.</summary>
    public int Exits(int timeoutMs)
    {
        if (!_process.WaitForExit(timeoutMs))
        {
            throw new Exception($"{Name} is still running {timeoutMs} ms on. It wrote:\n{Tail(Output)}");
        }
        _process.WaitForExit();   // the output's end, read by its own threads
        return _process.ExitCode;
    }

    [DllImport("libc", SetLastError = true)]
    private static extern int kill(int pid, int signal);

    /// <summary>Sends the sample a signal: SIGHUP 1, SIGTERM 15.</summary>
    public void Signal(int signal)
    {
        if (kill(Pid, signal) != 0)
        {
            throw new Exception($"kill({Pid}, {signal}) failed: errno {Marshal.GetLastPInvokeError()}");
        }
    }

    public void Dispose()
    {
        lock (RunningLock)
        {
            if (!Running.Remove(this))
            {
                return;   // killed already
            }
        }
        try
        {
            _process.Kill(entireProcessTree: true);
        }
        catch (InvalidOperationException)
        {
            // it has exited already
        }
        _process.WaitForExit(10_000);
        _process.Dispose();
    }

    /// <summary>Skips the test, which can't run the sample here, saying why.</summary>
    public static void Skip(string name, string reason)
    {
        lock (RunningLock)
        {
            Covered.Add(name);
        }
        throw new SkipException(reason);
    }

    /// <summary>The samples under Playground no test has started or skipped so far.</summary>
    public static string[] Uncovered()
    {
        string playground = Path.Combine(RepoRoot, "Playground");
        string[] all = [.. Directory.GetFiles(playground, "*.csproj", SearchOption.AllDirectories)
            .Select(project => Path.GetRelativePath(playground, Path.GetDirectoryName(project)!))
            .Where(name => name.Contains('/'))];   // Shared is the samples' library
        lock (RunningLock)
        {
            return [.. all.Where(name => !Covered.Contains(name)).Order()];
        }
    }

    /// <summary>The sample of that name this test started last.</summary>
    public static Sample Find(string name)
    {
        lock (RunningLock)
        {
            return Running.LastOrDefault(s => s.Name == name) ?? throw new Exception($"{name} isn't running");
        }
    }

    /// <summary>Kills every sample still running: what a test that failed or hung left behind.</summary>
    public static void StopAll()
    {
        Sample[] left;
        lock (RunningLock)
        {
            left = [.. Running];
        }
        foreach (Sample sample in left)
        {
            sample.Dispose();
        }
    }

    /// <summary>What every running sample wrote last, for a failure's message.</summary>
    public static string Outputs()
    {
        Sample[] running;
        lock (RunningLock)
        {
            running = [.. Running];
        }
        return string.Concat(running.Select(s => $"\n  --- {s.Name} wrote:\n{Tail(s.Output)}"));
    }

    private static string Tail(string output)
    {
        string[] lines = output.TrimEnd().Split('\n');
        return string.Join('\n', lines.TakeLast(12).Select(l => "    " + l.TrimEnd('\r')));
    }

    // Sockets bound to the local port in this network namespace, from /proc/net/<protocol>{,6}; with listen, only those
    // in LISTEN (state 0A).
    private static int Sockets(string protocol, int port, bool listen)
    {
        string hexPort = port.ToString("X4", CultureInfo.InvariantCulture);
        int count = 0;
        foreach (string file in new[] { $"/proc/net/{protocol}", $"/proc/net/{protocol}6" })
        {
            if (!File.Exists(file))
            {
                continue;
            }
            foreach (string line in File.ReadLines(file).Skip(1))
            {
                string[] fields = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                if (fields.Length > 3 && fields[1].EndsWith(":" + hexPort, StringComparison.Ordinal) && (!listen || fields[3] == "0A"))
                {
                    count++;
                }
            }
        }
        return count;
    }

    /// <summary>
    /// A port nothing in this namespace holds, TCP or UDP, from the harness's window for this process.
    /// </summary>
    public static int FreePort() => TestServer.NextPort();

    /// <summary>
    /// For a sample whose port is a literal no knob reaches: waits for it to be free, as an earlier test's listener can
    /// outlive its process for a moment, and skips the test when something else holds it.
    /// </summary>
    public static void RequireFree(int port, string sample)
    {
        if (!SpinWait.SpinUntil(() => IsFree(port), 5_000))
        {
            Skip(sample, $"port {port}, which {sample} can't be told to move off, is held by another process");
        }
    }

    // No listener and no UDP socket: an earlier test's connections still in TIME_WAIT don't stop a listener.
    private static bool IsFree(int port) => Sockets("tcp", port, listen: true) == 0 && Sockets("udp", port, listen: false) == 0;
}
