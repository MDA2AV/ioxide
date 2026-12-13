namespace ioxide;

/// <summary>
/// The one thread that tells a reactor its pass has outlived its slice (<see cref="ServerConfig.PassSliceMs"/>), so that
/// the reactor reads a flag between two completions instead of the clock. Every millisecond it reads the clock once and
/// looks at each reactor watched: one whose pass began a slice or more ago is flagged. It runs while a reactor with a
/// slice runs, and ends with the last of them.
/// </summary>
/// <remarks>
/// The reactor pays one load of a field it alone writes otherwise, after each completion of a pass but its last; the
/// thread pays a wake a millisecond, about 1.5 us. Reading the clock after every completion instead cost the reactor
/// 2 to 3 ns each. The slice is then as late as this thread's wake, about a millisecond more.
/// </remarks>
internal static class PassWatch
{
    private static readonly Lock Gate = new();
    private static Reactor[] _watched = [];
    private static Thread? _thread;

    internal static void Watch(Reactor reactor)
    {
        lock (Gate)
        {
            _watched = [.. _watched, reactor];
            if (_thread is null)
            {
                _thread = new Thread(Run) { IsBackground = true, Name = "ioxide pass watch" };
                _thread.Start();
            }
        }
    }

    internal static void Unwatch(Reactor reactor)
    {
        lock (Gate)
        {
            _watched = Array.FindAll(_watched, r => !ReferenceEquals(r, reactor));
        }
    }

    private static void Run()
    {
        while (true)
        {
            Thread.Sleep(1);
            Reactor[] watched = Volatile.Read(ref _watched);
            if (watched.Length == 0)
            {
                lock (Gate)
                {
                    if (_watched.Length == 0)
                    {
                        _thread = null;   // a reactor that starts from here on starts a new one
                        return;
                    }
                }
                continue;
            }

            long now = Native.MonotonicMs;
            foreach (Reactor reactor in watched)
            {
                reactor.WatchPass(now);
            }
        }
    }
}
