namespace ioxide;

// This part is intentionally NOT unsafe: it awaits the connection handler, and await isn't allowed
// in an unsafe context. The rest of the reactor (pointer-heavy ring work) stays unsafe.
public sealed partial class Reactor
{
    // Invoke the per-connection handler, observing faults so a thrown handler doesn't silently
    // vanish (the reactor starts it fire-and-forget from the accept path). Runs once per connection,
    // and releases the handler's ref when the handler's task ends, returned or thrown: the one release
    // of that ref there is, so a handler never makes it.
    private async Task RunHandlerAsync(TcpConnection conn)
    {
        try
        {
            await TcpHandle(conn);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[r{_id}] IOX-TCP-002 connection handler faulted: {e}");
        }
        finally
        {
            ReleaseHandlerRef(conn);
        }
    }

    // On the connection's reactor thread, behind whatever waits in its post queue. A handler that ended
    // there with nothing waiting is released at once. Otherwise - its last await resumed on another thread,
    // or it left posts for its connection, as a pipe's MarkClosed or ShutdownWrite - the release is posted
    // to the reactor serving the connection, behind them. Made first, it could recycle the connection, and
    // what was posted would reach its next life, or shut down a descriptor number a new socket has taken.
    private static void ReleaseHandlerRef(TcpConnection conn)
    {
        Reactor reactor = conn.Reactor;
        if (reactor.OnReactorThread && reactor._postQ.IsEmpty)
        {
            // As a posted release's throw would be (DrainPostQ): a half-done recycle is the reactor's to report.
            try
            {
                conn.ReleaseHandlerRef();
            }
            catch (Exception e)
            {
                Console.Error.WriteLine($"[r{reactor._id}] IOX-TCP-003 releasing a connection threw: {e}");
            }
        }
        else
        {
            conn.RingHost.ScheduleOnReactor(static c => ((TcpConnection)c!).ReleaseHandlerRef(), conn);
        }
    }
}
