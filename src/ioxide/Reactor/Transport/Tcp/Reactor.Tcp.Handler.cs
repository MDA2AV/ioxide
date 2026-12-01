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
            await TcpHandle(this, conn);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[r{_id}] connection handler faulted: {e}");
        }
        finally
        {
            ReleaseHandlerRef(conn);
        }
    }

    // On the connection's reactor thread. A handler that ended on another thread had its last await resume
    // there: the release is posted to the reactor serving the connection, behind what the handler posted to
    // it before it ended (a pipe's MarkClosed, say). Made from this thread instead, it could recycle the
    // connection first, and what was posted would reach the connection's next life.
    private static void ReleaseHandlerRef(TcpConnection conn)
    {
        if (conn.Reactor.OnReactorThread)
        {
            conn.ReleaseHandlerRef();
        }
        else
        {
            conn.RingHost.ScheduleOnReactor(static c => ((TcpConnection)c!).ReleaseHandlerRef(), conn);
        }
    }
}
