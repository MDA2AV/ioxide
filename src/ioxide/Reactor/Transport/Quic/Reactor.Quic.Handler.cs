namespace ioxide;

// This part is intentionally NOT unsafe: it awaits the connection handler, and await isn't allowed
// in an unsafe context (mirror of the TCP handler part).
public sealed partial class Reactor
{
    // Invoke the per-connection QUIC handler, observing faults so a thrown handler doesn't silently
    // vanish (the transport starts it fire-and-forget from the adopt path). Runs once per connection,
    // and releases the handler's ref when the handler's task ends, returned or thrown: the one release
    // of that ref there is, so a handler never makes it.
    private async Task RunQuicHandlerAsync(QuicConnection conn)
    {
        try
        {
            await QuicHandle!(this, conn);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[r{_id}] quic handler faulted: {e.GetBaseException().Message}");
        }
        finally
        {
            // On the reactor thread, as the transport's own release is: posted there by a handler whose
            // last await resumed elsewhere.
            if (OnReactorThread)
            {
                conn.ReleaseHandlerRef();
            }
            else
            {
                ScheduleOnReactor(static c => ((QuicConnection)c!).ReleaseHandlerRef(), conn);
            }
        }
    }
}
