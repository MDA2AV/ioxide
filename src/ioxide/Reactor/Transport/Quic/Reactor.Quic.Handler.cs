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
            await QuicHandle!(conn);
        }
        catch (Exception e)
        {
            Console.Error.WriteLine($"[r{_id}] IOX-QUIC-001 quic handler faulted: {e.GetBaseException().Message}");
        }
        finally
        {
            // On whatever thread the task ended, unlike TCP's: a QUIC connection object has one life, so a late
            // release has no next one to reach, and the last release only returns pooled buffers once neither
            // owner is left to queue or read them. Posted instead, a handler that ends after its reactor stopped
            // would never be released.
            conn.ReleaseHandlerRef();
        }
    }
}
