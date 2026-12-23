namespace ioxide;

/// <summary>
/// ioxide - a thread-per-core io_uring runtime for .NET. One ring per core; HTTP, Postgres, and
/// file I/O submit on that ring and resume inline on the reactor thread. See the repo README and
/// website for the full picture.
/// </summary>
public static class IoxideRuntime
{
    /// <summary>
    /// The version of the NuGet package this assembly shipped in.
    /// </summary>
    /// <remarks>
    /// Generated from the Version property in ioxide.csproj by the GenerateVersionSource target
    /// there, not written here. Generated rather than read off the assembly at run time:
    /// reflecting over assembly attributes is what Native AOT trims, and a const survives trimming.
    /// </remarks>
    public const string Version = IoxideVersion.Value;

    // Wiring:
    //   var reactor = new Reactor(id, config);               // implements IRingHost
    //   reactor.TcpHandle  = HandleConnection;
    //   reactor.OnStart = r => PgPool.Start(r, pgOptions);   // clients open on the reactor thread
    //   reactor.Run();
}
