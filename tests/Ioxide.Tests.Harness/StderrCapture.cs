namespace Ioxide.Tests;

/// <summary>
/// Everything written to stderr while it is held, from any thread, which is where ioxide writes what it logs; the original
/// is back once it is disposed.
/// </summary>
public sealed class StderrCapture : IDisposable
{
    private readonly TextWriter _original = Console.Error;
    private readonly StringWriter _captured = new();

    public StderrCapture() => Console.SetError(TextWriter.Synchronized(_captured));

    public string Text => _captured.ToString();

    public void Dispose() => Console.SetError(_original);
}
