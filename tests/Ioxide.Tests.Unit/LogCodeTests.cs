using System.Text.RegularExpressions;

namespace Ioxide.Tests;

/// <summary>
/// What ioxide's managed code writes to stderr carries a code, IOX-AREA-NNN, that docs/learn/architecture.html lists, so
/// a line in a log can be looked up there. Read out of the repo, as <see cref="VersionTests"/> reads the version.
/// </summary>
internal static class LogCodeTests
{
    private static readonly Regex Code = new(@"IOX-[A-Z0-9]+-[0-9]{3}");

    public static void Register(Runner runner)
    {
        // A line added without a code can't be looked up.
        runner.Test("log codes: every Console.Error line under src/ carries an IOX code", () =>
        {
            string[] uncoded = ErrorLines().Where(line => !Code.IsMatch(line.Statement)).Select(line => line.Where).ToArray();
            Assert.True(uncoded.Length == 0, $"no code on: {string.Join(", ", uncoded)}");
        });

        // A code the table lacks can't be looked up either, and one only the table has is about a line that went.
        runner.Test("log codes: the table in docs/learn/architecture.html lists exactly the codes src/ writes", () =>
        {
            string written = Codes(ErrorLines().Select(line => line.Statement));
            string listed = Codes([File.ReadAllText(Path.Combine(Root(), "docs", "learn", "architecture.html"))]);
            Assert.Equal(written, listed);
        });
    }

    private static string Codes(IEnumerable<string> texts)
        => string.Join(" ", texts.SelectMany(text => Code.Matches(text).Select(match => match.Value)).Distinct().Order(StringComparer.Ordinal));

    // Each Console.Error.WriteLine statement in src/, to its closing ");", and where it starts.
    private static IEnumerable<(string Where, string Statement)> ErrorLines()
    {
        string src = Path.Combine(Root(), "src");
        foreach (string file in Directory.EnumerateFiles(src, "*.cs", SearchOption.AllDirectories))
        {
            if (file.Contains("/bin/", StringComparison.Ordinal) || file.Contains("/obj/", StringComparison.Ordinal))
            {
                continue;
            }

            string text = File.ReadAllText(file);
            for (int at = text.IndexOf("Console.Error.", StringComparison.Ordinal); at >= 0;
                 at = text.IndexOf("Console.Error.", at + 1, StringComparison.Ordinal))
            {
                int end = text.IndexOf(");", at, StringComparison.Ordinal);
                int line = text.AsSpan(0, at).Count('\n') + 1;
                yield return ($"{Path.GetRelativePath(src, file)}:{line}", end < 0 ? text[at..] : text[at..end]);
            }
        }
    }

    private static string Root()
    {
        for (DirectoryInfo? at = new(AppContext.BaseDirectory); at is not null; at = at.Parent)
        {
            if (File.Exists(Path.Combine(at.FullName, "ioxide.slnx")))
            {
                return at.FullName;
            }
        }

        throw new Exception($"no ioxide.slnx above {AppContext.BaseDirectory} - this test reads src/ and docs/ out of the repo");
    }
}
