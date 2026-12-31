using System;
using System.Globalization;
using System.IO;
using System.Threading;

namespace Darling.Tests.Standin;

/// <summary>
/// #8847: the process Darling.Tests copies under another file name and starts when a test needs a live process or a
/// command that fails. <c>sleep &lt;seconds&gt;</c> waits that long and exits 0. Any other arguments exit 1 at once,
/// which is how it serves as a pg_ctl that must fail, unless "&lt;this file&gt;.replies" scripts an answer.
/// </summary>
internal static class Program
{
    private static int Main(string[] args)
    {
        if (args.Length == 2
            && string.Equals(args[0], "sleep", StringComparison.Ordinal)
            && int.TryParse(args[1], NumberStyles.None, CultureInfo.InvariantCulture, out var seconds))
        {
            Thread.Sleep(TimeSpan.FromSeconds(seconds));
            return 0;
        }

        /* #11691: the arguments of every command it fails are appended to "<this file>.args", one line per call, so a
           test can say which pg_ctl commands were run. Best effort: a failure to write never changes the exit code. */
        try
        {
            var path = Environment.ProcessPath;
            if (path is not null)
            {
                File.AppendAllText(path + ".args", string.Join(' ', args) + Environment.NewLine);
            }
        }
        catch (IOException)
        {
        }
        catch (UnauthorizedAccessException)
        {
        }

        if (ScriptedReply(string.Join(' ', args)) is { } reply)
        {
            Console.Out.WriteLine(reply.Output);
            return reply.ExitCode;
        }

        Console.Error.WriteLine("Darling.Tests.Standin: only 'sleep <seconds>' is understood.");
        return 1;
    }

    /// <summary>
    /// One reply per line: <c>start of the arguments|times|exit code|output</c>. The first line that matches and still has
    /// times left answers. The times used are counted from the ".args" record, which already holds this call.
    /// </summary>
    private static (int ExitCode, string Output)? ScriptedReply(string arguments)
    {
        var script = Environment.ProcessPath + ".replies";
        if (!File.Exists(script))
        {
            return null;
        }

        var calls = File.ReadAllLines(Environment.ProcessPath + ".args");
        var earlier = 0;
        foreach (var line in File.ReadAllLines(script))
        {
            var parts = line.Split('|');
            if (!arguments.StartsWith(parts[0], StringComparison.Ordinal))
            {
                continue;
            }

            var made = 0;
            foreach (var call in calls)
            {
                made += call.StartsWith(parts[0], StringComparison.Ordinal) ? 1 : 0;
            }

            earlier += int.Parse(parts[1], CultureInfo.InvariantCulture);
            if (made <= earlier)
            {
                return (int.Parse(parts[2], CultureInfo.InvariantCulture), parts[3]);
            }
        }

        return null;
    }
}
