using System;
using System.Globalization;
using System.IO;
using System.Threading;

namespace Darling.Tests.Standin;

/// <summary>
/// #8847: the process Darling.Tests copies under another file name and starts when a test needs a live process or a
/// command that fails. <c>sleep &lt;seconds&gt;</c> waits that long and exits 0. Any other arguments exit 1 at once,
/// which is how it serves as a pg_ctl that must fail.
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

        Console.Error.WriteLine("Darling.Tests.Standin: only 'sleep <seconds>' is understood.");
        return 1;
    }
}
