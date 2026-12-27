using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>The web PerfCast page's limits rows and hour paging, run from the shipped script under Node (#12805). Skipped when Node is
/// not installed.</summary>
public sealed class PerfCastWebRowsBehaviourTests
{
    private static JsonElement Run()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "perfcast-rows-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the PerfCast rows harness did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the PerfCast rows harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    [Fact]
    public void TheLimitRowsSayWhatTheViewerSays_AndTheHoursPageOn()
    {
        var root = Run();
        var rows = root.GetProperty("rows").EnumerateArray().Select(r => string.Join(" | ", r.EnumerateArray().Select(c => c.GetString()))).ToArray();
        Assert.Equal(
            new[]
            {
                "9,999.98 MB | 10,000 MB | not reached",
                "12 logical CPUs at 2x queries | 16 logical CPUs | not reached, untested",
                "not in the limit's unit | 8 cores | no data",
                "socket size not known | 8 logical CPUs | no data",
                "5 MB | 10 MB | not checked",
                "not measured | not known | no data",
                "20 logical CPUs | 16 logical CPUs | reached today, a current problem",
            },
            rows);
        Assert.Equal(new[] { 0, 1, 2 }, root.GetProperty("hours").EnumerateArray().Select(h => h.GetInt32()).ToArray());
        Assert.False(root.GetProperty("cut").GetBoolean());
        /* #13751: the note that counts the findings the answer left off is drawn, only beside listed findings. */
        Assert.Equal(new[] { "1 of 2 findings is listed.", null, null }, root.GetProperty("notes").EnumerateArray().Select(n => n.GetString()).ToArray());
    }
}
