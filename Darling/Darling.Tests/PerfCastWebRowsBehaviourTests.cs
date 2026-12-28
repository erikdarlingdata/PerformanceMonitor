using System;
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
        /* #13751: the page draws the findings note once beside listed findings (with none, the limits rows say it). */
        Assert.Equal(new[] { 1, 0 }, root.GetProperty("drawn").EnumerateArray().Select(n => n.GetInt32()).ToArray());
        /* #13875: the page names the first time spills are known from when that is later than the lookback start. */
        int NamesTheTime(string section) => root.GetProperty("spillReach").GetProperty(section).EnumerateArray()
            .Count(t => t.GetString()!.Contains("2026-12-24 09:12 UTC", StringComparison.Ordinal));
        Assert.Equal((1, 1, 0), (NamesTheTime("listed"), NamesTheTime("nothing"), NamesTheTime("whole")));
        Assert.DoesNotContain(root.GetProperty("spillReach").GetProperty("whole").EnumerateArray(), t => t.GetString()!.Contains("Spills", StringComparison.Ordinal));
    }
}
