using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11715: a first-call pass the step timeout cancels still leaves its report, for the tools that finished, with the count of tools it
/// planned. A pass that ran to the end says it was not partial.
/// </summary>
public sealed class LiteFirstCallBudgetReportTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void Report_OfAPass_SaysHowManyOfHowManyToolsRanAndWhetherItWasCut(bool partial)
    {
        var folder = Path.Combine(Path.GetTempPath(), "pm-firstcall-report-" + Guid.NewGuid().ToString("N")[..8]);
        try
        {
            var rows = new List<LiteFirstCallBudgetHarness.Row>
            {
                new("get_a", 120, "ok", 10, null, null, WallMs: 4000, CopyMs: 300),
                new("get_b", 3000, "ok", 10, null, null, WallMs: 6000, CopyMs: 300),
            };
            LiteFirstCallBudgetHarness.WriteReport(rows, [], planned: 5, partial, folder);

            using var json = JsonDocument.Parse(File.ReadAllText(Path.Combine(folder, "first-call-budget.json")));
            Assert.Equal(partial, json.RootElement.GetProperty("partial").GetBoolean());
            Assert.Equal(5, json.RootElement.GetProperty("planned").GetInt32());
            Assert.Equal(2, json.RootElement.GetProperty("tools").GetInt32());
            Assert.Equal(partial, File.ReadLines(Path.Combine(folder, "first-call-budget.md")).First().Contains("2 of 5", StringComparison.Ordinal));
        }
        finally
        {
            if (Directory.Exists(folder)) Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>#11715: a tool is a miss only when it is over the bar on its first call and on its one re-time, and a tool under the bar is never re-timed.</summary>
    [Fact]
    public async System.Threading.Tasks.Task Retime_AToolThatMissedOnceAndPassed_IsNotAMiss_AndAToolThatMissedTwiceIs()
    {
        var folder = Path.Combine(Path.GetTempPath(), "pm-firstcall-retime-" + Guid.NewGuid().ToString("N")[..8]);
        try
        {
            var rows = new List<LiteFirstCallBudgetHarness.Row>
            {
                new("get_spike", 3000, "ok", 10, null, null),
                new("get_slow", 2800, "ok", 10, null, null),
                new("get_fast", 90, "ok", 10, null, null),
            };
            var asked = new List<string>();
            var retimed = await LiteFirstCallBudgetHarness.RetimeMissesAsync(rows, r =>
            {
                asked.Add(r.Tool);
                return System.Threading.Tasks.Task.FromResult(r with { Ms = r.Tool == "get_spike" ? 400 : 2600 });
            });

            Assert.Equal(["get_spike", "get_slow"], asked);
            Assert.Equal(new[] { false, true, false }, retimed.Select(LiteFirstCallBudgetHarness.IsMiss).ToArray());
            LiteFirstCallBudgetHarness.WriteReport(retimed, [], planned: 3, partial: false, folder);

            using var json = JsonDocument.Parse(File.ReadAllText(Path.Combine(folder, "first-call-budget.json")));
            Assert.Equal(1, json.RootElement.GetProperty("misses").GetInt32());
            var spike = json.RootElement.GetProperty("rows").EnumerateArray().Single(r => r.GetProperty("Tool").GetString() == "get_spike");
            Assert.Equal(3000, spike.GetProperty("Ms").GetDouble());
            Assert.Equal(400, spike.GetProperty("Retry").GetProperty("Ms").GetDouble());
        }
        finally
        {
            if (Directory.Exists(folder)) Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>#11875: a re-time that crashed is no second timing. It stays a miss, the report says why, and the pass's crashed check names it.</summary>
    [Fact]
    public async System.Threading.Tasks.Task Retime_ThatCrashed_IsAMiss_IsNamedInTheReport_AndFailsTheCrashedCheck()
    {
        var folder = Path.Combine(Path.GetTempPath(), "pm-firstcall-retime-crash-" + Guid.NewGuid().ToString("N")[..8]);
        try
        {
            var rows = new List<LiteFirstCallBudgetHarness.Row> { new("get_slow", 3000, "ok", 10, null, null), new("get_fast", 90, "ok", 10, null, null) };
            var retimed = await LiteFirstCallBudgetHarness.RetimeMissesAsync(rows, r =>
                System.Threading.Tasks.Task.FromResult(new LiteFirstCallBudgetHarness.Row(r.Tool, 0, "crashed", 0, "InvalidOperationException: re-time boom", null)));

            var slow = retimed.Single(r => r.Tool == "get_slow");
            Assert.Equal("crashed", slow.Retry!.Status);
            Assert.True(LiteFirstCallBudgetHarness.IsMiss(slow));
            Assert.Null(retimed.Single(r => r.Tool == "get_fast").Retry);

            var crashed = LiteFirstCallBudgetHarness.CrashedRows(retimed);
            Assert.Single(crashed);
            Assert.Contains("get_slow", crashed[0], StringComparison.Ordinal);
            Assert.Empty(LiteFirstCallBudgetHarness.CrashedRows(rows));

            LiteFirstCallBudgetHarness.WriteReport(retimed, [], planned: 2, partial: false, folder);
            Assert.Contains("re-time boom", File.ReadAllText(Path.Combine(folder, "first-call-budget.md")), StringComparison.Ordinal);
        }
        finally
        {
            if (Directory.Exists(folder)) Directory.Delete(folder, recursive: true);
        }
    }

    /// <summary>
    /// #11875: the re-time starts from nothing. The first run leaves the servers.json its host saved in the config folder, and a second host over that
    /// folder is refused when it adds the same server, so the paths of the next run of a tool are cleared first.
    /// </summary>
    [Fact]
    public void PrepareRunPaths_AfterAFirstRunOfTheSameTool_ClearsWhatItLeftBehind()
    {
        var root = Path.Combine(Path.GetTempPath(), "pm-firstcall-paths-" + Guid.NewGuid().ToString("N")[..8]);
        try
        {
            Directory.CreateDirectory(root);
            var first = LiteFirstCallBudgetHarness.PrepareRunPaths(root, "get_x");
            File.WriteAllText(Path.Combine(first.ConfigDir, "servers.json"), "[]");
            File.WriteAllText(first.ResultFile, "{}");

            var second = LiteFirstCallBudgetHarness.PrepareRunPaths(root, "get_x");

            Assert.True(Directory.Exists(second.ConfigDir));
            Assert.Empty(Directory.GetFileSystemEntries(second.ConfigDir));
            Assert.False(File.Exists(second.ResultFile));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }
}
