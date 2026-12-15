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
}
