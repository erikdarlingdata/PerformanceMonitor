/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The window select on the FinOps Storage Growth tab, run from the shipped page script under Node
/// (<c>finops-storage-growth-window-harness.mjs</c>): the databases level has no select and reads 24 hours; the objects level
/// has a 7/30/90-day select that reads days x 24 hours (720 by default), a pick re-reads, the pick survives the 60 s rebuild for
/// the same server, and another server starts at 30 days. Node is skipped when it is not installed.
/// </summary>
public sealed class FinOpsStorageGrowthWindowBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "finops-storage-growth-window-harness.mjs"));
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
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the storage growth window harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the storage growth window harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Hours(JsonElement step) => step.GetProperty("reads").EnumerateArray().Select(e => e.GetProperty("hours").GetString()!).ToArray();

    private static string?[] Limits(JsonElement step) => step.GetProperty("reads").EnumerateArray().Select(e => e.GetProperty("limit").GetString()).ToArray();

    [Fact]
    public void TheDatabasesLevelHasNoSelectAndReadsTwentyFourHours()
    {
        var d = Run().GetProperty("databases");
        Assert.Equal(new[] { "24" }, Hours(d));
        Assert.Equal(0, d.GetProperty("selects").GetInt32());
    }

    /// <summary>#13906: growth of a server whose collection stopped is dated on the page.</summary>
    [Fact]
    public void TheDatabasesLevelNamesTheTimeOfAnOldNewestSnapshot()
    {
        var dated = Run().GetProperty("dated");
        var texts = dated.GetProperty("texts").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.Contains("1 database. Growth is counted back from the newest snapshot, collected " + dated.GetProperty("when").GetString() + ".", texts[0], StringComparison.Ordinal);
        Assert.DoesNotContain("newest snapshot", texts[1], StringComparison.Ordinal);
    }

    [Fact]
    public void TheDatabasesLevelAsksForFiveHundredDatabases_AndTheObjectsLevelForTwenty()
    {
        var run = Run();
        // #5238: the databases list is the desktop's every-database grid, so the tab asks for the most the service takes at this level.
        Assert.Equal(new[] { "500" }, Limits(run.GetProperty("databases")));
        Assert.Equal(new[] { "500" }, Limits(run.GetProperty("other")));
        Assert.Equal(new[] { "20" }, Limits(run.GetProperty("objects")));
    }

    [Fact]
    public void TheObjectsLevelDefaultsToThirtyDays_AndEachPickSendsDaysTimes24()
    {
        var run = Run();
        var objects = run.GetProperty("objects");
        Assert.Equal(new[] { "720" }, Hours(objects));
        // #5562 R5: the Compact rolling-only picker, whole days, reach 2160 hours for this view (not the catalog entry's 168).
        Assert.Equal("Past week,Past 30 days,Past 90 days", string.Join(",", objects.GetProperty("options").EnumerateArray().Select(e => e.GetString())));
        var refused = objects.GetProperty("refused");
        Assert.Equal("This page reads whole days back from now, such as 7d or 30d.", refused.GetProperty("hours").GetString());
        Assert.Equal("This page reads a length back from now, so pick a rolling length such as 24h or 7d.", refused.GetProperty("calendar").GetString());
        Assert.Equal("This page's reads reach at most 90 days back.", refused.GetProperty("tooLong").GetString());
        /* Review r1 H1: 1 day would read the server's 30-day default and 2 to 6 days are refused by the read, so neither is offered. */
        Assert.Equal("This page reads at least 7d back from now.", refused.GetProperty("tooShort").GetString());
        Assert.Equal("This page reads at least 7d back from now.", refused.GetProperty("oneDay").GetString());
        Assert.Equal("Past 30 days", objects.GetProperty("value").GetString());

        Assert.Equal(new[] { "2160" }, Hours(run.GetProperty("picked90")));
        Assert.Equal("Past 90 days", run.GetProperty("picked90").GetProperty("value").GetString());
        Assert.Equal(new[] { "168" }, Hours(run.GetProperty("picked7")));
        Assert.Equal("Past week", run.GetProperty("picked7").GetProperty("value").GetString());
    }

    /// <summary>#13954: a list that left tables out says so, a full list does not.</summary>
    [Fact]
    public void TheObjectsLevelSaysTopOfAll_OnlyWhenTheListWasCut()
    {
        var texts = Run().GetProperty("counted").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.Contains("Top 20 of 21 objects by growth over the last 30 days.", texts[0], StringComparison.Ordinal);
        Assert.Contains("20 objects by growth over the last 30 days.", texts[1], StringComparison.Ordinal);
        Assert.DoesNotContain("Top", texts[1], StringComparison.Ordinal);
    }

    /// <summary>#13856: two tables whose names join to one text have two labels in the heatmap.</summary>
    [Fact]
    public void TheHeatmapNamesATableByItsKey()
    {
        var rows = Run().GetProperty("heatmap").EnumerateArray().ToArray();
        Assert.Equal(new[] { "[a.b].c", "a.[b.c]" }, rows.Select(r => r.GetProperty("label").GetString()));
        Assert.All(rows, r => Assert.StartsWith(r.GetProperty("label").GetString() + ", 2026-03-04", r.GetProperty("title").GetString(), StringComparison.Ordinal));
    }

    [Fact]
    public void ThePickSurvivesARebuildForTheSameServer_AndAnotherServerStartsAtThirtyDays()
    {
        var run = Run();
        var rebuilt = run.GetProperty("rebuilt");
        Assert.Equal(new[] { "168" }, Hours(rebuilt));
        Assert.Equal("Past week", rebuilt.GetProperty("value").GetString());

        Assert.Equal(new[] { "24" }, Hours(run.GetProperty("other")));
        var otherObjects = run.GetProperty("otherObjects");
        Assert.Equal(new[] { "720" }, Hours(otherObjects));
        Assert.Equal("Past 30 days", otherObjects.GetProperty("value").GetString());
    }
}
