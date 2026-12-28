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
/// The Window picker on the FinOps Optimization, High Impact and Database Resources tabs, run from the shipped
/// page scripts under Node (<c>finops-window-picker-harness.mjs</c>): the first build reads 24 hours, a pick re-reads
/// with the chosen hours, a rebuild for the same server (the 60 s poll) keeps the pick, and another server starts at
/// 24 hours again. Node is skipped when it is not installed.
/// </summary>
public sealed class FinOpsWindowPickerBehaviourTests
{
    private static readonly Lazy<JsonElement> Harness = new(RunHarness);

    private static JsonElement Run() => Harness.Value;

    private static JsonElement RunHarness()
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "finops-window-picker-harness.mjs"));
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
                Assert.Fail("the window-picker harness did not finish in 20 s");
            }

            Assert.True(proc.ExitCode == 0, "the window-picker harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Hours(JsonElement step) => step.GetProperty("hours").EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Theory]
    [InlineData("optimization")]
    [InlineData("high-impact")]
    [InlineData("database-resources")]
    public void ThePickKeepsAcrossARebuildForTheSameServerAndResetsForAnother(string tab)
    {
        var t = Run().GetProperty(tab);

        var first = t.GetProperty("first");
        Assert.Equal(new[] { "24" }, Hours(first));
        // #5562 R5: the shared picker in its Compact, rolling-only form. Every FinOps read is hours back from now, so it offers
        // no calendar period and no start-and-end boxes, nothing under an hour, and no length past the read's 7 day reach.
        Assert.Equal("Past hour,Past 4 hours,Past day,Past 2 days,Past week", string.Join(",", first.GetProperty("options").EnumerateArray().Select(e => e.GetString())));
        Assert.Equal("Quick ranges,Type a length", string.Join(",", first.GetProperty("shape").GetProperty("headings").EnumerateArray().Select(e => e.GetString())));
        Assert.Equal(0, first.GetProperty("shape").GetProperty("dateBoxes").GetInt32());
        var refused = first.GetProperty("refused");
        Assert.Equal("This page reads at least 1h back from now.", refused.GetProperty("subHour").GetString());
        Assert.Equal("This page reads a length back from now, so pick a rolling length such as 24h or 7d.", refused.GetProperty("calendar").GetString());
        Assert.Equal("This page reads whole hours back from now, such as 6h or 3d.", refused.GetProperty("fractional").GetString());
        Assert.Equal("This page's reads reach at most 7 days back.", refused.GetProperty("tooLong").GetString());

        // A pick reads again with the chosen hours.
        var picked = t.GetProperty("picked");
        Assert.Equal(new[] { "24", "4" }, Hours(picked));
        Assert.Equal("Past 4 hours", picked.GetProperty("select").GetString());

        // The poll rebuilds the tab: same server, same window, one read with it.
        var rebuilt = t.GetProperty("rebuilt");
        Assert.Equal(new[] { "4" }, Hours(rebuilt));
        Assert.Equal("Past 4 hours", rebuilt.GetProperty("select").GetString());

        // Another server starts at the default.
        var other = t.GetProperty("other");
        Assert.Equal(new[] { "24" }, Hours(other));
        Assert.Equal("Past day", other.GetProperty("select").GetString());
    }

    [Fact]
    public void TheExpensiveQueriesNoticeSaysTheKeptTextWindowWhenTheServiceCutTheAskedOne()
    {
        var notice = Run().GetProperty("expensiveNotice");
        var cut = notice.GetProperty("cut").GetString()!;
        Assert.Contains("showing the last 3 days; query text and plans are not retained beyond that", cut);
        Assert.DoesNotContain("last 168 hours", cut);

        var uncut = notice.GetProperty("uncut").GetString()!;
        Assert.Contains("last 24 hours, from ", uncut);
        Assert.DoesNotContain("not retained", uncut);
    }

    [Fact]
    public void TheHighImpactDatabaseCellNamesTheBusiestDatabaseAndCountsTheOthersWhenTheFiguresSpanSeveral()
    {
        var c = Run().GetProperty("highImpactDatabases");
        var text = c.GetProperty("text").GetString()!;
        Assert.Contains("Zeta + 2 more", text);
        Assert.DoesNotContain("Solo + ", text);
        Assert.DoesNotContain("Old + ", text);
        /* #13906: only the row with no stored text says so, with its hash. */
        Assert.Contains("not stored (0xCC)", text);
        Assert.DoesNotContain("not stored (0xAA)", text);
        /* Copy and the column filter read that cell as empty. */
        Assert.Equal(1, c.GetProperty("noted").GetInt32());
        Assert.Equal("", c.GetProperty("notedReads").GetString());
        var titles = c.GetProperty("titles").EnumerateArray().Select(t => t.GetString()!).ToList();
        Assert.Contains(titles, t => t.Contains("summed across 3 databases", StringComparison.Ordinal));
        Assert.Single(titles, t => t.Contains("summed across", StringComparison.Ordinal));
        /* #13971: every name is cut to its column, and its tooltip holds the whole of it. */
        var names = c.GetProperty("names").EnumerateArray().ToList();
        Assert.Equal(3, names.Count);
        Assert.All(names, n => Assert.Contains(n.GetProperty("text").GetString()!, n.GetProperty("title").GetString() ?? "", StringComparison.Ordinal));
    }

    [Fact]
    public void TheIndexAnalysisCollectedTimeIsSetOnlyForANameOneDatabaseOwns_AndTheCompareIsCaseSensitive()
    {
        var c = Run().GetProperty("indexCollected");
        var text = c.GetProperty("text").GetString()!;
        // The roll-up grid comes first and now prints its own Collected cell next to each Database (#7701), so Shared's two times are in the
        // page text legitimately. Only the recommendations grid, which starts at its Action header, borrows a roll-up time by name.
        var marker = "ActionResult KindRuleDatabaseCollected";
        var at = text.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(at >= 0, "the recommendations grid header was not found in: " + text);
        var rec = text[(at + marker.Length)..];

        // Two ids share "Shared": neither roll-up time is borrowed. "Solo" and "solo" differ by case: each gets its own.
        Assert.DoesNotContain(c.GetProperty("shared1").GetString()!, rec);
        Assert.DoesNotContain(c.GetProperty("shared2").GetString()!, rec);
        Assert.Contains(c.GetProperty("solo").GetString()!, rec);
        Assert.Contains(c.GetProperty("lower").GetString()!, rec);
    }
}
