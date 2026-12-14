/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #4231, the second slice: the WPF Queries tab's three raw-table grids (Top Queries, Top Procedures, Query
/// Store) and the web viewer's twin panels disclose a truncated window the same way <c>get_query_store_top</c>
/// does over MCP (#2364) — through the shared <see cref="PerformanceMonitor.Darling.Storage.RawWindowFloor"/>
/// probe, never a hand-copied <c>SELECT MIN(collection_time)</c>, and a "Showing since &lt;effective start&gt;"
/// grid-header banner (desktop) / <c>truncation_note</c> strip (web) when the raw tier does not reach back as
/// far as the window asked for.
/// </summary>
[Collection("gap-cache-serial")]
public sealed class RawWindowFloorViewerPortTests
{
    private static readonly DateTime RequestedStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void UpdateTruncationBanner_ShowsSinceEffectiveStart_WhenTheFloorIsPastTheSlack()
    {
        StaTestThread.Run(() =>
        {
            var banner = new TextBlock();
            var floor = RequestedStart.AddDays(3);

            ViewerServerTab.UpdateTruncationBanner(banner, floor, RequestedStart);

            Assert.Equal(Visibility.Visible, banner.Visibility);
            Assert.StartsWith("Showing since ", banner.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void UpdateTruncationBanner_StaysCollapsed_WhenTheFloorIsInsideTheSlack()
    {
        StaTestThread.Run(() =>
        {
            /* 30 minutes after the requested start — inside DurationTrendRouting.TruncationSlack's 90-minute
               allowance, so a normal cadence-start lag, not a retention cut (the #2364 / #4231 ruling). Seeded
               Visible/non-empty first so a no-op bug (never touching Visibility) cannot pass by accident. */
            var banner = new TextBlock { Visibility = Visibility.Visible, Text = "stale" };
            var floor = RequestedStart.AddMinutes(30);

            ViewerServerTab.UpdateTruncationBanner(banner, floor, RequestedStart);

            Assert.Equal(Visibility.Collapsed, banner.Visibility);
        });
    }

    [Fact]
    public void UpdateTruncationBanner_StaysCollapsed_WhenTheProbeFoundNoFloorAtAll()
    {
        StaTestThread.Run(() =>
        {
            var banner = new TextBlock();

            ViewerServerTab.UpdateTruncationBanner(banner, null, RequestedStart);

            Assert.Equal(Visibility.Collapsed, banner.Visibility);
        });
    }

    private static string ViewerFile(string file) => ReadRepoFile("Darling", "PerformanceMonitor.Darling.Viewer", file);

    [Theory]
    [InlineData("ViewerDataService.QueryStats.cs", "RawWindowFloor.Table.QueryStats")]
    [InlineData("ViewerDataService.ProcedureStats.cs", "RawWindowFloor.Table.ProcedureStats")]
    [InlineData("ViewerDataService.QueryStore.cs", "RawWindowFloor.Table.QueryStoreStats")]
    public void EveryQueriesTabGridRead_RoutesItsFloorThroughTheSharedHelper(string file, string table)
    {
        var source = ViewerFile(file);
        Assert.Contains($"RawWindowFloor.GetAsync(_dataSource, {table},", source, StringComparison.Ordinal);
        /* Never a second, hand-rolled floor query beside the shared probe — the defect #2364 would have
           repeated twice more, and #4231's DarlingDataReader-side pin (RawWindowFloorSharedHelperSourcePinTests)
           makes the same check on the MCP reader. */
        Assert.DoesNotContain("SELECT MIN(collection_time)", source, StringComparison.Ordinal);
    }

    [Fact]
    public void UpdateTruncationBanner_TableServed_NamesTheEffectiveStartAndTheBound_AndTheRawSlicerFloor()
    {
        StaTestThread.Run(() =>
        {
            var wideStart = RequestedStart.AddDays(1);
            var plan = new QueryStoreIntervalWide.WideReadPlan(
                true, RequestedStart.AddDays(4), wideStart, wideStart, QueryStoreIntervalWide.WideStartBound.FilledSince);
            var banner = new TextBlock();

            ViewerServerTab.UpdateTruncationBanner(banner, RequestedStart.AddDays(4), RequestedStart, widePlan: plan);

            Assert.Equal(Visibility.Visible, banner.Visibility);
            Assert.StartsWith("Showing since ", banner.Text, StringComparison.Ordinal);
            Assert.Contains("(interval table complete from then)", banner.Text, StringComparison.Ordinal);
            Assert.Contains(" · slicer since ", banner.Text, StringComparison.Ordinal);

            var purge = plan with { StartBound = QueryStoreIntervalWide.WideStartBound.TablePurgeEdge };
            ViewerServerTab.UpdateTruncationBanner(banner, null, RequestedStart, widePlan: purge);
            Assert.Contains("(interval table keeps 10 days)", banner.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("slicer", banner.Text, StringComparison.Ordinal);

            /* The grid shows the full window but raw (the slicer's tier) is cut: the shortfall is named. */
            var whole = plan with { ReadStart = RequestedStart, StartBound = QueryStoreIntervalWide.WideStartBound.Window };
            ViewerServerTab.UpdateTruncationBanner(banner, RequestedStart.AddDays(4), RequestedStart, widePlan: whole);
            Assert.Equal(Visibility.Visible, banner.Visibility);
            Assert.StartsWith("Slicer since ", banner.Text, StringComparison.Ordinal);
            Assert.EndsWith(" (the grid shows the full window)", banner.Text, StringComparison.Ordinal);

            ViewerServerTab.UpdateTruncationBanner(banner, RequestedStart, RequestedStart, widePlan: whole);
            Assert.Equal(Visibility.Collapsed, banner.Visibility);
        });
    }

    /* #5329: an hourly-served grid starts at this server's first bucket, so "Showing since" names THAT start, and raw's floor (which
       only the slicer and the comparison read) is the slicer's. The hourly tier suffix still follows. */
    [Fact]
    public void UpdateTruncationBanner_HourlyServed_NamesTheGridsStart_AndRawsFloorAsTheSlicers()
    {
        StaTestThread.Run(() =>
        {
            const string Suffix = " - aggregated hourly";
            var banner = new TextBlock();

            /* Hourly keeps more than raw: the grid starts a day in, raw's floor is four days in. */
            ViewerServerTab.UpdateTruncationBanner(banner, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddDays(1)));
            Assert.StartsWith("Showing since ", banner.Text, StringComparison.Ordinal);
            Assert.Contains(" · slicer since ", banner.Text, StringComparison.Ordinal);
            Assert.EndsWith(Suffix, banner.Text, StringComparison.Ordinal);
            var gridOnly = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(gridOnly, null, RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddDays(1)));
            Assert.StartsWith("Showing since ", gridOnly.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("slicer", gridOnly.Text, StringComparison.Ordinal);

            /* A late hourly start after an aligned window start is named even when raw reaches the start. */
            var late = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(late, RequestedStart, RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddHours(5)));
            Assert.StartsWith("Showing since ", late.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("slicer", late.Text, StringComparison.Ordinal);

            /* A start inside the slack is the hour alignment alone: the banner names the window, not a "since". */
            var aligned = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(aligned, null, RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddHours(1)));
            Assert.StartsWith("Showing 2", aligned.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("since", aligned.Text, StringComparison.Ordinal);

            /* No bucket at all (an empty grid) with a cut raw floor: the slicer's shortfall only. */
            var none = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(none, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(null));
            Assert.StartsWith("Slicer since ", none.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("full window", none.Text, StringComparison.Ordinal);

            /* #5329: the usual hourly route (a cut raw floor, a first bucket inside the slack, and an edges note that says the
               grid stops short) must not say "the grid shows the full window": that is the wide plan's claim. */
            const string Edges = " - aggregated hourly. Window edges: the data from a to b is not included";
            var usual = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(usual, RequestedStart.AddDays(4), RequestedStart, Edges,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddHours(1)));
            Assert.DoesNotContain("full window", usual.Text, StringComparison.Ordinal);
            Assert.StartsWith("Showing 2", usual.Text, StringComparison.Ordinal);
            Assert.Contains(" · slicer since ", usual.Text, StringComparison.Ordinal);
            Assert.EndsWith(Edges, usual.Text, StringComparison.Ordinal);

            /* An empty grid (no bucket) names no start for it, and makes no full-window claim, with or without a cut raw floor. */
            var emptyNoSlicer = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(emptyNoSlicer, null, RequestedStart, Edges,
                hourly: new ViewerServerTab.HourlyServed(null));
            Assert.DoesNotContain("full window", emptyNoSlicer.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("Showing", emptyNoSlicer.Text, StringComparison.Ordinal);
            Assert.StartsWith("No rollup bucket in the window", emptyNoSlicer.Text, StringComparison.Ordinal);
        });
    }

    /* #10111: a slicer that reads the rollup the grid reads starts where the grid starts, so raw's floor is not named as its
       start. Each case sits beside the same inputs with a raw slicer, where the banner still names raw's floor. */
    [Fact]
    public void UpdateTruncationBanner_HourlyServed_WithARollupSlicer_DoesNotNameRawsFloorAsTheSlicers()
    {
        StaTestThread.Run(() =>
        {
            const string Suffix = " - aggregated hourly";

            /* The grid starts a day in and raw's floor is four days in: one start, named once. */
            var cut = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(cut, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddDays(1), SlicerReadsRollup: true));
            var cutRawSlicer = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(cutRawSlicer, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddDays(1)));
            Assert.StartsWith("Showing since ", cut.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("slicer", cut.Text, StringComparison.OrdinalIgnoreCase);
            Assert.EndsWith(Suffix, cut.Text, StringComparison.Ordinal);
            Assert.Equal(cut.Text.Replace(Suffix, string.Empty, StringComparison.Ordinal),
                cutRawSlicer.Text[..cutRawSlicer.Text.IndexOf(" · slicer since ", StringComparison.Ordinal)]);

            /* The usual month-wide read: a first bucket inside the slack and raw's floor four days in. The window is named and
               no slicer start is. */
            var usual = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(usual, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddHours(1), SlicerReadsRollup: true));
            var usualRawSlicer = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(usualRawSlicer, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddHours(1)));
            Assert.StartsWith("Showing 2", usual.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("since", usual.Text, StringComparison.OrdinalIgnoreCase);
            Assert.Contains(" · slicer since ", usualRawSlicer.Text, StringComparison.Ordinal);

            /* Raw rows before the grid's first bucket (the partial hour at the window's start): the slicer starts at raw's floor,
               inside the slack here, so nothing more is named. */
            var rawFirst = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(rawFirst, RequestedStart.AddMinutes(20), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(RequestedStart.AddDays(1), SlicerReadsRollup: true));
            Assert.StartsWith("Showing since ", rawFirst.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("slicer", rawFirst.Text, StringComparison.OrdinalIgnoreCase);

            /* No bucket in the window: that slicer shows raw rows only, so raw's floor is its start and is named. */
            var none = new TextBlock();
            ViewerServerTab.UpdateTruncationBanner(none, RequestedStart.AddDays(4), RequestedStart, Suffix,
                hourly: new ViewerServerTab.HourlyServed(null, SlicerReadsRollup: true));
            Assert.StartsWith("Slicer since ", none.Text, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void UpdateTruncationBanner_WideBranch_NamesTheSlicerFloor_WhetherOrNotTheGridWasCut()
    {
        var tab = ViewerFile("ViewerServerTab.Queries.cs");
        var start = tab.IndexOf("if (servedStart is not null || hourlyServed)", StringComparison.Ordinal);
        Assert.True(start >= 0);
        var branch = tab[start..tab.IndexOf("return;", start, StringComparison.Ordinal)];
        Assert.Contains("var slicerTruncated = RawWindowFloor.IsTruncated(floor, requestedStartUtc);", branch, StringComparison.Ordinal);
        Assert.Contains("if (wideTruncated || slicerTruncated || !string.IsNullOrEmpty(tierSuffix))", branch, StringComparison.Ordinal);
        Assert.Contains("Slicer since {slicerSince} (the grid shows the full window)", branch, StringComparison.Ordinal);
        Assert.Contains(" · slicer since {slicerSince}", branch, StringComparison.Ordinal);
        /* The slicer text is never gated on the grid's own truncation. */
        Assert.DoesNotContain("wideTruncated && RawWindowFloor.IsTruncated(floor", branch, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryStoreGrid_BindsThePlansReadStart_AndPassesThePlanToTheBanner()
    {
        var data = ViewerFile("ViewerDataService.QueryStore.cs");
        Assert.Contains("QueryStoreIntervalWide.ResolveReadAsync(", data, StringComparison.Ordinal);
        Assert.Contains("TypedValue = DateTime.SpecifyKind(plan.ReadStart, DateTimeKind.Unspecified)", data, StringComparison.Ordinal);
        Assert.DoesNotContain("clampedStart", data, StringComparison.Ordinal);
        Assert.Contains("GetQueryStoreTopQueriesWithReachAsync(", data, StringComparison.Ordinal);

        var tab = ViewerFile("ViewerServerTab.Queries.cs");
        Assert.Contains("GetQueryStoreTopQueriesWithReachAsync(", tab, StringComparison.Ordinal);
        Assert.Contains("UpdateTruncationBanner(QueryStoreTruncationBanner, await DataStartOrNullAsync(floorTask, \"Query Store\"), startUtc, widePlan: widePlan, slicerPlan: slicerPlan)", tab, StringComparison.Ordinal);
        Assert.Contains("QueryStoreIntervalWide.BannerReason(widePlan!.Value.StartBound)", tab, StringComparison.Ordinal);
        Assert.DoesNotContain("interval table keeps 10 days", tab, StringComparison.Ordinal);
        Assert.Contains(" · slicer since ", tab, StringComparison.Ordinal);
    }

    [Fact]
    public void DurationTrend_StaysOnTheClamp()
    {
        var trends = ViewerFile("ViewerDataService.QueryTrends.cs");
        Assert.Contains("Stays on the clamp (ReadsTableAsync, not ResolveReadAsync)", trends, StringComparison.Ordinal);
    }

    [Fact]
    public void QueriesLoadPath_ReadsEveryGridsFloor_BesideItsRows()
    {
        var source = ViewerFile("ViewerServerTab.Queries.cs");
        Assert.Contains("_dataService.GetQueryStatsWindowFloorAsync(", source, StringComparison.Ordinal);
        Assert.Contains("_dataService.GetProcedureStatsWindowFloorAsync(", source, StringComparison.Ordinal);
        Assert.Contains("_dataService.GetQueryStoreWindowFloorAsync(", source, StringComparison.Ordinal);
    }

    private static string ServerTabsJs => ReadRepoFileLf(
        "Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js");

    private static string ViewTemplatesJs => ReadRepoFileLf(
        "Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "view-templates.js");

    /// <summary>
    /// The web viewer's disclosure goes through panels.js's existing #3278 <c>noteKey</c> opt-in
    /// (<c>loadPanel</c>: a server-authored string at <c>noteKey</c> renders as a notice strip above the
    /// table). Every panel over the three raw-only tools must name <c>"truncation_note"</c> — counted, not
    /// merely <c>Contains</c>-checked, so a panel added later without the key fails here instead of shipping
    /// quiet: the CPU tab's Top Queries + Top Procedures and the Query Store tab's Top Procedures + Query
    /// Store, four table() calls in server-tabs.js, plus the two matching panels in the starter dashboard
    /// template (view-templates.js). <c>topQueriesPanel</c> (the Query Store tab's drill-down composite for
    /// get_top_queries_by_cpu) calls VIZ.table directly rather than through loadPanel, so it renders the note
    /// itself off <c>res.data.truncation_note</c> instead of a <c>noteKey</c> string. The shared read catalog
    /// (read-fields.js) carries the key on exactly four table entries: <c>get_top_queries_by_cpu</c> and
    /// <c>get_top_procedures_by_cpu</c> over the SQL Server raw tiers, <c>get_pg_top_queries</c>, and <c>get_pg_deadlocks</c> (#8553), whose
    /// PostgreSQL reads return the same <c>truncation_note</c> from their window notices.
    /// </summary>
    [Fact]
    public void WebViewer_CarriesTheTruncationNoteKey_OnEveryRawTopPanel()
    {
        Assert.Equal(4, CountOf(ServerTabsJs, "\"truncation_note\""));
        Assert.Contains("res.data.truncation_note", ServerTabsJs, StringComparison.Ordinal);
        Assert.Equal(4, CountOf(ReadRepoFileLf("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "read-fields.js"), "noteKey: \"truncation_note\""));
        Assert.Equal(2, CountOf(ViewTemplatesJs, "...READ_FIELDS.get_top_"));
    }

    private static int CountOf(string haystack, string needle)
    {
        var count = 0;
        var at = 0;
        while ((at = haystack.IndexOf(needle, at, StringComparison.Ordinal)) >= 0)
        {
            count++;
            at += needle.Length;
        }
        return count;
    }
}
