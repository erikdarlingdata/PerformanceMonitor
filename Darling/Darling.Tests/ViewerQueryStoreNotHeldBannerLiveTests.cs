/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using static Darling.Tests.QueryStoreShortOldWindowLiveTests;

namespace Darling.Tests;

/// <summary>
/// #12998: the Query Store grid's banner over a custom range the interval table cannot answer. The plan then starts at or after the
/// range's end, and the banner says the range is no longer held instead of naming that start. Driven through the tab's own load.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test works inside its own ScratchPostgres database. */
[Collection("viewer-time-statics")]
[Trait("Cost", "Slow")]
public sealed class ViewerQueryStoreNotHeldBannerLiveTests
{
    private const string NotHeld = "The store no longer holds this range";

    [Theory]
    [InlineData("slow cadence", 0, false, NotHeld)]
    [InlineData("purge edge", -6, false, NotHeld)]
    [InlineData("coverage began later", -6, false, NotHeld)]
    [InlineData("held", 0, false, null)]
    [InlineData("slow cadence", 0, true, "Slicer: the store no longer holds this range")]
    [InlineData("held", 0, true, null)]
    public async Task ACustomRange_NamesNoStartAtOrAfterItsEnd(string why, int startDay, bool rawServesTheGrid, string? expected)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, cadenceMinutes: why == "slow cadence" ? 61 : null);
        if (why == "purge edge")
        {
            /* The table's oldest interval is ten days back and its coverage older, so the purge set the floor. */
            await WriteAsync(rig, 901, S.AddDays(-4), ct);
            await ExecAsync(rig, "DELETE FROM collect.query_store_interval_wide WHERE server_id = @server_id AND query_id = 900", null, ct);
            await SetCoverageSinceAsync(rig, S.AddDays(-30), ct);
        }

        await DropDaySFromRawAsync(rig, ct);
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var (start, end) = (S.AddDays(startDay), S.AddDays(startDay).AddHours(6));
        var plan = (await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, start, end, literalEndUtc: end, cancellationToken: ct)).Plan;
        Assert.True(plan is { } served && served.ReadStart >= end == (expected is not null), $"the case must set up its plan, but it is {plan}");

        string? shown = null;
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(theme);
            try
            {
                var tab = new ViewerServerTab(viewer, new DarlingServer(ServerId, "qs-not-held", "qs-not-held", true, null)) { FirstOpenSlowThresholdMs = int.MaxValue };
                tab.SetToolbarWindowUtc(start, end);
                if (rawServesTheGrid)
                {
                    tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
                    {
                        QueryStoreGrid = (_, _) => Task.FromResult((new List<ViewerQueryStoreRow>(), (QueryStoreIntervalWide.WideReadPlan?)null)),
                    };
                }

                var window = new Window { Content = tab, Width = 1600, Height = 900 };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 5;
                    var queries = ((TabControl)tab.FindName("InnerTabs")).Items.OfType<TabItem>().ToList().FindIndex(t => Equals(t.Header, "Queries"));
                    await tab.LoadInnerTabAsync(queries, new ViewerLoadTimer(int.MaxValue));
                    var banner = tab.QueryStoreTruncationBanner;
                    shown = banner.Visibility == Visibility.Visible ? banner.Text : null;
                }
                finally
                {
                    window.Close();
                }
            }
            finally
            {
                app.Resources.MergedDictionaries.Remove(theme);
            }
        });

        Assert.Equal(expected, shown);
    }
}
