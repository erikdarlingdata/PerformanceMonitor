/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's server tab says where the data starts on the two surfaces that read the 7-day tables over
/// the tab's range: Active Queries (query_snapshots) and Blocking's Current Waits (waiting_tasks). A 30-day custom
/// range used to draw 7 days on both with nothing to say so. Each asks the shared probe
/// (<see cref="PerformanceMonitor.Darling.Storage.DataWindowFloor"/>) where the server's coverage starts for the
/// range (the later of its first collection and the table's retention edge, moved earlier by a row in the range,
/// so a quiet start is not a cut) and shows the Queries tab's "Showing since" banner when that is after the
/// range's start. The Queries tab's three raw-table grids (Top Queries, Top Procedures, Query Store) ask their own
/// window-floor probe the same way, and every one of these probes is awaited through the same catch, so a probe that
/// throws costs its banner and nothing after it.
/// </summary>
/* The banner's time text reads the process-wide display mode, which the culture pin sets (restored in Dispose); one
   shared collection serializes it with every other class that flips the viewer's time statics. */
[Collection("viewer-time-statics")]
public sealed class ViewerDataStartBannerTests : IDisposable
{
    private readonly TimeDisplayMode _savedMode = ViewerTimeHelper.CurrentDisplayMode;

    public void Dispose() => ViewerTimeHelper.CurrentDisplayMode = _savedMode;

    private static readonly DateTime RangeStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    /* A probe that throws costs the surface its banner and nothing else: the helper answers null instead of throwing (the
       load goes on to the slicer), the banner drawn from that answer is hidden (seeded visible, so a no-op cannot pass),
       and the failure is logged with the surface and the cause. */
    [Fact]
    public void AProbeThatThrows_HidesTheBanner_IsLogged_AndLetsTheLoadGoOn()
    {
        StaTestThread.Run(() =>
        {
            var banner = new TextBlock { Visibility = Visibility.Visible, Text = "Showing since 2026-09-04 00:00:00" };
            var logged = new List<(string Source, string Message)>();
            var probe = Task.FromException<DateTime?>(new InvalidOperationException("the store went away"));

            var floor = ViewerServerTab.DataStartOrNullAsync(probe, "Active Queries", (source, message) => logged.Add((source, message)))
                .GetAwaiter().GetResult();
            ViewerServerTab.UpdateTruncationBanner(banner, floor, RangeStart);

            Assert.Null(floor);
            Assert.Equal(Visibility.Collapsed, banner.Visibility);
            var line = Assert.Single(logged);
            Assert.Equal("ViewerServerTab", line.Source);
            Assert.Contains("Active Queries", line.Message, StringComparison.Ordinal);
            Assert.Contains("the store went away", line.Message, StringComparison.Ordinal);
        });
    }

    [Fact]
    public void AProbeThatAnswers_PassesTheAnswerOn_AndLogsNothing()
    {
        StaTestThread.Run(() =>
        {
            var banner = new TextBlock();
            var logged = new List<(string Source, string Message)>();
            var answer = RangeStart.AddDays(3);

            var floor = ViewerServerTab.DataStartOrNullAsync(Task.FromResult<DateTime?>(answer), "Current Waits", (source, message) => logged.Add((source, message)))
                .GetAwaiter().GetResult();
            ViewerServerTab.UpdateTruncationBanner(banner, floor, RangeStart);

            Assert.Equal(answer, floor);
            Assert.Empty(logged);
            Assert.Equal(Visibility.Visible, banner.Visibility);
        });
    }

    /* The banner names its instants on the invariant culture whatever the machine's: under a Thai default (Buddhist
       calendar, 2026 prints as 2569) or a Finnish one (a "." time separator) it still reads Gregorian "yyyy-MM-dd HH:mm:ss",
       as Lite's banner and the web's notice do. Every branch of the shared banner is read. */
    [Theory]
    [InlineData("th-TH")]
    [InlineData("fi-FI")]
    public void TheBanner_NamesItsInstants_OnTheInvariantCulture(string cultureName)
    {
        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            StaTestThread.Run(() =>
            {
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(cultureName);
                /* The premise: this culture's own formatting does not give the invariant text, so the pin is not vacuous. */
                Assert.NotEqual("2026-09-04 00:00:00", RangeStart.AddDays(3).ToString("yyyy-MM-dd HH:mm:ss"));

                var banner = new TextBlock();

                ViewerServerTab.UpdateTruncationBanner(banner, RangeStart.AddDays(3), RangeStart);
                Assert.Equal("Showing since 2026-09-04 00:00:00", banner.Text);

                /* The seconds are the instant's own, not a rounded minute. */
                ViewerServerTab.UpdateTruncationBanner(banner, RangeStart.AddDays(3).AddSeconds(42), RangeStart);
                Assert.Equal("Showing since 2026-09-04 00:00:42", banner.Text);

                ViewerServerTab.UpdateTruncationBanner(banner, null, RangeStart, " (hourly)");
                Assert.Equal("Showing 2026-09-01 00:00:00 (hourly)", banner.Text);

                var wideStart = RangeStart.AddDays(1);
                var plan = new QueryStoreIntervalWide.WideReadPlan(
                    true, RangeStart.AddDays(4), wideStart, wideStart, QueryStoreIntervalWide.WideStartBound.FilledSince);
                ViewerServerTab.UpdateTruncationBanner(banner, RangeStart.AddDays(4), RangeStart, widePlan: plan);
                Assert.StartsWith("Showing since 2026-09-02 00:00:00", banner.Text, StringComparison.Ordinal);
                Assert.Contains(" · slicer since 2026-09-05 00:00:00", banner.Text, StringComparison.Ordinal);
            });
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
        }
    }

    /* WPF objects require STA; same shape as RawWindowFloorViewerPortTests. */
}
