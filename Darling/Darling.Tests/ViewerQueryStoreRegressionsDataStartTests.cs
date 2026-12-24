/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's Query Store Regressions grid says where its data starts (#4966). The read compares a RECENT window (the
/// toolbar's range) with a BASELINE of the 7 days before it, so the notice keys on the earlier window: a server added two days ago
/// covers a one-day range whole but has one day of baseline instead of seven, and a notice keyed on the range alone would say
/// nothing. The grid ranks its top 50 by added duration, not by time, so the cap rule does not apply.
/// </summary>
/* The banner's time text reads the process-wide display mode, which these tests set (restored in Dispose); one shared
   collection serializes it with every other class that flips the viewer's time statics. */
[Collection("viewer-time-statics")]
public sealed class ViewerQueryStoreRegressionsDataStartTests : IDisposable
{
    private readonly TimeDisplayMode _savedMode = ViewerTimeHelper.CurrentDisplayMode;

    public void Dispose() => ViewerTimeHelper.CurrentDisplayMode = _savedMode;

    private static readonly DateTime RangeStart = new(2026, 9, 10, 0, 0, 0, DateTimeKind.Utc);



    // ── The earlier window and the probe ──

    [Fact]
    public void TheBaselineStart_IsSevenDaysBeforeTheWindow()
    {
        Assert.Equal(7, ViewerDataService.BaselineLookbackDays);
        Assert.Equal(RangeStart.AddDays(-7), ViewerDataService.QueryStoreRegressionsBaselineStart(RangeStart));
    }

    /* The top 50 are ranked by added duration, not by time, so the rows say nothing about how far back the comparison reached and
       the cap rule (newest-first rows) does not apply. A re-ranking by time would have to wire the rule. */
    // ── The tab: the probe beside the read, the banner keyed on the baseline window ──

    /* #6654 review: the grid has no envelope, so the dropped databases it left out reach the user through this text. */
    [Fact]
    public void TheLeftOutBanner_NamesTheDatabases_InTheWordsOfDatabasesLeftOut()
    {
        Assert.Null(ViewerServerTab.DatabasesLeftOutBannerText(null));
        Assert.Null(ViewerServerTab.DatabasesLeftOutBannerText(Array.Empty<string>()));
        Assert.Null(ViewerServerTab.DatabasesLeftOutBannerText(new[] { " ", "" }));

        var one = ViewerServerTab.DatabasesLeftOutBannerText(new[] { "Gone" })!;
        Assert.StartsWith("Left out of this grid: Gone. ", one, StringComparison.Ordinal);
        Assert.Contains("no longer lists it", one, StringComparison.Ordinal);
        Assert.DoesNotContain("in all", one, StringComparison.Ordinal);

        var two = ViewerServerTab.DatabasesLeftOutBannerText(new[] { "b", "a", "b" })!;
        Assert.StartsWith("Left out of this grid: a, b. ", two, StringComparison.Ordinal);
        Assert.Contains("no longer lists them", two, StringComparison.Ordinal);

        var many = ViewerServerTab.DatabasesLeftOutBannerText(Enumerable.Range(0, 25).Select(i => "db" + i.ToString("00", System.Globalization.CultureInfo.InvariantCulture)).ToArray())!;
        Assert.Contains("(25 in all; the first 20 are listed)", many, StringComparison.Ordinal);
        Assert.Contains("db19", many, StringComparison.Ordinal);
        Assert.DoesNotContain("db20", many, StringComparison.Ordinal);
    }

    // ── What the banner shows ──

    /* The banner the tab's own step (ShowQueryStoreRegressionsDataStartAsync) raises for the probe's answer on the range that starts at
       RangeStart, read off the control; null when it is hidden. Seeded visible, so a no-op cannot pass as a hidden banner. */
    private static string? BannerFor(DateTime? coverageStartUtc) =>
        ReadBanner(banner =>
        {
            /* The two steps the tab runs, in its order (#6750). */
            var probe = Task.FromResult(coverageStartUtc);
            ViewerServerTab.ShowQueryStoreRegressionsDataStartAsync(banner, probe, RangeStart, RangeStart.AddDays(3)).GetAwaiter().GetResult();
            ViewerServerTab.AddQueryStoreRegressionsEmptyBaselineNote(banner, probe, RangeStart, RangeStart.AddDays(3));
        });

    /* The same answer compared with the RANGE's start, which is the keying the step moves off: the premise of the first case below. */
    private static string? BannerComparedWithTheRangeStart(DateTime? coverageStartUtc) =>
        ReadBanner(banner => ViewerServerTab.UpdateTruncationBanner(banner, coverageStartUtc, RangeStart));

    private static string? ReadBanner(Action<TextBlock> raise)
    {
        string? text = null;
        StaTestThread.Run(() =>
        {
            ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;
            var banner = new TextBlock { Visibility = Visibility.Visible, Text = "stale" };

            raise(banner);

            text = banner.Visibility == Visibility.Visible ? banner.Text : null;
        });
        return text;
    }

    /* A server added two days before the range starts: the recent window is covered whole, but the baseline holds 5 of its 7
       days. The notice names where the data starts; keyed on the range alone it would say nothing. */
    [Fact]
    public void ABaselineThatStartsInsideItsWindow_RaisesTheNotice_ThoughTheRecentWindowIsCovered()
    {
        var coverage = RangeStart.AddDays(-2);

        Assert.Equal("Showing since 2026-09-08 00:00:00", BannerFor(coverage));
        Assert.Null(BannerComparedWithTheRangeStart(coverage));
    }

    /* Coverage inside the recent window: the baseline is empty and the grid shows nothing, and the notice says since when. */
    [Fact]
    public void CoverageThatStartsInsideTheRecentWindow_RaisesTheNotice()
    {
        Assert.Equal("Showing since 2026-09-11 00:00:00" + ViewerServerTab.QueryStoreRegressionsEmptyBaselineSuffix, BannerFor(RangeStart.AddDays(1)));
        /* The range's own start is the edge: the baseline ends there, so it is empty at the start itself (#6750). */
        Assert.EndsWith(ViewerServerTab.QueryStoreRegressionsEmptyBaselineSuffix, BannerFor(RangeStart)!, StringComparison.Ordinal);
        /* A store that starts inside the baseline holds part of it, and the banner does not call it empty. */
        Assert.DoesNotContain("baseline is empty", BannerFor(RangeStart.AddDays(-2))!, StringComparison.Ordinal);
    }

    /* #13021: data that starts at or after the range's end is not "since" anything the range shows. */
    [Fact]
    public void DataThatStartsAfterTheRange_SaysSo_WithNoBaselineNote()
    {
        var first = BannerFor(RangeStart.AddDays(3));
        Assert.Contains("starts 2026-09-13 00:00:00", first);
        Assert.DoesNotContain("baseline", first);
        var second = BannerFor(RangeStart.AddDays(5));
        Assert.Contains("starts 2026-09-15 00:00:00", second);
        Assert.DoesNotContain("baseline", second);
    }

    /* A quiet start: the store covered the whole baseline (coverage 20 days before the range). No notice. */
    [Fact]
    public void AQuietStart_RaisesNoNotice()
    {
        Assert.Null(BannerFor(RangeStart.AddDays(-20)));
        /* A probe with no answer names nothing. */
        Assert.Null(BannerFor(null));
    }

    /* A probe that throws costs this banner and nothing else: the step answers a hidden banner (seeded visible) instead of throwing. */
    [Fact]
    public void AProbeThatThrows_HidesTheBanner_InsteadOfThrowing()
    {
        var text = ReadBanner(banner => ViewerServerTab.ShowQueryStoreRegressionsDataStartAsync(
            banner, Task.FromException<DateTime?>(new InvalidOperationException("the store went away")), RangeStart, RangeStart.AddDays(3)).GetAwaiter().GetResult());

        Assert.Null(text);
    }

    /* WPF objects require STA; same shape as ViewerLongQueriesDataStartTests. */
}
