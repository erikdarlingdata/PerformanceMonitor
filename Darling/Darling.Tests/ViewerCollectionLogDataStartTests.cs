/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.RepoFile;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's two Collection Log surfaces say where their data starts (#4966): the Collection Health tab's grid (the
/// toolbar's range, a read that keeps the newest <see cref="ViewerDataService.CollectionLogRowCap"/> runs) and the per-collector
/// drill window (the trailing week, a read with no cap). Both key on the log's COVERAGE: the later of the server's first collection
/// and the log's retention edge, never a collector's first run, so a collector that ran late in a covered week says nothing and a
/// quiet start (the log covered the range, the first run came late) says nothing. A read that returned its full cap names its oldest
/// returned run, with no slack. A range of 90 minutes or less makes no probe call. These are the pins that need no store; the
/// store-backed cases are <see cref="ViewerCollectionLogDataStartLiveTests"/>.
/// </summary>
/* The banner's time text reads the process-wide display mode and server clock, which the helper sets and restores; one shared
   collection serializes it with every other class that flips the viewer's time statics. */
[Collection("viewer-time-statics")]
public sealed class ViewerCollectionLogDataStartTests
{
    private static readonly DateTime RangeStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    /* A store nothing listens on: a probe that starts a query against it fails, one that does not returns at once. */
    private const string UnreachableStore = "Host=127.0.0.1;Port=1;Username=nobody;Database=nothing;Timeout=3;Pooling=false";

    private static DateTime At(int days, int hours = 0) => RangeStart.AddDays(days).AddHours(hours);

    // ── The cap: one number for the read's LIMIT and the tab's banner ──

    // ── The tab: the probe beside the read inside the declared width, released before the banner awaits it ──

    // ── The drill: one read-and-note call, its banner in its XAML, one start for the read and the probe ──

    // ── What the banner shows (the product's own decision, on a real control) ──

    /* The log's coverage starts 3 days into the range (a server added then): the notice names it, in the display zone, to the second. */
    [Fact]
    public void ARangeThatStartsBeforeTheFirstCollection_NamesTheFirstCollection_ToTheSecond()
    {
        var shown = DataStartBannerReadout.For(
            Task.FromResult<DateTime?>(At(3)), RangeStart, [At(3), At(3, 1)], ViewerDataService.CollectionLogRowCap,
            mode: TimeDisplayMode.ServerTime, serverOffsetMinutes: 330);

        Assert.Equal(DataStartBannerReadout.Since(At(3), TimeDisplayMode.ServerTime, 330), shown);
        Assert.Contains("2026-09-04 05:30:00", shown, StringComparison.Ordinal);
    }

    /* A quiet start: the log covered the range (coverage 20 days before it), and the first run came 5 hours in. No note. */
    [Fact]
    public void AQuietStart_RaisesNoNote()
    {
        Assert.Null(DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(-20)), RangeStart, [At(0, 5), At(2)], ViewerDataService.CollectionLogRowCap));
    }

    /* A full page names its oldest returned run, with no slack: one second after the range's start is a cut, the start itself is not. */
    [Fact]
    public void AFullPage_NamesItsOldestRun_WithNoSlack_AgainstTheRangeStart()
    {
        var cap = ViewerDataService.CollectionLogRowCap;
        var coveredStore = Task.FromResult<DateTime?>(At(-20));

        var oneSecondAfter = Enumerable.Range(0, cap).Select(i => (DateTime?)RangeStart.AddSeconds(1).AddMinutes(i)).ToList();
        Assert.Equal(DataStartBannerReadout.Since(RangeStart.AddSeconds(1)), DataStartBannerReadout.For(coveredStore, RangeStart, oneSecondAfter, cap));

        var atTheStart = Enumerable.Range(0, cap).Select(i => (DateTime?)RangeStart.AddMinutes(i)).ToList();
        Assert.Null(DataStartBannerReadout.For(coveredStore, RangeStart, atTheStart, cap));
    }

    /* One run under the cap is not a cut: the coverage rule applies, and a covered range says nothing. */
    [Fact]
    public void APageOneRunUnderTheCap_KeepsTheCoverageRule()
    {
        var cap = ViewerDataService.CollectionLogRowCap;
        var coveredStore = Task.FromResult<DateTime?>(At(-20));

        var underTheCap = Enumerable.Range(0, cap - 1).Select(i => (DateTime?)At(0, 5).AddMinutes(i)).ToList();
        Assert.Null(DataStartBannerReadout.For(coveredStore, RangeStart, underTheCap, cap));

        var full = Enumerable.Range(0, cap).Select(i => (DateTime?)At(0, 5).AddMinutes(i)).ToList();
        Assert.Equal(DataStartBannerReadout.Since(At(0, 5)), DataStartBannerReadout.For(coveredStore, RangeStart, full, cap));
    }

    // ── A window no longer than the slack starts no probe ──

    /* The probe returns at once on a range of an hour or up to the 90-minute slack, with no query against a store nothing listens on;
       one minute over the slack starts the query, which fails there. */
    [Theory]
    [InlineData(60)]
    [InlineData(90)]
    public async Task ARangeNoLongerThanTheSlack_MakesNoProbeCall(int minutes)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(UnreachableStore);

        Assert.Null(await viewer.GetCollectionLogDataStartAsync(1, RangeStart, RangeStart.AddMinutes(minutes), ct));
    }

    [Fact]
    public async Task ARangeOneMinuteOverTheSlack_StartsTheProbe_AgainstNoStore()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(UnreachableStore);

        await Assert.ThrowsAnyAsync<Exception>(() => viewer.GetCollectionLogDataStartAsync(1, RangeStart, RangeStart.AddMinutes(91), ct));
    }

    /* A page under the cap in a one-hour range: the probe answered nothing (it made no call), so the note falls to the earliest run shown,
       which is inside the slack of the range's start and says nothing. */
    [Fact]
    public void AOneHourRange_WithAPageUnderTheCap_ShowsNoNote()
    {
        var runs = new List<DateTime?> { RangeStart.AddMinutes(40), RangeStart.AddMinutes(45), RangeStart.AddMinutes(50) };

        Assert.Null(DataStartBannerReadout.For(Task.FromResult<DateTime?>(null), RangeStart, runs, ViewerDataService.CollectionLogRowCap));
    }
}
