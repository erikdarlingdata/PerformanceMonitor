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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's Job History tab says where its data starts (#4966). Job history is an event surface: the read windows on the
/// run's own time, and a server's first collection copies the history msdb already holds, so a run can sit long before the coverage
/// the probe found. The note names the earlier of the coverage start and the earliest run shown. The read keeps the newest 2,000 runs,
/// so a full page names its oldest run, whatever the store covers. These tests pin the tab's wiring and run its banner step on the
/// real control; <c>ViewerJobHistoryDataStartLiveTests</c> runs the same step against a store.
/// </summary>
/* The banner's time text reads the process-wide display mode, which these tests set (restored in Dispose); one shared
   collection serializes it with every other class that flips the viewer's time statics. */
[Collection("viewer-time-statics")]
public sealed class ViewerJobHistoryDataStartTests : IDisposable
{
    private readonly TimeDisplayMode _savedMode = ViewerTimeHelper.CurrentDisplayMode;

    public void Dispose() => ViewerTimeHelper.CurrentDisplayMode = _savedMode;

    private static readonly DateTime RangeStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    /* A store that closes every connection: a probe that starts a query against it fails, one that does not returns at once. */
    private static readonly string UnreachableStore = FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false";

    private static DateTime? At(int days, int hours = 0) => RangeStart.AddDays(days).AddHours(hours);

    // ── The cap and the probe ──

    // ── A window no longer than the slack starts no probe ──

    /* The 90-minute slack belongs to the coverage probe alone: a window no longer than it can never get a coverage note. The server form
       says so itself; the fleet form (the tab's All Servers view) has no such guard, so the tab's probe adds it. */
    [Theory]
    [InlineData(60, true)]
    [InlineData(60, false)]
    [InlineData(90, true)]
    [InlineData(90, false)]
    public async Task AWindowNoLongerThanTheSlack_StartsNoProbe_ForOneServerAndForAllServers_AgainstNoStore(int minutes, bool oneServer)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(UnreachableStore);

        Assert.Null(await viewer.GetJobHistoryDataStartAsync(oneServer ? 1 : null, RangeStart, RangeStart.AddMinutes(minutes), ct));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AWindowOneMinuteOverTheSlack_StartsItsProbe_ForOneServerAndForAllServers_AgainstNoStore(bool oneServer)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(UnreachableStore);

        await Assert.ThrowsAnyAsync<Exception>(() => viewer.GetJobHistoryDataStartAsync(oneServer ? 1 : null, RangeStart, RangeStart.AddMinutes(91), ct));
    }

    // ── The tab: one start for the read and the probe, the note after the rows ──

    // ── What the note says ──

    /* The note raised for the probe's answer and the runs the read returned (their times), read off the control; null when it is
       hidden. Seeded visible, so a no-op cannot pass as a hidden banner. */
    private static string? BannerFor(Task<DateTime?> probe, IEnumerable<DateTime?> runTimes, DateTime? startUtc = null, TimeZoneInfo? zone = null)
    {
        string? text = null;
        StaTestThread.Run(() =>
        {
            ViewerTimeHelper.CurrentDisplayMode = zone is null ? TimeDisplayMode.UTC : TimeDisplayMode.ServerTime;
            var banner = new TextBlock { Visibility = Visibility.Visible, Text = "stale" };
            var read = runTimes.Select(t => new ViewerJobHistoryRow { RunDateTimeUtc = t }).ToList();

            JobHistoryTab.ShowJobHistoryDataStartAsync(banner, probe, startUtc ?? RangeStart, read, zone).GetAwaiter().GetResult();

            text = banner.Visibility == Visibility.Visible ? banner.Text : null;
        });
        return text;
    }

    private static string? BannerFor(DateTime? coverageStartUtc, IEnumerable<DateTime?> runTimes, DateTime? startUtc = null) =>
        BannerFor(Task.FromResult(coverageStartUtc), runTimes, startUtc);

    /* A page of `count` runs a minute apart from `oldest`. */
    private static IEnumerable<DateTime?> Page(DateTime oldest, int count) => Enumerable.Range(0, count).Select(i => (DateTime?)oldest.AddMinutes(i));

    /* The range reaches before the coverage: the collector was added 3 days into it and the first run came after. The note names the
       coverage start. */
    [Fact]
    public void ARangePastTheCoverage_NamesTheCoverageStart()
    {
        Assert.Equal("Showing since 2026-09-04 00:00:00", BannerFor(At(3), [At(3, 6), At(5)]));
    }

    /* #13514: the picked server's zone words the note, not the open tab's clock. */
    [Fact]
    public void TheNote_IsOnTheZoneTheListPasses()
    {
        var zone = TimeZoneInfo.CreateCustomTimeZone("m5", TimeSpan.FromHours(-5), "m5", "m5");

        Assert.Equal("Showing since 2026-09-03 19:00:00", BannerFor(Task.FromResult(At(3)), [At(3, 6), At(5)], zone: zone));
    }

    /* A quiet start: the store covered the whole range, and the first run came 5 hours in. No note. */
    [Fact]
    public void AQuietStart_ShowsNoNote()
    {
        Assert.Null(BannerFor(At(-20), [At(0, 5), At(2)]));
    }

    /* The first collection copied history from before itself: a run stamped a day before the coverage start is the time named. */
    [Fact]
    public void ARunStampedBeforeTheFirstCollection_IsTheTimeNamed()
    {
        Assert.Equal("Showing since 2026-09-02 00:00:00", BannerFor(At(3), [At(1), At(3, 6)]));
    }

    /* History that reaches the range's start gives no note, though the coverage starts days later. */
    [Fact]
    public void HistoryThatReachesTheRangeStart_ShowsNoNote()
    {
        Assert.Null(BannerFor(At(3), [At(0), At(3, 6)]));
    }

    /* A full page of the newest 2,000 runs whose oldest came 3 days into the range names that run, though the store covers the whole
       range (coverage 20 days before it); a page one row short is the whole range and shows none. */
    [Fact]
    public void AFullPage_NamesItsOldestRun_AndAPageOneRowShortDoesNot()
    {
        var oldest = RangeStart.AddDays(3);

        Assert.Equal("Showing since 2026-09-04 00:00:00", BannerFor(At(-20), Page(oldest, JobHistoryTab.RowCap)));
        Assert.Null(BannerFor(At(-20), Page(oldest, JobHistoryTab.RowCap - 1)));
        /* The note comes from the rows, so a probe with no answer does not hide it. */
        Assert.Equal("Showing since 2026-09-04 00:00:00", BannerFor(coverageStartUtc: null, Page(oldest, JobHistoryTab.RowCap)));
    }

    /* A full page names its oldest run with no slack: on a range of an hour, a page whose oldest run came 20 minutes in shows the
       note, and one whose oldest run is at the range's start shows none. The note names its time to the second. */
    [Fact]
    public void AFullPage_HasNoSlack_AndNamesItsTimeToTheSecond()
    {
        var rangeStart = new DateTime(2026, 9, 1, 10, 15, 0, DateTimeKind.Utc);

        Assert.Equal("Showing since 2026-09-01 10:35:42", BannerFor(coverageStartUtc: null, Page(rangeStart.AddMinutes(20).AddSeconds(42), JobHistoryTab.RowCap), rangeStart));
        Assert.Null(BannerFor(coverageStartUtc: null, Page(rangeStart, JobHistoryTab.RowCap), rangeStart));
    }

    /* A probe that throws shows no note, and the step does not throw: the tab binds its rows before it awaits the probe, so the
       grid keeps them. A run with no time cannot name a start. */
    [Fact]
    public void AProbeThatThrows_ShowsNoNote_AndTheStepDoesNotThrow()
    {
        var failed = Task.FromException<DateTime?>(new InvalidOperationException("the store is down"));

        Assert.Null(BannerFor(failed, [At(3, 6), At(5)]));
        Assert.Null(BannerFor(failed, [null, At(5)]));
        Assert.Equal("Showing since 2026-09-04 00:00:00", BannerFor(At(3), [null, At(4)]));
    }
}
