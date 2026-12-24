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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's three Configuration Changes grids say where their data starts (#4966). Each grid diffs the snapshots one
/// collector writes (<c>server_config</c>, <c>database_config</c>, <c>trace_flags</c>), so a change's own time is a snapshot's
/// capture time and the notice keys on the store's COVERAGE of that table: the later of the server's first collection and the
/// table's retention edge, never the first change. A quiet start (the store covered the range, the first change came late) says
/// nothing. None of the three reads is capped (each reads every snapshot up to the range's end), so none passes a row cap, and a
/// range of 90 minutes or less makes no probe call. The PostgreSQL Overview tab's configuration-changes grid (#6387) has its own
/// probe over <c>pg_server_config</c>, listed in <c>ViewerPostgresDataStartTests.Grids</c>.
/// </summary>
/* The banner's time text reads the process-wide display mode and server clock, which the helper sets and restores; one shared
   collection serializes it with every other class that flips the viewer's time statics. */
[Collection("viewer-time-statics")]
public sealed class ViewerConfigChangesDataStartTests
{
    private static readonly DateTime RangeStart = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc);

    /* A store that closes every connection: a probe that starts a query against it fails, one that does not returns at once. */
    private static readonly string UnreachableStore = FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false";

    private static DateTime At(int days, int hours = 0) => RangeStart.AddDays(days).AddHours(hours);

    /* The three grids: the probe each one starts, the table it asks about, and the SQL its read runs (a view over that table). */
    public static TheoryData<string, string, string> Grids => new()
    {
        { "GetServerConfigChangesDataStartAsync", "server_config", "ServerConfigChangesSnapshotsSql" },
        { "GetDatabaseConfigChangesDataStartAsync", "database_config", "DatabaseConfigChangesSnapshotsSql" },
        { "GetTraceFlagChangesDataStartAsync", "trace_flags", "TraceFlagChangesSnapshotsSql" },
    };

    // ── The probes ──

    /* The web mirror probes the same four tables for the same grids (WebDataStartNote.TableByRead); the viewer shows three of them. */
    [Fact]
    public void TheSourcesTheWebProbes_AreAllReadableByTheSharedFloor()
    {
        foreach (var table in new[] { "server_config", "database_config", "trace_flags", "pg_server_config" })
        {
            Assert.True(DataWindowFloor.Source.TryForCollectorTable(table, out _), $"{table} is not a table the probe can read");
        }
    }

    // ── The tab: the probes beside the reads, one banner per grid from the rows shown, no cap ──

    // ── What the banner shows: the product's own decision, on a real control ──

    /* Rows start inside the range: the server was added 3 days in, and its first change came a quarter of a day later. The notice
       names where the table's coverage starts, in the display zone. */
    [Fact]
    public void ARangeThatStartsBeforeCoverage_NamesTheCoverageStart()
    {
        Assert.Equal(DataStartBannerReadout.Since(At(3)), DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(3)), RangeStart, [At(3, 6), At(5)]));
    }

    /* The notice is written in the viewer's display zone: server time at +05:30 moves the coverage start's text, and only its text.
       The expected text comes from the product's own banner formatter (DataStartBannerReadout.Since), so the format of the time
       (to the minute or to the second) is not asserted here; the substring checks name the zone's shift in either. */
    [Fact]
    public void TheNotice_NamesItsTime_InTheDisplayZone()
    {
        var inServerTime = DataStartBannerReadout.For(
            Task.FromResult<DateTime?>(At(3)), RangeStart, [At(3, 6)], mode: TimeDisplayMode.ServerTime, serverOffsetMinutes: 330);
        var inUtc = DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(3)), RangeStart, [At(3, 6)], mode: TimeDisplayMode.UTC);

        Assert.Equal(DataStartBannerReadout.Since(At(3), TimeDisplayMode.ServerTime, 330), inServerTime);
        Assert.Contains("2026-09-04 05:30", inServerTime, StringComparison.Ordinal);
        Assert.Equal(DataStartBannerReadout.Since(At(3)), inUtc);
        Assert.Contains("2026-09-04 00:00", inUtc, StringComparison.Ordinal);
        Assert.NotEqual(inUtc, inServerTime);
    }

    /* A quiet start: the store covered the whole range (coverage 20 days before it), and the first change came 5 hours in. No notice. */
    [Fact]
    public void AQuietStart_RaisesNoNotice()
    {
        Assert.Null(DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(-20)), RangeStart, [At(0, 5), At(2)]));
    }

    /* None of the reads is capped: a long list of changes whose oldest came late in a covered range is not a cut (a capped read of the
       same rows, with a cap equal to their count, would name its oldest row). */
    [Fact]
    public void ALongList_OfAnUncappedRead_NamesNoOldestRow_WhereTheStoreCoversTheRange()
    {
        var changes = Enumerable.Range(0, 1000).Select(i => (DateTime?)At(0, 5).AddMinutes(i)).ToList();

        Assert.Null(DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(-20)), RangeStart, changes));
        Assert.Equal(DataStartBannerReadout.Since(At(0, 5)), DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(-20)), RangeStart, changes, rowCap: 1000));
    }

    /* An empty grid is the probe's to say: a server added 3 days in has no earlier snapshots, whether or not a change was found. */
    [Fact]
    public void AnEmptyGrid_StillNamesTheCoverageStart()
    {
        Assert.Equal(DataStartBannerReadout.Since(At(3)), DataStartBannerReadout.For(Task.FromResult<DateTime?>(At(3)), RangeStart, []));
        Assert.Null(DataStartBannerReadout.For(Task.FromResult<DateTime?>(null), RangeStart, []));
    }

    // ── A window no longer than the slack starts no probe ──

    /* Every probe of the three grids returns at once on a range of an hour or up to the 90-minute slack, with no query against a store
       nothing listens on; one minute over the slack starts the query, which fails there. */
    [Theory]
    [InlineData(60)]
    [InlineData(90)]
    public async Task ARangeNoLongerThanTheSlack_MakesNoProbeCall_ForAnyOfTheThreeGrids(int minutes)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(UnreachableStore);
        var end = RangeStart.AddMinutes(minutes);

        Assert.Null(await viewer.GetServerConfigChangesDataStartAsync(1, RangeStart, end, ct));
        Assert.Null(await viewer.GetDatabaseConfigChangesDataStartAsync(1, RangeStart, end, ct));
        Assert.Null(await viewer.GetTraceFlagChangesDataStartAsync(1, RangeStart, end, ct));
    }

    [Fact]
    public async Task ARangeOneMinuteOverTheSlack_StartsEachProbe_AgainstNoStore()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var viewer = new ViewerDataService(UnreachableStore);
        var end = RangeStart.AddMinutes(91);

        await Assert.ThrowsAnyAsync<Exception>(() => viewer.GetServerConfigChangesDataStartAsync(1, RangeStart, end, ct));
        await Assert.ThrowsAnyAsync<Exception>(() => viewer.GetDatabaseConfigChangesDataStartAsync(1, RangeStart, end, ct));
        await Assert.ThrowsAnyAsync<Exception>(() => viewer.GetTraceFlagChangesDataStartAsync(1, RangeStart, end, ct));
    }

    /// <summary>The Overview tab's grid (#6387) fetches one row past its cap and decides truncation once; the banner is handed
    /// that answer, not <c>ReadHitCap</c> over the trimmed list. Exactly the cap is a complete window (no banner), one more
    /// is not (the banner names the oldest row shown). The rows sit hours after the window starts, so only the cap decision
    /// can raise it; the probe says the store covers the whole window.</summary>
    [Theory]
    [InlineData(0, false)]
    [InlineData(99, false)]
    [InlineData(100, false)]
    [InlineData(101, true)]
    [InlineData(250, true)]
    public void PgConfigChangesGrid_TheBannerAndTheNoteAgreeAtTheCap(int fetchedCount, bool expectTruncated)
    {
        var cap = ViewerDataService.PgConfigChangesRowCap;
        var newest = RangeStart.AddHours(5);
        var fetched = Enumerable.Range(0, fetchedCount)
            .Select(i => new DarlingPgServerConfigReader.PgConfigChangeRow(newest.AddMinutes(-i), "work_mem", "4MB", "8MB", null, null, null, null))
            .ToList();

        var (rows, truncated, bannerRowCap) = ViewerServerTab.TrimConfigChanges(fetched);
        var banner = DataStartBannerReadout.For(
            Task.FromResult<DateTime?>(RangeStart), RangeStart, rows.Select(r => (DateTime?)r.ChangedAtUtc), bannerRowCap);

        Assert.Equal(expectTruncated, truncated);
        Assert.Equal(Math.Min(fetchedCount, cap), rows.Count);
        if (expectTruncated)
        {
            Assert.Equal(DataStartBannerReadout.Since(newest.AddMinutes(-(cap - 1))), banner);
        }
        else
        {
            Assert.Null(banner);
        }
    }
}

/// <summary>
/// The "Showing since" banner a surface raises, read off a real control: what the product's own decision
/// (<c>ViewerServerTab.ShowEventDataStartAsync</c>) writes for a probe's answer and the rows a grid shows. The test calls the
/// product's rule, never a copy of it, so a change to the rule fails the tests that read it here.
/// </summary>
internal static class DataStartBannerReadout
{
    /// <summary>
    /// The banner's text, or null when it is hidden. The control is seeded visible with stale text, so a no-op cannot pass as a hidden
    /// banner. The display mode and server clock are set for the call and put back, whatever it does.
    /// </summary>
    public static string? For(
        Task<DateTime?> probe, DateTime startUtc, IEnumerable<DateTime?> shownTimesUtc, int? rowCap = null,
        TimeDisplayMode mode = TimeDisplayMode.UTC, int? serverOffsetMinutes = null)
    {
        string? text = null;
        StaTestThread.Run(() =>
        {
            var savedMode = ViewerTimeHelper.CurrentDisplayMode;
            var savedClock = ViewerTimeHelper.ActiveServerClock;
            try
            {
                ViewerTimeHelper.CurrentDisplayMode = mode;
                if (serverOffsetMinutes is int offset)
                {
                    ViewerTimeHelper.UtcOffsetMinutes = offset;
                }

                var banner = new TextBlock { Visibility = Visibility.Visible, Text = "stale" };
                ViewerServerTab.ShowEventDataStartAsync(banner, probe, "Test Surface", startUtc, shownTimesUtc, rowCap).GetAwaiter().GetResult();
                text = banner.Visibility == Visibility.Visible ? banner.Text : null;
            }
            finally
            {
                ViewerTimeHelper.CurrentDisplayMode = savedMode;
                ViewerTimeHelper.ActiveServerClock = savedClock;
            }
        });
        return text;
    }

    /// <summary>
    /// The banner text the product writes for the instant <paramref name="utc"/>: "Showing since " and the time as the tab's own
    /// formatter (<c>ViewerServerTab.BannerTime</c>, the one formatter every "Showing since" note goes through) prints it under the
    /// same display mode and server clock <see cref="For"/> sets. An assertion built from this follows the product's time format
    /// instead of copying it.
    /// </summary>
    public static string Since(DateTime utc, TimeDisplayMode mode = TimeDisplayMode.UTC, int? serverOffsetMinutes = null)
    {
        var bannerTime = typeof(ViewerServerTab).GetMethod(
            "BannerTime", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public, [typeof(DateTime)])
            ?? throw new InvalidOperationException("ViewerServerTab.BannerTime(DateTime) was not found: the banner's formatter moved.");

        var savedMode = ViewerTimeHelper.CurrentDisplayMode;
        var savedClock = ViewerTimeHelper.ActiveServerClock;
        try
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
            if (serverOffsetMinutes is int offset)
            {
                ViewerTimeHelper.UtcOffsetMinutes = offset;
            }

            return "Showing since " + (string)bannerTime.Invoke(null, [utc])!;
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = savedMode;
            ViewerTimeHelper.ActiveServerClock = savedClock;
        }
    }
}
