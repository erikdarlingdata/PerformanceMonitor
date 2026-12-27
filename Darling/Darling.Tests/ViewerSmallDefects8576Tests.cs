/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8576: five small Viewer defects, held through the functions that word them: the Active Queries plan tab title and header, the
/// Query Store row's age cue, "Generate now" on a read-only seat, and the capture and analysis stamps that sat on a second clock.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerSmallDefects8576Tests : IDisposable
{
    private readonly TimeDisplayMode _savedMode = ViewerTimeHelper.CurrentDisplayMode;

    public ViewerSmallDefects8576Tests() => ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.UTC;

    public void Dispose() => ViewerTimeHelper.CurrentDisplayMode = _savedMode;

    private static readonly DateTime Captured = new(2026, 10, 28, 12, 0, 0, DateTimeKind.Utc);

    // ── 1: the plan tab title ──────────────────────────────────────────────────

    [Theory]
    [InlineData(false, "Estimated Plan - Session 126")]
    [InlineData(true, "Live Plan - Session 126")]
    public void ThePlanTabTitle_UsesAPlainHyphen(bool live, string expected)
    {
        var title = ViewerActiveQueriesText.PlanTabLabel(live, 126);

        Assert.Equal(expected, title);
        Assert.DoesNotContain('—', title);
    }

    // ── 4: the header ───────────────────────────────────────────────────────────

    [Fact]
    public void TheActiveQueriesHeader_NamesTheCapturesTheGridShows_NotWhatRunsNow()
    {
        Assert.Equal("Captured Queries", ViewerActiveQueriesText.SectionHeader);
    }

    /// <summary>#13682: "No snapshots stored" is for a server without a capture. Any other state names what it found.</summary>
    [Fact]
    public void TheLatestSnapshotWords_DenyACaptureOnlyWhenNoneIsStored()
    {
        const string time = "2026-10-28 12:00:00";
        Assert.Equal("No snapshots stored", ViewerActiveQueriesText.LatestSnapshotLabel(null, onlyMonitorCaptures: false, [], reach: null));
        Assert.Contains("monitor's own", ViewerActiveQueriesText.LatestSnapshotLabel(null, onlyMonitorCaptures: true, [], reach: null), StringComparison.Ordinal);
        Assert.EndsWith(time, ViewerActiveQueriesText.LatestSnapshotLabel(time, onlyMonitorCaptures: false, [], reach: null), StringComparison.Ordinal);
        var stopped = ViewerActiveQueriesText.LatestSnapshotLabel(time, onlyMonitorCaptures: false, [], reach: new SnapshotRunReach((3, 1200), 0, 0, []));
        Assert.Contains(time, stopped, StringComparison.Ordinal);
        Assert.Contains("3 of 1,200 databases", stopped, StringComparison.Ordinal);

        /* The grid shows the first sentence of a long text, so what matters has to be in it. */
        static string Shown(bool hasCapture, bool onlyMonitor, bool picked) => PerformanceMonitor.Common.ShortText.FirstSentence(
            ViewerActiveQueriesText.LatestSnapshotEmptyText(hasCapture, onlyMonitor, picked ? ["beta"] : [], includeMonitor: false, reach: new SnapshotRunReach((3, 1200), 0, 0, [])));
        Assert.Contains("picked databases", Shown(hasCapture: true, onlyMonitor: false, picked: true), StringComparison.Ordinal);
        Assert.Contains("WAITFOR and the monitor's own", Shown(hasCapture: true, onlyMonitor: false, picked: true), StringComparison.Ordinal);
        Assert.DoesNotContain("picked", Shown(hasCapture: true, onlyMonitor: false, picked: false), StringComparison.Ordinal);
        Assert.Contains("monitor's own", Shown(hasCapture: false, onlyMonitor: true, picked: false), StringComparison.Ordinal);
    }

    /// <summary>#13703: a picked database is said to be not read only when the note names it. One the note may have left out gets the counts, one it clears gets nothing.</summary>
    [Fact]
    public void ALatestSnapshotThatMissedDatabases_SaysWhatItKnowsOfThePickedOnes()
    {
        static string Note(params string[] failed) => PerformanceMonitor.Collectors.EnumeratedCollectorDriver.BuildPartialFailureNote(failed.Length, 9, failed, "timeout")!;
        static (string Label, string Shown) Say(string note, params string[] picked)
        {
            var reach = SnapshotRunReach.Parse(note);
            return (ViewerActiveQueriesText.LatestSnapshotLabel("12:00", false, picked, reach),
                PerformanceMonitor.Common.ShortText.FirstSentence(ViewerActiveQueriesText.LatestSnapshotEmptyText(true, false, picked, false, reach), 1));
        }

        var named = Say(Note("Alpha", "beta"), "ALPHA");
        Assert.Contains("ALPHA", named.Label, StringComparison.Ordinal);
        Assert.Contains("ALPHA", named.Shown, StringComparison.Ordinal);

        var cleared = Say(Note("Alpha", "beta"), "gamma");
        Assert.EndsWith("12:00", cleared.Label, StringComparison.Ordinal);
        Assert.Contains("picked databases", cleared.Shown, StringComparison.Ordinal);

        /* The fifth name is only counted by the note, and a name with the separator in it cannot be told from two. */
        foreach (var (note, picked, counts) in new[]
        {
            (Note("a", "b", "c", "d", "e"), "e", "5 of 9"),
            (Note("one, two"), "two", "1 of 9"),
        })
        {
            var unsure = Say(note, picked);
            Assert.Contains(counts, unsure.Label, StringComparison.Ordinal);
            Assert.Contains(counts, unsure.Shown, StringComparison.Ordinal);
            Assert.DoesNotContain(picked + " was", unsure.Label, StringComparison.Ordinal);
        }

        Assert.Contains("2 of 9", Say(Note("Alpha", "beta")).Label, StringComparison.Ordinal);

        var both = Say(Note("Alpha") + "; " + PerformanceMonitor.Collectors.PassBudget.StopNote(40, 9, 1200), "Alpha");
        Assert.Contains("Alpha", both.Label, StringComparison.Ordinal);
        Assert.Contains("9 of 1,200", both.Label, StringComparison.Ordinal);
    }

    // ── 3: Generate now on a read-only seat ────────────────────────────────────

    [Fact]
    public void GenerateNow_OnAReadOnlySeat_IsOffWithTheReadOnlyReason()
    {
        var (enabled, tip) = ViewerCollectorRun.GenerateNowState(readOnly: true);

        Assert.False(enabled);
        Assert.StartsWith("This viewer is connected read-only", tip, StringComparison.Ordinal);
        Assert.EndsWith(ViewerReadOnlyException.HowToConnectAsAdmin, tip, StringComparison.Ordinal);
        Assert.NotEqual(ViewerCollectorRun.GenerateNowReadyTip, tip);
    }

    [Fact]
    public void GenerateNow_OnAWritableSeat_IsOnWithItsOrdinaryTip_AndOffWhileItsOwnRunGoes()
    {
        Assert.Equal((true, ViewerCollectorRun.GenerateNowReadyTip), ViewerCollectorRun.GenerateNowState(readOnly: false));
        Assert.Equal((false, ViewerCollectorRun.GenerateNowReadyTip), ViewerCollectorRun.GenerateNowState(readOnly: false, analyzing: true));
    }

    // ── 2: the Query Store row's age cue ───────────────────────────────────────

    private static QueryStoreHealthRow HealthRow(int intervalMinutes) => new()
    {
        CaptureTime = new DateTime(2026, 10, 20, 12, 0, 0, DateTimeKind.Utc),
        DatabaseName = "db",
        CollectorIntervalMinutes = intervalMinutes,
    };

    [Fact]
    public void AQueryStoreRowOlderThanItsCollectorsCadence_SaysHowOldItIs()
    {
        var text = HealthRow(60).CollectedText(new DateTime(2026, 11, 10, 9, 0, 0, DateTimeKind.Utc));

        Assert.Equal("2026-10-20 12:00:00 (20 days 21 hours old)", text);
    }

    [Fact]
    public void AQueryStoreRowWithinItsCollectorsCadence_SaysNothingOfAge()
    {
        var row = HealthRow(60);

        Assert.Equal("2026-10-20 12:00:00", row.CollectedText(row.CaptureTime.AddMinutes(90)));
        Assert.Equal("2026-10-20 12:00:00", row.CollectedText(row.CaptureTime.AddMinutes(120)));
        Assert.Equal("2026-10-20 12:00:00 (2 hours old)", row.CollectedText(row.CaptureTime.AddMinutes(121)));
    }

    [Fact]
    public void AQueryStoreRowWhoseCadenceIsNotKnown_SaysNothingOfAge()
    {
        Assert.Equal("2026-10-20 12:00:00", HealthRow(0).CollectedText(new DateTime(2026, 11, 10, 9, 0, 0, DateTimeKind.Utc)));
    }

    // ── 5: the capture and analysis stamps follow the page's clock ──────────────

    private static ViewerDatabaseProtectionRead ProtectionRead()
    {
        var fact = new DatabaseProtectionFact(
            "a", "ONLINE", "FULL", Captured.AddDays(-400), null, "native",
            Captured.AddDays(-1), "checked", Captured.AddDays(-1), "recorded", Captured.AddMinutes(-5), "recorded");
        var banded = new List<(DatabaseProtectionFact Fact, DatabaseProtectionBand Band)>
        {
            (fact, DatabaseProtectionBands.Evaluate(fact, Captured, DatabaseProtectionThresholds.Default)),
        };
        return new ViewerDatabaseProtectionRead(ViewerDatabaseProtectionRead.Ok, null, Captured, banded, DatabaseProtectionBands.Summarize(banded));
    }

    /// <summary>The zone label the page's own refresh stamp ends in for <paramref name="mode"/>.</summary>
    private static string RefreshStampZone(TimeDisplayMode mode) =>
        ViewerTimeHelper.RefreshedStamp(Captured, mode)[(ViewerTimeHelper.RefreshedStamp(Captured, mode).IndexOf(' ') + 1)..];

    [Theory]
    [InlineData(TimeDisplayMode.ServerTime)]
    [InlineData(TimeDisplayMode.UTC)]
    [InlineData(TimeDisplayMode.LocalTime)]
    public void TheCaptureTimeOnDatabaseProtection_IsOnTheClockOfTheRefreshStamp(TimeDisplayMode mode)
    {
        ViewerTimeHelper.CurrentDisplayMode = mode;

        var line = ViewerDatabaseProtectionText.StatusLine(ProtectionRead());

        var expected = ViewerTimeHelper.FormatFleetWide(Captured, "yyyy-MM-dd HH:mm:ss", mode);
        Assert.EndsWith("Captured: " + expected, line, StringComparison.Ordinal);
        Assert.EndsWith(RefreshStampZone(mode), line, StringComparison.Ordinal);
    }

    [Fact]
    public void TheCaptureTimeOnDatabaseProtection_InServerTimeMode_ReadsUtcAsTheRefreshStampDoes()
    {
        ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;

        Assert.EndsWith("Captured: 2026-10-28 12:00:00 UTC", ViewerDatabaseProtectionText.StatusLine(ProtectionRead()), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(TimeDisplayMode.ServerTime)]
    [InlineData(TimeDisplayMode.UTC)]
    [InlineData(TimeDisplayMode.LocalTime)]
    public void TheLastAnalyzedLine_IsOnTheClockOfTheRefreshStamp(TimeDisplayMode mode)
    {
        var analyzed = new DateTime(2026, 7, 15, 14, 0, 0, DateTimeKind.Utc);

        var line = RecommendationsViewModel.FormatLastAnalyzed(analyzed, mode);

        Assert.Equal("Last analyzed " + ViewerTimeHelper.FormatFleetWide(analyzed, "yyyy-MM-dd HH:mm:ss", mode), line);
    }

    [Fact]
    public void TheLastAnalyzedLine_InServerTimeMode_ReadsUtcAsTheRefreshStampDoes()
    {
        var analyzed = new DateTime(2026, 7, 15, 14, 0, 0, DateTimeKind.Utc);

        Assert.Equal(
            "Last analyzed 2026-07-15 14:00:00 UTC",
            RecommendationsViewModel.FormatLastAnalyzed(analyzed, TimeDisplayMode.ServerTime));
    }
}
