// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #5646: a collector that recovered no longer reads WARNING on the 7-day failure rate. A minimum-runs floor,
/// a recovery rule (the newest 3 runs in a row succeeded) and the note that carries the last failure time.
/// </summary>
public sealed class CollectorHealthRecoveryTests
{
    private static string PartialNote() =>
        string.Format(System.Globalization.CultureInfo.InvariantCulture, PartialDatabaseFailureNote.Format, 5, 8, "a, b", "login failed");

    private static CollectorHealthRow RecoveredRow(long abandoned = 0, string? latestRunNote = null, double lastRunHoursAgo = 0.05) => new()
    {
        CollectorName = "wait_stats",
        TotalRuns = 40,
        SuccessCount = 28,
        ErrorCount = 12,
        AbandonedCount = abandoned,
        TrailingSuccessRuns = 3,
        LatestRunNote = latestRunNote,
        LastErrorTime = DateTime.UtcNow.AddHours(-3),
        LastRunTime = DateTime.UtcNow.AddHours(-lastRunHoursAgo),
        LastSuccessTime = DateTime.UtcNow.AddHours(-lastRunHoursAgo),
    };

    [Fact]
    public void ARowTheRecoveryRuleMoved_ReadsHealthy_WithTheRecoveredNote()
    {
        var row = RecoveredRow();
        Assert.Equal(CollectorHealthClassifier.Healthy, row.HealthStatus);
        Assert.NotNull(row.RecoveredNote);
        Assert.StartsWith("recovered:", row.RecoveredNote, StringComparison.Ordinal);
    }

    [Fact]
    public void ARowAnotherRungBandsWarning_WithThreeTrailingSuccesses_CarriesNoRecoveredNote()
    {
        /* Three runs in a row succeeded and the failure rate is over the threshold, so the recovery rule has
           nothing to say about the band: the abandon rate and the lost-databases note bring WARNING on their own. */
        var abandoning = RecoveredRow(abandoned: 5);
        Assert.Equal(CollectorHealthClassifier.Warning, abandoning.HealthStatus);
        Assert.Null(abandoning.RecoveredNote);
        Assert.DoesNotContain("recovered", abandoning.NoteFormatted, StringComparison.Ordinal);

        var partial = RecoveredRow(latestRunNote: PartialNote());
        Assert.Equal(CollectorHealthClassifier.Warning, partial.HealthStatus);
        Assert.Null(partial.RecoveredNote);
        Assert.DoesNotContain("recovered", partial.NoteFormatted, StringComparison.Ordinal);
    }

    [Fact]
    public void AStoppedRow_WithThreeTrailingSuccesses_CarriesNoRecoveredNote()
    {
        var row = RecoveredRow(lastRunHoursAgo: 999);
        Assert.Equal(CollectorHealthClassifier.Stopped, row.HealthStatus);
        Assert.Null(row.RecoveredNote);
    }

    [Fact]
    public void FormatCollectionNote_PutsTheRecoveredSentenceBesideTheRunNote()
    {
        Assert.Equal("recovered: x", CollectorHealthClassifier.FormatCollectionNote(null, 0, 10, null, false, "recovered: x"));
        Assert.Equal(
            "recovered: x; n (all 10 runs)",
            CollectorHealthClassifier.FormatCollectionNote("n", 10, 10, null, false, "recovered: x"));
        Assert.Equal(string.Empty, CollectorHealthClassifier.FormatCollectionNote(null, 0, 10));
    }
}
