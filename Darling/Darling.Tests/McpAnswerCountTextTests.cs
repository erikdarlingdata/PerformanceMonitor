/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// A count in a tool answer or a service message reads the way a person says it: "1 sample" and "3 samples", "1 table" and
/// "33 tables", never "N sample(s)". Each fact builds the real text with a count of one and a count above one and reads the
/// realized words, so a count that drifted back to the "(s)" form, or a verb left disagreeing with its count, fails here.
/// </summary>
public sealed class McpAnswerCountTextTests
{
    private static readonly DateTime T0 = new(2026, 8, 23, 10, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void CycleSkipReport_ThreeSlotsOnTwoCollectors_ReadsPlural()
    {
        var tally = new CycleSkipAccumulator();
        tally.AddGrid("query_stats", 2, T0.AddMinutes(-3));
        tally.AddGrid("wait_stats", 1, T0.AddMinutes(-2));

        var report = DarlingCycleSkip.Build(tally.TryTake(T0, DarlingCycleSkip.RowMinInterval)!, new CycleSkipCauses(185_000, "query_store", 170_000, 90_000, GateWaitAnalysisHolders: 1), T0);

        Assert.NotNull(report);
        Assert.Contains("3 slots skipped across 2 collectors (top: query_stats 2, wait_stats 1)", report!.Message, StringComparison.Ordinal);
        Assert.Contains("(1 slot was held by scheduled analysis passes when it got one)", report.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("(s)", report.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1, 1, 1, "Purged 1 table: 1 row deleted, 1 chunk dropped")]
    [InlineData(33, 1200, 42, "Purged 33 tables: 1,200 rows deleted, 42 chunks dropped")]
    public void RetentionRunRecord_CountsTablesRowsAndChunksAsAPersonWould(int tables, int rows, int chunks, string expected)
    {
        var (status, message) = DarlingRetention.BuildRunRecordSummary(tables, rows, chunks, tablesFailed: 0);

        Assert.Equal("SUCCESS", status);
        Assert.StartsWith(expected, message, StringComparison.Ordinal);
    }

    [Fact]
    public void SessionStateSentences_SayNothingForACountOfZero()
    {
        Assert.Equal(string.Empty, DarlingMcpPgSessionStatesTools.RedactedSentence(0));
        Assert.Equal(string.Empty, DarlingMcpPgSessionStatesTools.IdleWithoutHorizonSentence(0));
    }

    [Theory]
    [InlineData(1, 2, 3, 4, "1 alerting-side store read for this server failed and was logged but reached no health surface", "over 2 alert passes since 2026-08-23 10:00Z", "Across this whole service 8 alerting-side reads failed: 1 here, 3 on store self-alerts that belong to no server, and 4 on other servers.")]
    [InlineData(2, 1, 3, 4, "2 alerting-side store reads for this server failed and were logged but reached no health surface", "over 1 alert pass since 2026-08-23 10:00Z", "Across this whole service 9 alerting-side reads failed: 2 here, 3 on store self-alerts that belong to no server, and 4 on other servers.")]
    public void AlertReadFailureSummary_PlacesEachCountInItsOwnPlace(int here, int passes, int fleet, int others, string first, string second, string third)
    {
        var counter = new AlertReadFailureCounter(() => new DateTime(2026, 8, 23, 10, 0, 0, DateTimeKind.Utc));
        for (var i = 0; i < passes; i++) counter.RecordPass("101");
        for (var i = 0; i < here; i++) counter.RecordReadFailure("101", "deadlocks", 7);
        for (var i = 0; i < fleet; i++) counter.RecordReadFailure(null, "store background-job health reads", 10_004);
        for (var i = 0; i < others; i++) counter.RecordReadFailure("999", "blocking", 5);

        var reading = counter.ReadFor("101");
        Assert.Equal(here, reading.ServerReadFailures);
        Assert.Equal(passes, reading.ServerAlertPasses);
        Assert.Equal(fleet, reading.FleetReadFailures);
        Assert.Equal(here + fleet + others, reading.InstanceReadFailures);

        var finding = AlertReadFailureCounter.FormatFinding(reading)!;
        Assert.Contains(first, finding, StringComparison.Ordinal);
        Assert.Contains(second, finding, StringComparison.Ordinal);
        Assert.Contains(third, finding, StringComparison.Ordinal);
    }
}
