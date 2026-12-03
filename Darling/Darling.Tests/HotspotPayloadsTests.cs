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
using System.Text;
using System.Text.Json;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pure unit tests for <see cref="HotspotPayloads"/> (#10353, Part 1(e) of #10346):
/// area validation, #9247 log-reuse gating, additive severity tiers, duration weighting/contiguous-bucket merging,
/// session_id global-vs-attribution scoping, retention truncation coverage, 32 KB budget enforcement
/// (including auto_analyze_single), and absence of kill candidates (#8881).
/// </summary>
public sealed class HotspotPayloadsTests
{
    private static readonly DateTime AnchorEnd = new(2026, 4, 15, 16, 0, 0, DateTimeKind.Utc);

    private static HotspotPayloads.TempDbHotspotSample Sample(
        DateTime at,
        double reservedMb = 100,
        double unallocatedMb = 900,
        double versionStoreMb = 10,
        double? logTotalMb = 1000,
        double? logUsedMb = 100,
        double? logUsedPct = 10,
        string? logReuseWait = "NOTHING",
        int? holderSpid = null,
        DateTime? holderBegin = null,
        long? holderBytesUsed = null,
        string? holderLogin = null,
        string? holderProgram = null,
        string? holdupReason = null) =>
        new(
            CollectionTimeUtc: at,
            UserObjectReservedMb: reservedMb * 0.5,
            InternalObjectReservedMb: reservedMb * 0.4,
            VersionStoreReservedMb: versionStoreMb,
            TotalReservedMb: reservedMb,
            UnallocatedMb: unallocatedMb,
            MaxSizeMb: null,
            TotalSessionsUsingTempDb: 4,
            TopSessionId: 55,
            TopSessionTempDbMb: reservedMb * 0.5,
            LogTotalMb: logTotalMb,
            LogUsedMb: logUsedMb,
            LogUsedPercent: logUsedPct,
            LogReuseWaitDesc: logReuseWait,
            LogTruncationHoldupReason: holdupReason,
            HolderSessionId: holderSpid,
            HolderLoginName: holderLogin,
            HolderProgramName: holderProgram,
            HolderBeginTimeUtc: holderBegin,
            HolderLogBytesUsed: holderBytesUsed,
            HolderLogBytesReserved: holderBytesUsed);

    [Theory]
    [InlineData("tempdb", "tempdb")]
    [InlineData("TEMPDB", "tempdb")]
    [InlineData(" TempDb ", "tempdb")]
    public void ValidateArea_AcceptsTempDbCaseInsensitively(string input, string expected)
    {
        var err = HotspotPayloads.ValidateArea(input, out var normalized);
        Assert.Null(err);
        Assert.Equal(expected, normalized);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("queries")]
    [InlineData("unknown_area")]
    public void ValidateArea_RejectsUnknownOrEmptyArea_WithValidAreasListed(string? input)
    {
        var err = HotspotPayloads.ValidateArea(input, out _);
        Assert.NotNull(err);
        using var doc = JsonDocument.Parse(err!);
        Assert.Equal("invalid", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("tempdb", doc.RootElement.GetProperty("message").GetString(), StringComparison.OrdinalIgnoreCase);
        Assert.Equal("area", doc.RootElement.GetProperty("hints").GetProperty("parameter").GetString());
    }

    [Fact]
    public void LogReuseGate9247_IgnoresNothingWithNoHolderAndNoGrowth()
    {
        var start = AnchorEnd.AddMinutes(-30);
        var samples = new[]
        {
            Sample(start.AddMinutes(5), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 850, logUsedPct: 85, logReuseWait: "NOTHING"),
            Sample(start.AddMinutes(6), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 900, logUsedPct: 90, logReuseWait: " nothing "),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        Assert.Empty(buckets);
    }

    [Fact]
    public void LogReuseGate9247_SurfacesNothingWhenLogTotalMbGrew()
    {
        var start = AnchorEnd.AddMinutes(-30);
        var samples = new[]
        {
            Sample(start.AddMinutes(5), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 600, logUsedPct: 60, logReuseWait: "NOTHING"),
            Sample(start.AddMinutes(6), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1500, logUsedMb: 900, logUsedPct: 60, logReuseWait: "NOTHING"),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        var b = Assert.Single(buckets);
        Assert.Equal(500.0, b.LogGrowthMb);
        Assert.True(b.SeverityBreakdown.ContainsKey("log_grew"));
    }

    [Fact]
    public void LogReuseGate9247_IgnoresRoutineLowUsageActiveTransaction_AndSurfacesAboveThreshold()
    {
        var start = AnchorEnd.AddMinutes(-30);
        var samples = new[]
        {
            /* 3% used routine ACTIVE_TRANSACTION with no holder: must NOT trigger */
            Sample(start.AddMinutes(5), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 30, logUsedPct: 3, logReuseWait: "ACTIVE_TRANSACTION"),
            /* 65% used ACTIVE_TRANSACTION (>= 50%): MUST trigger */
            Sample(start.AddMinutes(15), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 650, logUsedPct: 65, logReuseWait: "ACTIVE_TRANSACTION"),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        var b = Assert.Single(buckets);
        Assert.Equal(start.AddMinutes(15), b.BucketStartUtc);
        Assert.True(b.SeverityBreakdown.ContainsKey("log_holdup"));
    }

    [Fact]
    public void LogReuseGate9247_SurfacesCapturedHolderEvenWithNothingWaitDesc()
    {
        var start = AnchorEnd.AddMinutes(-30);
        var samples = new[]
        {
            Sample(start.AddMinutes(10), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 700, logUsedPct: 70,
                logReuseWait: "NOTHING", holderSpid: 87, holderBegin: start.AddMinutes(2), holderBytesUsed: 500_000_000, holderLogin: "app_user"),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        var b = Assert.Single(buckets);
        Assert.True(b.HasLogHolder);
        Assert.True(b.SeverityBreakdown.ContainsKey("log_holdup"));
    }

    [Fact]
    public void DurationWeighting_SustainedCrunchOutranksSingleSampleBlip()
    {
        var start = AnchorEnd.AddMinutes(-60);
        var samples = new[]
        {
            /* Single-bucket blip at T+5: 20% free (score = 20) */
            Sample(start.AddMinutes(6), reservedMb: 800, unallocatedMb: 200),
            /* Sustained 3-bucket crunch at T+25..T+39: 20% free each bucket (peak 20 + duration bonus 10 = 30) */
            Sample(start.AddMinutes(26), reservedMb: 800, unallocatedMb: 200),
            Sample(start.AddMinutes(31), reservedMb: 800, unallocatedMb: 200),
            Sample(start.AddMinutes(36), reservedMb: 800, unallocatedMb: 200),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        Assert.Equal(2, buckets.Count);
        Assert.Equal(3, buckets[0].DurationBuckets);
        Assert.True(buckets[0].SeverityScore > buckets[1].SeverityScore);
        Assert.Equal(10, buckets[0].SeverityBreakdown["duration_bonus"]);
        Assert.Equal(1, buckets[1].DurationBuckets);
    }

    [Fact]
    public void GrowthWillFail_AddsTopTierPenalty()
    {
        var start = AnchorEnd.AddMinutes(-15);
        var samples = new[] { Sample(start.AddMinutes(5), reservedMb: 920, unallocatedMb: 80) }; // 8% free
        var files = new[]
        {
            new HotspotPayloads.TempDbFileGrowthState(
                start, "tempdev", "ROWS", TotalSizeMb: 1000, UsedSizeMb: 920,
                AutoGrowthMb: 256, MaxSizeMb: 1024, IsPercentGrowth: false, GrowthPct: null,
                VolumeMountPoint: "T:\\", VolumeTotalMb: 2000, VolumeFreeMb: 500),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, files, start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        var b = Assert.Single(buckets);
        Assert.Equal(40, b.SeverityBreakdown["data_growth_will_fail"]);
        Assert.Equal(30, b.SeverityBreakdown["data_free_lt_10pct"]);
        Assert.Equal(70, b.SeverityScore);
    }

    [Fact]
    public void AnalyzeWindow_SessionFilterKeepsSummaryAndTimelineGlobal_AndFiltersAttribution()
    {
        var start = AnchorEnd.AddMinutes(-10);
        var samples = new[]
        {
            Sample(start.AddMinutes(2), reservedMb: 900, unallocatedMb: 100, logTotalMb: 1000, logUsedMb: 750, logUsedPct: 75,
                logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 51, holderBegin: start.AddMinutes(-5), holderBytesUsed: 400_000_000, holderLogin: "loginA"),
            Sample(start.AddMinutes(3), reservedMb: 950, unallocatedMb: 50, logTotalMb: 1000, logUsedMb: 800, logUsedPct: 80,
                logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 77, holderBegin: start.AddMinutes(-2), holderBytesUsed: 600_000_000, holderLogin: "loginB"),
        };

        var snapshots = new[]
        {
            new HotspotPayloads.TempDbQuerySnapshotRow(start.AddMinutes(2), 51, "AppDb", "loginA", "host1", "app1", "running", "PAGELATCH_UP", null, 5000, 1000, 300, 350, 120, 1, "0xAAA", "SELECT 1"),
            new HotspotPayloads.TempDbQuerySnapshotRow(start.AddMinutes(3), 77, "AppDb", "loginB", "host2", "app2", "running", "WRITELOG", null, 8000, 2000, 700, 750, 500, 1, "0xBBB", "SELECT 2"),
        };

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: 51, focus: "BOTH", bucketMinutes: 1, top: 20,
            samples, [], [], [], snapshots, [],
            earliestTempDbUtc: start.AddHours(-24),
            earliestQuerySnapshotUtc: start.AddMinutes(1));

        /* Global summary & timeline must include session 77's peak (950 MB reserved, 50 MB unallocated, 2 timeline points). */
        Assert.Equal(950.0, obj["summary"]!["peak_total_reserved_mb"]!.GetValue<double>());
        Assert.Equal(50.0, obj["summary"]!["min_unallocated_mb"]!.GetValue<double>());
        Assert.Equal(2, obj["capacity_timeline"]!.AsArray().Count);

        /* Attribution sections must contain ONLY session 51. */
        var holders = obj["log_holders"]!.AsArray();
        Assert.Single(holders);
        Assert.Equal(51, holders[0]!["session_id"]!.GetValue<int>());

        var reqs = obj["active_requests"]!.AsArray();
        Assert.Single(reqs);
        Assert.Equal(51, reqs[0]!["session_id"]!.GetValue<int>());

        var stmts = obj["concurrent_statements"]!.AsArray();
        Assert.Single(stmts);
        Assert.Equal("0xAAA", stmts[0]!["query_hash"]!.GetValue<string>());

        /* Coverage & retention truncation: query_snapshots starts after start_utc -> window_truncated = true. */
        Assert.True(obj["window_truncated"]!.GetValue<bool>());
        Assert.Equal(HotspotPayloads.FormatUtc(start.AddMinutes(1)), obj["effective_start_utc"]!.GetValue<string>());
    }

    [Fact]
    public void AutoAnalyzeSingle_Enforces32KbResponseBudget_AndContainsNoKillCandidates()
    {
        var start = AnchorEnd.AddMinutes(-60);
        var samples = new List<HotspotPayloads.TempDbHotspotSample>();
        for (int m = 1; m <= 5; m++)
        {
            samples.Add(Sample(start.AddMinutes(m), reservedMb: 900, unallocatedMb: 100));
        }

        /* Seed 80 heavy sessions with long SQL texts to blow past 32 KB before budget trimming. */
        var snapshots = Enumerable.Range(100, 80)
            .Select(spid => new HotspotPayloads.TempDbQuerySnapshotRow(
                start.AddMinutes(2), spid, "BigDb", "user_" + spid, "host_" + spid, "app_" + spid,
                "running", "PAGELATCH_UP", null, 12000, 3000, 500 + spid, 600 + spid, 50, 1,
                $"0xHASH{spid:D4}", new string('X', 2000) + $" -- spid {spid}"))
            .ToList();

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "BOTH", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);
        Assert.Single(buckets);

        var analysis = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", buckets[0].PaddedStartUtc, buckets[0].PaddedEndUtc,
            sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 80,
            samples, [], [], [], snapshots, [], start.AddHours(-12), start.AddHours(-12));

        var analysisBytes = Encoding.UTF8.GetByteCount(analysis.ToJsonString(McpHelpers.JsonOptions));
        Assert.True(analysisBytes <= McpResponseBudget.DefaultBytes,
            $"analyze_window exceeded 32 KB budget: {analysisBytes} bytes");

        var combinedJson = HotspotPayloads.BuildFindHotspotsEnvelope(
            "tempdb", "TestServer", start, AnchorEnd, start.AddHours(-12),
            bucketMinutes: 5, focus: "BOTH",
            totalTempDbSnapshots: samples.Count, snapshotsWithLogHolder: 0, nearestDbSizeStatsUtc: null,
            buckets, embeddedWindowAnalysis: analysis, budgetBytes: McpResponseBudget.DefaultBytes);

        var combinedBytes = Encoding.UTF8.GetByteCount(combinedJson);
        Assert.True(combinedBytes <= McpResponseBudget.DefaultBytes,
            $"find_hotspots with auto_analyze_single exceeded 32 KB budget: {combinedBytes} bytes");

        /* #8881: never suggest killing or terminating sessions. */
        Assert.DoesNotContain("kill", combinedJson, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("terminate", combinedJson, StringComparison.OrdinalIgnoreCase);
    }
}
