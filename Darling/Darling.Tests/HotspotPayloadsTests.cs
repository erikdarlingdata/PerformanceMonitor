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
                VolumeMountPoint: "T:\\", VolumeTotalMb: 2000, VolumeFreeMb: 10),
        };
        // The max is 24 MB away, so the next step is cut to 24 MB (TempDbGrowthFit.NextGrowthMb). 10 MB of volume is under that.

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

    /// <summary>#13661: one session id in two scopes (two databases of an Azure SQL Database server) is two sessions in both sections.</summary>
    [Theory]
    [InlineData("DbOne", "DbTwo", 2)]
    [InlineData("", "", 1)]
    public void TempDbSections_CountASessionIdOncePerScope(string firstScope, string secondScope, int sessions)
    {
        var start = AnchorEnd.AddMinutes(-30);
        HotspotPayloads.TempDbQuerySnapshotRow Row(string database, string scope) => new(
            start.AddMinutes(2), 51, database, "l", "h", "p", "running", null, null, 5000, 1000, 300, 350, 120, 1, "0xAAA", "SELECT 1", scope);

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 20,
            [Sample(start.AddMinutes(2), reservedMb: 900, unallocatedMb: 100)], [], [], [], [Row("DbOne", firstScope), Row("DbTwo", secondScope)], [],
            earliestTempDbUtc: start.AddHours(-24), earliestQuerySnapshotUtc: start.AddHours(-24));

        Assert.Equal(sessions, obj["active_requests"]!.AsArray().Count);
        Assert.Equal(sessions, Assert.Single(obj["concurrent_statements"]!.AsArray())!["distinct_sessions"]!.GetValue<int>());
    }

    /// <summary>#13742: a list cut at <c>top</c> says so and gives the count it was cut from.</summary>
    [Theory]
    [InlineData(2, 2, true)]
    [InlineData(3, 3, false)]
    public void AttributionLists_GiveTheirTotal_AndSayWhenTopCutThem(int top, int shown, bool truncated)
    {
        var start = AnchorEnd.AddMinutes(-30);
        var snapshots = Enumerable.Range(51, 3)
            .Select(spid => new HotspotPayloads.TempDbQuerySnapshotRow(
                start.AddMinutes(2), spid, "AppDb", "u", "h", "a", "running", null, null, 5000, 1000, 200 + spid, 250 + spid, 10, 1, $"0xH{spid}", $"SELECT {spid}"))
            .ToList();

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: top,
            [Sample(start.AddMinutes(2), reservedMb: 900, unallocatedMb: 100)], [], [], [], snapshots, [],
            earliestTempDbUtc: start.AddHours(-24), earliestQuerySnapshotUtc: start.AddHours(-24));

        foreach (var list in new[] { "active_requests", "concurrent_statements" })
        {
            Assert.Equal(shown, obj[list]!.AsArray().Count);
            Assert.Equal(3, obj[list + "_total"]?.GetValue<int>());
            Assert.Equal(truncated, obj[list + "_truncated"]?.GetValue<bool>());
        }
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

    [Fact]
    public void W1_SixHourWindow_AutoWidensBucketsWithoutDroppingNewestEnd_AndNextCallEmitsBucketMinutes()
    {
        var start = AnchorEnd.AddHours(-6);
        var samples = new List<HotspotPayloads.TempDbHotspotSample>();
        for (int m = 1; m <= 360; m++)
        {
            /* Mild-to-severe pressure throughout the entire 6h window, peaking in the final minute. */
            double reserved = m == 360 ? 950 : 600;
            samples.Add(Sample(start.AddMinutes(m), reservedMb: reserved, unallocatedMb: 1000 - reserved));
        }

        /* 1. find_hotspots merges the 6h episode and emits sized bucket_minutes in next_call. */
        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);
        var bucket = Assert.Single(buckets);

        var findJson = HotspotPayloads.BuildFindHotspotsEnvelope(
            "tempdb", "TestServer", start, AnchorEnd, start.AddHours(-24),
            bucketMinutes: 5, focus: "DATA",
            totalTempDbSnapshots: samples.Count, snapshotsWithLogHolder: 0, nearestDbSizeStatsUtc: null,
            buckets);

        using (var doc = JsonDocument.Parse(findJson))
        {
            var nextArgs = doc.RootElement.GetProperty("buckets")[0].GetProperty("next_call").GetProperty("arguments");
            Assert.True(nextArgs.TryGetProperty("bucket_minutes", out var nextBucketProp));
            Assert.True(nextBucketProp.GetInt32() >= 6, $"Expected sized bucket_minutes >= 6 for 6h window, got {nextBucketProp.GetInt32()}");
        }

        /* 2. analyze_window at default 1-min bucket auto-widens instead of dropping newest timeline points or crushing attribution. */
        var snapshots = Enumerable.Range(51, 5)
            .Select(spid => new HotspotPayloads.TempDbQuerySnapshotRow(
                AnchorEnd.AddMinutes(-1), spid, "AppDb", "u", "h", "a", "running", "PAGELATCH_UP",
                null, 5000, 1000, 200 + spid, 250 + spid, 10, 1, $"0xH{spid}", $"SELECT {spid}"))
            .ToList();

        var analysis = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "DATA",
            bucketMinutes: HotspotPayloads.DefaultAnalyzeBucketMinutes, top: 20,
            samples, [], [], [], snapshots, [],
            earliestTempDbUtc: start.AddHours(-24), earliestQuerySnapshotUtc: start.AddHours(-24));

        var bytes = Encoding.UTF8.GetByteCount(analysis.ToJsonString(McpHelpers.JsonOptions));
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"Expected <= 32 KB, got {bytes} bytes");

        int effectiveBucket = analysis["bucket_minutes"]!.GetValue<int>();
        Assert.True(effectiveBucket > 1, $"Expected auto-widened bucket_minutes > 1, got {effectiveBucket}");

        var tl = analysis["capacity_timeline"]!.AsArray();
        Assert.True(tl.Count <= HotspotPayloads.AnalyzeTimelineTargetPoints);
        /* The newest point (950 MB peak in the final minute) MUST still be present in the last timeline bucket. */
        var lastPoint = tl[^1]!.AsObject();
        Assert.Equal(950.0, lastPoint["peak_total_reserved_mb"]!.GetValue<double>());
        Assert.Equal(5, analysis["active_requests"]!.AsArray().Count);
        Assert.Equal(5, analysis["concurrent_statements"]!.AsArray().Count);

        /* #13742: a list find_hotspots shortens to fit its budget says so, though analyze_window had it whole. */
        Assert.False(analysis["concurrent_statements_truncated"]!.GetValue<bool>());
        string Embedded(int budget) => HotspotPayloads.BuildFindHotspotsEnvelope(
            "tempdb", "TestServer", start, AnchorEnd, start.AddHours(-24), bucketMinutes: 5, focus: "DATA",
            totalTempDbSnapshots: samples.Count, snapshotsWithLogHolder: 0, nearestDbSizeStatsUtc: null,
            buckets, embeddedWindowAnalysis: analysis, budgetBytes: budget);
        var whole = Encoding.UTF8.GetByteCount(Embedded(int.MaxValue));
        using var trimmed = JsonDocument.Parse(Embedded(whole - 200));
        var embedded = trimmed.RootElement.GetProperty("window_analysis");
        Assert.True(embedded.GetProperty("concurrent_statements").GetArrayLength() < 5);
        Assert.Equal(5, embedded.GetProperty("concurrent_statements_total").GetInt32());
        Assert.True(embedded.GetProperty("concurrent_statements_truncated").GetBoolean());
    }

    [Fact]
    public void W2_QuerySnapshotsCap_SetsFlagAndNoteWhenOverLimit()
    {
        var start = AnchorEnd.AddMinutes(-30);
        var samples = new[] { Sample(start.AddMinutes(5), reservedMb: 850, unallocatedMb: 150) };

        /* Simulate reader returning MaxCollapsedQuerySnapshotRows + 1 rows (LIMIT Max + 1). */
        int count = HotspotPayloads.MaxCollapsedQuerySnapshotRows + 1;
        var snapshots = new List<HotspotPayloads.TempDbQuerySnapshotRow>(count);
        for (int i = 0; i < count; i++)
        {
            snapshots.Add(new HotspotPayloads.TempDbQuerySnapshotRow(
                start.AddSeconds(i % 1800), 50 + (i % 10), "AppDb", "u", "h", "a", "running", null,
                null, 1000, 100, 100, 100, 10, 1, "0xCAP", "SELECT 1"));
        }

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "DATA", bucketMinutes: 1, top: 20,
            samples, [], [], [], snapshots, [],
            earliestTempDbUtc: start.AddHours(-12), earliestQuerySnapshotUtc: start.AddHours(-12));

        var coverage = obj["coverage"]!.AsObject();
        Assert.Equal(HotspotPayloads.MaxCollapsedQuerySnapshotRows, coverage["query_snapshots_in_window"]!.GetValue<int>());
        Assert.True(coverage["query_snapshots_truncated"]!.GetValue<bool>());
        Assert.Contains("20,000", obj["query_snapshots_truncated_note"]!.GetValue<string>(), StringComparison.Ordinal);
        /* #13742: every row read is shown here, but the read itself was cut, so there can be more. */
        Assert.True(obj["active_requests_truncated"]!.GetValue<bool>());
        Assert.True(obj["concurrent_statements_truncated"]!.GetValue<bool>());
    }

    [Fact]
    public void W3_DurationBonus_MildSixHourPlateauRanksBelowShortRealCrunch()
    {
        var start = AnchorEnd.AddHours(-8);
        var samples = new List<HotspotPayloads.TempDbHotspotSample>();

        /* 6-hour mild plateau at 45% free (550 MB reserved, 450 MB unallocated -> base tier 10). */
        for (int m = 1; m <= 360; m += 5)
        {
            samples.Add(Sample(start.AddMinutes(m), reservedMb: 550, unallocatedMb: 450));
        }

        /* Separate 5-minute real crunch at 8% free (920 MB reserved, 80 MB unallocated -> base tier 30). */
        samples.Add(Sample(start.AddMinutes(420), reservedMb: 920, unallocatedMb: 80));

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        Assert.Equal(2, buckets.Count);
        /* Short 8% free crunch (score 30) MUST outrank 6h 45% free plateau (10 + min(30, 10) = 20). */
        Assert.Equal(8.0, buckets[0].MinDataFreePct);
        Assert.Equal(30, buckets[0].SeverityScore);
        Assert.Equal(45.0, buckets[1].MinDataFreePct);
        Assert.Equal(20, buckets[1].SeverityScore);
        Assert.Equal(10, buckets[1].SeverityBreakdown["duration_bonus"]);
    }

    [Fact]
    public void W4_EarliestQuerySnapshotAfterEndUtc_ClampsEffectiveStartAndEmitsClearNote()
    {
        var start = AnchorEnd.AddDays(-10);
        var end = start.AddMinutes(30);
        var samples = new[] { Sample(start.AddMinutes(10), reservedMb: 850, unallocatedMb: 150) };

        /* query_snapshots retention only goes back 7 days, so its earliest row is 3 days AFTER end_utc. */
        var earliestQs = AnchorEnd.AddDays(-7);

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, end, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 20,
            samples, [], [], [], [], [],
            earliestTempDbUtc: AnchorEnd.AddDays(-30),
            earliestQuerySnapshotUtc: earliestQs);

        var effectiveStart = DateTime.Parse(obj["effective_start_utc"]!.GetValue<string>(), null, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.True(effectiveStart <= end, $"effective_start_utc {effectiveStart:O} must not be after end_utc {end:O}");
        Assert.True(obj["window_truncated"]!.GetValue<bool>());
        var note = obj["truncation_note"]!.GetValue<string>();
        Assert.Contains("No query_snapshots rows exist in this window", note, StringComparison.Ordinal);
        Assert.DoesNotContain("available from that point forward", note, StringComparison.Ordinal);
    }

    [Fact]
    public void W5_DatabaseSizeContext_FortyFilesStaysStrictlyUnder32Kb()
    {
        var start = AnchorEnd.AddMinutes(-15);
        var samples = Enumerable.Range(1, 15)
            .Select(m => Sample(start.AddMinutes(m), reservedMb: 850, unallocatedMb: 150))
            .ToList();

        /* 40 tempdb files in BOTH before_or_start and after_or_end brackets (80 entries total) + log file. */
        var beforeFiles = new List<HotspotPayloads.TempDbFileGrowthState>();
        var afterFiles = new List<HotspotPayloads.TempDbFileGrowthState>();
        for (int i = 1; i <= 39; i++)
        {
            beforeFiles.Add(new HotspotPayloads.TempDbFileGrowthState(
                start.AddMinutes(-5), $"tempdev_{i:D2}", "ROWS", 1024, 900, 256, 2048, false, null, "T:\\", 100_000, 50_000));
            afterFiles.Add(new HotspotPayloads.TempDbFileGrowthState(
                AnchorEnd.AddMinutes(5), $"tempdev_{i:D2}", "ROWS", 1024, 950, 256, 1024, false, null, "T:\\", 100_000, 50_000));
        }
        beforeFiles.Add(new HotspotPayloads.TempDbFileGrowthState(
            start.AddMinutes(-5), "templog", "LOG", 2048, 1800, 512, 2048, false, null, "L:\\", 50_000, 20_000));
        afterFiles.Add(new HotspotPayloads.TempDbFileGrowthState(
            AnchorEnd.AddMinutes(5), "templog", "LOG", 2048, 1900, 512, 2048, false, null, "L:\\", 50_000, 20_000));

        var snapshots = Enumerable.Range(100, 30)
            .Select(spid => new HotspotPayloads.TempDbQuerySnapshotRow(
                start.AddMinutes(5), spid, "AppDb", "user_" + spid, "host_" + spid, "app_" + spid,
                "running", "PAGELATCH_UP", null, 8000, 2000, 400 + spid, 500 + spid, 50, 1,
                $"0xH{spid}", new string('Q', 1200) + $" -- {spid}"))
            .ToList();

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 30,
            samples, beforeFiles, afterFiles, [], snapshots, [],
            earliestTempDbUtc: start.AddHours(-12), earliestQuerySnapshotUtc: start.AddHours(-12));

        var bytes = Encoding.UTF8.GetByteCount(obj.ToJsonString(McpHelpers.JsonOptions));
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"Expected <= 32 KB with 40 files x 2 brackets, got {bytes} bytes");
        Assert.True(obj["budget_trimmed"]!.GetValue<bool>());
        Assert.NotNull(obj["database_size_context_summary"]);
        Assert.Equal(80, obj["database_size_context_summary"]!["total_file_entries"]!.GetValue<int>());
    }

    [Fact]
    public void W7_BoundarySampleAtWindowEndUtc_DoesNotCreateZeroLengthBucket()
    {
        var start = AnchorEnd.AddMinutes(-30);
        /* 30-minute window divides evenly by 5-minute buckets; sample lands at exact AnchorEnd. */
        var samples = new[]
        {
            Sample(AnchorEnd, reservedMb: 900, unallocatedMb: 100),
        };

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        var b = Assert.Single(buckets);
        Assert.Equal(AnchorEnd.AddMinutes(-5), b.BucketStartUtc);
        Assert.Equal(AnchorEnd, b.BucketEndUtc);
        Assert.True(b.BucketEndUtc > b.BucketStartUtc, "Boundary sample must map into the last non-empty bucket, not a zero-length bucket.");
    }

    /* ───────────── #10373: growth judged by the TempDB Growth Won't Fit rule ───────────── */

    private static HotspotPayloads.TempDbFileGrowthState GrowthFile(
        string name,
        int fileId,
        double sizeMb,
        double? stepMb,
        double? maxMb,
        double? volumeFreeMb,
        string type = "ROWS",
        bool? autogrowAll = null,
        string mount = "T:\\") =>
        new(AnchorEnd, name, type, TotalSizeMb: sizeMb, UsedSizeMb: sizeMb * 0.9, AutoGrowthMb: stepMb, MaxSizeMb: maxMb,
            IsPercentGrowth: false, GrowthPct: null, VolumeMountPoint: mount, VolumeTotalMb: 100_000, VolumeFreeMb: volumeFreeMb,
            FileId: fileId, IsAutogrowAllFiles: autogrowAll);

    /// <summary>What the alert says: a data-file shortfall, or no data file able to grow at all.</summary>
    private static bool AlertSaysDataFails(IReadOnlyList<HotspotPayloads.TempDbFileGrowthState> files)
    {
        var fit = PerformanceMonitor.Alerting.TempDbGrowthFit.Evaluate(files.Select(f => f.ToFileInfo()).ToList());
        return fit.Shortfalls.Any(s => !s.IsLog) || fit.NoDataFileCanGrow;
    }

    [Fact]
    public void GrowthJudgement_MissingStep_IsUnknownNotFailing()
    {
        /* Dev counted a null step as will-fail. The alert rule reads it as unknown. */
        var files = new[] { GrowthFile("tempdev", 1, 1000, stepMb: null, maxMb: -1, volumeFreeMb: 100) };

        var judged = HotspotPayloads.JudgeTempDbGrowth(files);

        Assert.False(judged.DataWillFail);
        Assert.Empty(judged.FilesWillFail);
        Assert.Equal(AlertSaysDataFails(files), judged.DataWillFail);
    }

    [Fact]
    public void GrowthJudgement_ZeroStepOnTheOnlyDataFile_MatchesAlertNoDataFileCanGrow()
    {
        var files = new[] { GrowthFile("tempdev", 1, 1000, stepMb: 0, maxMb: -1, volumeFreeMb: 5000) };

        var judged = HotspotPayloads.JudgeTempDbGrowth(files);

        Assert.True(judged.DataWillFail);
        Assert.Contains("tempdev", judged.FilesWillFail);
        Assert.Equal(AlertSaysDataFails(files), judged.DataWillFail);
    }

    [Fact]
    public void GrowthJudgement_StepCutToRoomUnderMax_FitsWhenTheCutStepFitsTheVolume()
    {
        /* Size 1000, step 256, ceiling 1024: the next growth is 24 MB, which fits 500 MB free. Dev read 1000 + 256 > 1024 as a failure. */
        var files = new[] { GrowthFile("tempdev", 1, 1000, stepMb: 256, maxMb: 1024, volumeFreeMb: 500) };

        var judged = HotspotPayloads.JudgeTempDbGrowth(files);

        Assert.False(judged.DataWillFail);
        Assert.Equal(AlertSaysDataFails(files), judged.DataWillFail);

        var samples = new[] { Sample(AnchorEnd.AddMinutes(-10), reservedMb: 920, unallocatedMb: 80) };
        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, files, AnchorEnd.AddMinutes(-15), AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);
        var b = Assert.Single(buckets);
        Assert.False(b.SeverityBreakdown.ContainsKey("data_growth_will_fail"));
        Assert.Equal(30, b.SeverityScore);
    }

    [Fact]
    public void GrowthJudgement_AutogrowAllFiles_JudgesTheSumOfSteps_OtherwiseTheLargestStep()
    {
        HotspotPayloads.TempDbFileGrowthState[] Two(bool? together) =>
        [
            GrowthFile("tempdev", 1, 1000, stepMb: 300, maxMb: -1, volumeFreeMb: 500, autogrowAll: together),
            GrowthFile("tempdev2", 3, 1000, stepMb: 300, maxMb: -1, volumeFreeMb: 500, autogrowAll: together),
        ];

        var together = Two(true);
        var judgedTogether = HotspotPayloads.JudgeTempDbGrowth(together);
        Assert.True(judgedTogether.DataWillFail);
        Assert.Contains("tempdev", judgedTogether.FilesWillFail);
        Assert.Contains("tempdev2", judgedTogether.FilesWillFail);
        Assert.Equal(AlertSaysDataFails(together), judgedTogether.DataWillFail);

        var alone = Two(false);
        var judgedAlone = HotspotPayloads.JudgeTempDbGrowth(alone);
        Assert.False(judgedAlone.DataWillFail);
        Assert.Equal(AlertSaysDataFails(alone), judgedAlone.DataWillFail);
    }

    [Fact]
    public void GrowthJudgement_OneFileStuckWhileAnotherCanGrow_DoesNotFail()
    {
        var files = new[]
        {
            GrowthFile("tempdev", 1, 1000, stepMb: 0, maxMb: -1, volumeFreeMb: 5000),
            GrowthFile("tempdev2", 3, 1000, stepMb: 256, maxMb: -1, volumeFreeMb: 5000),
        };

        var judged = HotspotPayloads.JudgeTempDbGrowth(files);

        Assert.False(judged.DataWillFail);
        Assert.DoesNotContain("tempdev", judged.FilesWillFail);
        Assert.Equal(AlertSaysDataFails(files), judged.DataWillFail);
    }

    [Fact]
    public void GrowthJudgement_LogStepLargerThanVolumeFree_FailsTheLogOnly()
    {
        var files = new[]
        {
            GrowthFile("tempdev", 1, 1000, stepMb: 64, maxMb: -1, volumeFreeMb: 5000, mount: "T:\\"),
            GrowthFile("templog", 2, 2000, stepMb: 512, maxMb: -1, volumeFreeMb: 100, type: "LOG", mount: "L:\\"),
        };

        var judged = HotspotPayloads.JudgeTempDbGrowth(files);

        Assert.False(judged.DataWillFail);
        Assert.True(judged.LogWillFail);
        Assert.Contains("templog", judged.FilesWillFail);
    }

    /* ───────────── #10373: analyze_window with snapshots but no tempdb samples ───────────── */

    private static HotspotPayloads.TempDbQuerySnapshotRow OneSnapshot(DateTime at) =>
        new(at, 77, "AppDb", "user", "host", "app", "running", "PAGELATCH_UP", null, 8000, 2000, 400, 500, 50, 1, "0xHASH", "SELECT 1");

    [Fact]
    public void AnalyzeWindow_NoTempDbSamples_AnswersSharedStatusWord_AndNullFlags()
    {
        var start = AnchorEnd.AddMinutes(-15);

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 20,
            [], [], [], [], [OneSnapshot(start.AddMinutes(3))], [],
            earliestTempDbUtc: null, earliestQuerySnapshotUtc: start.AddHours(-12));

        var summary = obj["summary"]!.AsObject();
        Assert.Equal("unavailable", summary["data_status"]!.GetValue<string>());
        Assert.Null(summary["version_store_elevated"]);
        Assert.Null(summary["data_growth_will_fail"]);
        Assert.Null(summary["log_growth_will_fail"]);
        Assert.True(summary.ContainsKey("version_store_elevated"));
        Assert.True(summary.ContainsKey("data_growth_will_fail"));
    }

    [Fact]
    public void AnalyzeWindow_SamplesButNoFileSnapshot_GrowthFlagsAreNullAndVersionStoreIsAnswered()
    {
        var start = AnchorEnd.AddMinutes(-15);
        var samples = new[] { Sample(start.AddMinutes(3), reservedMb: 500, unallocatedMb: 500, versionStoreMb: 10) };

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 20,
            samples, [], [], [], [], [],
            earliestTempDbUtc: start.AddHours(-12), earliestQuerySnapshotUtc: start.AddHours(-12));

        var summary = obj["summary"]!.AsObject();
        Assert.Null(summary["data_growth_will_fail"]);
        Assert.Null(summary["log_growth_will_fail"]);
        Assert.False(summary["version_store_elevated"]!.GetValue<bool>());
        Assert.Null(summary["data_status"]);
    }

    [Fact]
    public void AnalyzeWindow_WithFileSnapshot_GrowthFlagsAreAnsweredByTheAlertRule()
    {
        var start = AnchorEnd.AddMinutes(-15);
        var samples = new[] { Sample(start.AddMinutes(3), reservedMb: 500, unallocatedMb: 500) };
        var files = new[] { GrowthFile("tempdev", 1, 1000, stepMb: 256, maxMb: 1024, volumeFreeMb: 500) };

        var obj = HotspotPayloads.BuildAnalyzeWindowTempDbObject(
            "TestServer", start, AnchorEnd, sessionId: null, focus: "BOTH", bucketMinutes: 1, top: 20,
            samples, [], files, [], [], [],
            earliestTempDbUtc: start.AddHours(-12), earliestQuerySnapshotUtc: start.AddHours(-12));

        var summary = obj["summary"]!.AsObject();
        Assert.False(summary["data_growth_will_fail"]!.GetValue<bool>());
        Assert.False(summary["log_growth_will_fail"]!.GetValue<bool>());
    }

    /* ───────────── #10373: episodes and auto-analyze windows ───────────── */

    [Fact]
    public void MergedEpisode_LongerThanMaxMergedEpisodeMinutes_SplitsIntoBoundedEpisodes()
    {
        var start = AnchorEnd.AddHours(-12);
        var samples = Enumerable.Range(0, 144)
            .Select(k => Sample(start.AddMinutes(k * 5 + 2), reservedMb: 920, unallocatedMb: 80))
            .ToList();

        var (buckets, total) = HotspotPayloads.ScoreTempDbHotspotsWithTotal(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        Assert.Equal(2, total);
        Assert.Equal(2, buckets.Count);
        Assert.All(buckets, b =>
        {
            Assert.True((b.BucketEndUtc - b.BucketStartUtc).TotalMinutes <= HotspotPayloads.MaxMergedEpisodeMinutes);
            Assert.Equal(72, b.DurationBuckets);
        });
        Assert.NotEqual(buckets[0].BucketStartUtc, buckets[1].BucketStartUtc);
    }

    [Fact]
    public void AutoAnalyzeWindow_LongEpisode_IsCappedAroundThePeakBucket()
    {
        var start = AnchorEnd.AddMinutes(-300);
        var samples = Enumerable.Range(0, 60)
            .Select(k => Sample(start.AddMinutes(k * 5 + 2), reservedMb: k == 30 ? 950 : 700, unallocatedMb: k == 30 ? 50 : 300))
            .ToList();

        var buckets = HotspotPayloads.ScoreTempDbHotspots(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "DATA", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);
        var episode = Assert.Single(buckets);
        Assert.Equal(60, episode.DurationBuckets);

        var window = HotspotPayloads.ComputeAutoAnalyzeWindow(episode);

        Assert.True(window.Capped);
        Assert.Equal((episode.PaddedEndUtc - episode.PaddedStartUtc).TotalMinutes, window.EpisodeMinutes, 3);
        Assert.Equal(HotspotPayloads.MaxAutoAnalyzeMinutes, (window.EndUtc - window.StartUtc).TotalMinutes, 3);
        var peakMid = episode.PeakBucketStartUtc!.Value.AddMinutes(2.5);
        Assert.True(window.StartUtc <= peakMid && peakMid <= window.EndUtc, "the capped window must hold the peak bucket");

        var json = HotspotPayloads.BuildFindHotspotsEnvelope(
            "tempdb", "TestServer", start, AnchorEnd, start.AddHours(-12), bucketMinutes: 5, focus: "DATA",
            totalTempDbSnapshots: samples.Count, snapshotsWithLogHolder: 0, nearestDbSizeStatsUtc: null, buckets,
            embeddedWindowAnalysis: new System.Text.Json.Nodes.JsonObject { ["area"] = "tempdb" },
            autoAnalyzeWindowCapped: window.Capped, autoAnalyzeEpisodeMinutes: window.EpisodeMinutes);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.GetProperty("auto_analyze_window_capped").GetBoolean());
        Assert.Equal(302.0, doc.RootElement.GetProperty("auto_analyze_episode_minutes").GetDouble(), 1);
    }

    [Fact]
    public void AutoAnalyzeWindow_PeakNearEdge_ClampsToThePaddedEpisode_AndShortEpisodeIsNotCapped()
    {
        HotspotPayloads.TempDbHotspotBucket Episode(DateTime padStart, DateTime padEnd, DateTime peakStart) => new(
            padStart.AddMinutes(1), padEnd.AddMinutes(-1), padStart, padEnd, 50, new Dictionary<string, int>(), 10, 10, 100, 10, 900, 10,
            null, null, null, 4, false, null, PeakBucketStartUtc: peakStart, PeakBucketEndUtc: peakStart.AddMinutes(5));

        var padStart = AnchorEnd.AddMinutes(-200);

        var early = HotspotPayloads.ComputeAutoAnalyzeWindow(Episode(padStart, AnchorEnd, padStart.AddMinutes(2)));
        Assert.True(early.Capped);
        Assert.Equal(padStart, early.StartUtc);
        Assert.Equal(padStart.AddMinutes(HotspotPayloads.MaxAutoAnalyzeMinutes), early.EndUtc);

        var late = HotspotPayloads.ComputeAutoAnalyzeWindow(Episode(padStart, AnchorEnd, AnchorEnd.AddMinutes(-3)));
        Assert.True(late.Capped);
        Assert.Equal(AnchorEnd, late.EndUtc);
        Assert.Equal(AnchorEnd.AddMinutes(-HotspotPayloads.MaxAutoAnalyzeMinutes), late.StartUtc);

        var shortPad = AnchorEnd.AddMinutes(-30);
        var uncapped = HotspotPayloads.ComputeAutoAnalyzeWindow(Episode(shortPad, AnchorEnd, shortPad.AddMinutes(10)));
        Assert.False(uncapped.Capped);
        Assert.Equal(shortPad, uncapped.StartUtc);
        Assert.Equal(AnchorEnd, uncapped.EndUtc);
    }

    /* ───────────── #10373: minors ───────────── */

    [Fact]
    public void EmbeddedWindowAnalysis_OverBudget_CoarsensCapacityTimelineAndKeepsTheNewestPoint()
    {
        var timeline = new System.Text.Json.Nodes.JsonArray();
        for (int i = 0; i < 200; i++)
        {
            /* Free space is flat except at t=101, the one low point. An odd index is a position a plain drop-every-second-point thin
               removes, so it survives every halving only when the worse point of each pair is kept. */
            timeline.Add(new System.Text.Json.Nodes.JsonObject { ["t"] = i, ["unallocated_mb"] = i == 101 ? 5.0 : 500.0, ["pad"] = "xxxxxxxxxxxxxxxxxxxx" });
        }

        var embedded = new System.Text.Json.Nodes.JsonObject { ["area"] = "tempdb", ["capacity_timeline"] = timeline };

        var json = HotspotPayloads.BuildFindHotspotsEnvelope(
            "tempdb", "TestServer", AnchorEnd.AddHours(-1), AnchorEnd, AnchorEnd.AddHours(-12), bucketMinutes: 5, focus: "BOTH",
            totalTempDbSnapshots: 0, snapshotsWithLogHolder: 0, nearestDbSizeStatsUtc: null, [],
            embeddedWindowAnalysis: embedded, budgetBytes: 3500);

        Assert.True(Encoding.UTF8.GetByteCount(json) <= 3500);
        using var doc = JsonDocument.Parse(json);
        var kept = doc.RootElement.GetProperty("window_analysis").GetProperty("capacity_timeline")
            .EnumerateArray().Select(e => e.GetProperty("t").GetInt32()).ToList();
        Assert.NotEmpty(kept);
        Assert.Equal(199, kept[^1]);
        Assert.Equal(0, kept[0]);
        Assert.True(kept.Count < 200);
        Assert.Contains(101, kept);
    }

    [Fact]
    public void EmbeddedWindowAnalysis_OverBudget_LogFocusKeepsTheLogUsedPeakTheFreeSpaceRuleWouldDrop()
    {
        var timeline = new System.Text.Json.Nodes.JsonArray();
        for (int i = 0; i < 200; i++)
        {
            /* Free space dips at t=100 and the log peaks at t=101. They share a pair, so the free-space rule keeps 100 and drops 101.
               Under focus LOG the log-used peak is the measure, so 101 must survive every halving. */
            timeline.Add(new System.Text.Json.Nodes.JsonObject
            {
                ["t"] = i,
                ["unallocated_mb"] = i == 100 ? 5.0 : 500.0,
                ["peak_log_used_percent"] = i == 101 ? 99.0 : 10.0,
            });
        }

        var embedded = new System.Text.Json.Nodes.JsonObject { ["area"] = "tempdb", ["capacity_timeline"] = timeline };

        var json = HotspotPayloads.BuildFindHotspotsEnvelope(
            "tempdb", "TestServer", AnchorEnd.AddHours(-1), AnchorEnd, AnchorEnd.AddHours(-12), bucketMinutes: 5, focus: "LOG",
            totalTempDbSnapshots: 0, snapshotsWithLogHolder: 0, nearestDbSizeStatsUtc: null, [],
            embeddedWindowAnalysis: embedded, budgetBytes: 3500);

        Assert.True(Encoding.UTF8.GetByteCount(json) <= 3500);
        using var doc = JsonDocument.Parse(json);
        var kept = doc.RootElement.GetProperty("window_analysis").GetProperty("capacity_timeline")
            .EnumerateArray().Select(e => e.GetProperty("t").GetInt32()).ToList();
        Assert.NotEmpty(kept);
        Assert.Equal(199, kept[^1]);
        Assert.True(kept.Count < 200);
        Assert.Contains(101, kept);
    }

    [Fact]
    public void FindHotspots_LogGrowthAcrossBucketEdge_CountsWhenTheBucketHasOneSample()
    {
        var start = AnchorEnd.AddMinutes(-20);
        var samples = new[]
        {
            Sample(start.AddMinutes(3), logTotalMb: 1000, logUsedPct: 90),
            Sample(start.AddMinutes(8), logTotalMb: 1500, logUsedPct: 90),
        };

        var (buckets, total) = HotspotPayloads.ScoreTempDbHotspotsWithTotal(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        Assert.Equal(1, total);
        var b = Assert.Single(buckets);
        Assert.Equal(500.0, b.LogGrowthMb);
    }

    [Fact]
    public void FindHotspots_LogGrowthAcrossACollectionHole_IsNotCreditedToTheFirstBucketAfterIt()
    {
        /* #10373: grouped holds only buckets with samples, so the carried log size must not span an outage. The second sample is
           four bucket widths after the first, with empty buckets between, and the log grew while nothing was collected. */
        var start = AnchorEnd.AddMinutes(-60);
        var samples = new[]
        {
            Sample(start.AddMinutes(3), logTotalMb: 1000, logUsedPct: 10, logUsedMb: 100),
            Sample(start.AddMinutes(33), logTotalMb: 1500, logUsedPct: 10, logUsedMb: 150),
        };

        var (buckets, total) = HotspotPayloads.ScoreTempDbHotspotsWithTotal(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        Assert.Equal(0, total);
        Assert.Empty(buckets);
    }

    [Fact]
    public void FindHotspots_LogGrowthWithACollectionCadenceJustOverTheBucketWidth_StillCountsInEachBucket()
    {
        /* #10373: the Low-Impact schedule collects every 5 minutes, equal to the default 5-minute bucket, and jitter puts about half
           the gaps over one width. Samples 301 seconds apart land one per bucket, so the growth can only come from the carry. */
        var start = AnchorEnd.AddMinutes(-60);
        var samples = new[]
        {
            Sample(start.AddSeconds(60), logTotalMb: 1000, logUsedPct: 10, logUsedMb: 100),
            Sample(start.AddSeconds(60 + 301), logTotalMb: 1100, logUsedPct: 10, logUsedMb: 110),
            Sample(start.AddSeconds(60 + 602), logTotalMb: 1200, logUsedPct: 10, logUsedMb: 120),
        };

        var (buckets, total) = HotspotPayloads.ScoreTempDbHotspotsWithTotal(
            samples, [], start, AnchorEnd, bucketMinutes: 5, focus: "LOG", padMinutes: 1,
            dataPressureFreePct: 50, logPressureFreePct: 50, top: 20);

        /* The two qualifying buckets are contiguous, so they merge into one span that sums both 100 MB growths. */
        Assert.Equal(1, total);
        var b = Assert.Single(buckets);
        Assert.Equal(200.0, b.LogGrowthMb);
    }
}
