/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11216: a collection time in an MCP reply is a UTC instant that ends in Z, beside <c>sqlserver_start_time</c>. A stored
/// <c>DateTime</c> reads back with <c>Kind=Unspecified</c>, and a plain "o" wrote no zone for it, so a reader could take the
/// text for local time.
/// </summary>
public sealed class McpUtcInstantTests
{
    private static readonly DateTime StoredUnspecified = new(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Unspecified);
    private static readonly DateTime ExpectedUtc = new(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);

    private static void AssertUtcInstant(JsonElement value)
    {
        Assert.Equal(JsonValueKind.String, value.ValueKind);
        var text = value.GetString()!;
        Assert.EndsWith("Z", text, StringComparison.Ordinal);
        var parsed = DateTimeOffset.Parse(text, CultureInfo.InvariantCulture);
        Assert.Equal(TimeSpan.Zero, parsed.Offset);
        Assert.Equal(ExpectedUtc, parsed.UtcDateTime);
    }

    [Fact]
    public void FormatUtcInstant_GivesOneText_ForAnUnspecifiedAndAUtcKindOfTheSameInstant()
    {
        var unspecified = McpHelpers.FormatUtcInstant(StoredUnspecified);
        var utc = McpHelpers.FormatUtcInstant(DateTime.SpecifyKind(StoredUnspecified, DateTimeKind.Utc));

        Assert.Equal(utc, unspecified);
        Assert.EndsWith("Z", unspecified, StringComparison.Ordinal);
        Assert.Null(McpHelpers.FormatUtcInstant((DateTime?)null));
    }

    [Fact]
    public void GetServerProperties_CapturedAt_IsAUtcInstantEndingInZ_WhenTheStoredTimeIsUnspecified()
    {
        var row = new ServerPropertiesRow
        {
            Edition = "Enterprise Edition (64-bit)",
            ProductVersion = "16.0.1000.6",
            ProductLevel = "RTM",
            EngineEdition = 3,
            CpuCount = 8,
            CollectionTime = StoredUnspecified,
            UtcOffsetMinutes = -300,
        };

        var json = JsonDocument.Parse(McpServerInfoTools.ServerPropertiesPayload("Srv", row)).RootElement;

        AssertUtcInstant(json.GetProperty("captured_at"));
    }

    [Fact]
    public void GetServerSummary_CapturedAtStampsAndLastCollection_AreUtcInstantsEndingInZ()
    {
        var summary = new ServerSummaryItem
        {
            CpuCollectionTime = StoredUnspecified,
            MemoryCollectionTime = StoredUnspecified,
            LastCollectionTime = StoredUnspecified,
        };

        var json = JsonDocument.Parse(McpHealthTools.ServerSummaryPayload("Srv", summary)).RootElement;

        AssertUtcInstant(json.GetProperty("cpu_captured_at"));
        AssertUtcInstant(json.GetProperty("memory_captured_at"));
        AssertUtcInstant(json.GetProperty("last_collection"));
    }

    /// <summary>#11487: the duration trends' effective_start, each point's time and each discontinuity's at are UTC instants ending in Z.</summary>
    [Fact]
    public void GetQueryDurationTrend_EffectiveStartPointTimeAndDiscontinuity_AreUtcInstantsEndingInZ()
    {
        var points = new List<QueryTrendPoint>
        {
            new() { CollectionTime = StoredUnspecified, Value = 1.5, ExecutionCount = 3, ExecutionsPerSecond = 0.5 },
        };
        var discontinuities = new List<BaselineDiscontinuity> { new(StoredUnspecified, "restart", "the server restarted") };
        var startUtc = DateTime.SpecifyKind(StoredUnspecified.AddHours(-1), DateTimeKind.Utc);
        var endUtc = DateTime.SpecifyKind(StoredUnspecified.AddHours(1), DateTimeKind.Utc);

        var json = JsonDocument.Parse(McpQueryTools.SerializeTrend(
            "Srv", 1, startUtc, endUtc, points, new McpQueryTools.TrendGrain("raw", null, null), discontinuities, null)).RootElement;

        AssertUtcInstant(json.GetProperty("effective_start"));
        AssertUtcInstant(json.GetProperty("trend")[0].GetProperty("time"));
        AssertUtcInstant(json.GetProperty("discontinuities")[0].GetProperty("at"));
    }

    /// <summary>#11487: get_current_waits_trend's two series carry collection_time as a UTC instant ending in Z.</summary>
    [Fact]
    public void GetCurrentWaitsTrend_RowCollectionTimes_AreUtcInstantsEndingInZ()
    {
        var json = JsonDocument.Parse(TrendPayloads.CurrentWaitsTrend(
            new Dictionary<string, object?>(),
            new[] { new CurrentWaitsWaitPoint(StoredUnspecified, "CXPACKET", 10, 20, 3) },
            new[] { new CurrentWaitsBlockedPoint(StoredUnspecified, "Db1", 1.5, 2, 3) },
            5, false, 100)).RootElement;

        AssertUtcInstant(json.GetProperty("waiting_tasks")[0].GetProperty("collection_time"));
        AssertUtcInstant(json.GetProperty("blocked_sessions")[0].GetProperty("collection_time"));
    }

    /// <summary>#11487: get_collection_health's partial rows (the ones that need a look) and the skipped-cycles block print every time with the Z, as the full rows do.</summary>
    [Fact]
    public void GetCollectionHealth_PartialRowTimesAndSkippedCyclesLastAt_AreUtcInstantsEndingInZ()
    {
        var row = JsonSerializer.SerializeToElement(McpHealthTools.PartialCollectionHealthRow(
            new CollectorHealthRow
            {
                CollectorName = "query_stats", LastSuccessTime = StoredUnspecified, LastErrorTime = StoredUnspecified, LastDeniedTime = StoredUnspecified,
            }, null), McpHelpers.JsonOptions);
        var skipped = JsonSerializer.SerializeToElement(McpHealthTools.SkippedCyclesBlock(
            new SkippedCycleSummary { Count = 1, LastAtUtc = StoredUnspecified }), McpHelpers.JsonOptions);

        var wholeSecond = DateTime.SpecifyKind(StoredUnspecified, DateTimeKind.Unspecified).AddMilliseconds(-StoredUnspecified.Millisecond);
        foreach (var key in new[] { "last_success", "last_error_at", "last_denied_at" })
        {
            var text = row.GetProperty(key).GetString()!;
            Assert.EndsWith("Z", text, StringComparison.Ordinal);
            Assert.Equal(wholeSecond, DateTimeOffset.Parse(text, CultureInfo.InvariantCulture).UtcDateTime);
        }

        AssertUtcInstant(skipped.GetProperty("last_at"));
    }
}
