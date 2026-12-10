/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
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
}
