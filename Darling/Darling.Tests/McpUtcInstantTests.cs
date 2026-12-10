// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Globalization;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11216: a collection time in an MCP reply is a UTC instant that ends in Z, beside <c>sqlserver_start_time</c>. A stored
/// <c>DateTime</c> reads back with <c>Kind=Unspecified</c>, and a plain "o" wrote no zone for it, so a reader could take the
/// text for local time.
/// </summary>
public sealed class McpUtcInstantTests
{
    private static readonly DateTime StoredUnspecified = new(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Unspecified);

    private static void AssertUtcInstant(JsonElement value, DateTime expectedUtc)
    {
        Assert.Equal(JsonValueKind.String, value.ValueKind);
        var text = value.GetString()!;
        Assert.EndsWith("Z", text, StringComparison.Ordinal);
        var parsed = DateTimeOffset.Parse(text, CultureInfo.InvariantCulture);
        Assert.Equal(TimeSpan.Zero, parsed.Offset);
        Assert.Equal(expectedUtc, parsed.UtcDateTime);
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
        var row = new DarlingDataReader.ServerPropertiesReadRow(
            StoredUnspecified, "Enterprise Edition (64-bit)", "16.0.1000.6", "RTM", null,
            3, 8, 2, 65_536L, 1, 4, false, false, null, null, -300, null, null, null);

        var json = JsonDocument.Parse(DarlingMcpDataTools.ServerPropertiesPayload("Srv", row)).RootElement;

        AssertUtcInstant(json.GetProperty("captured_at"), new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc));
    }

    [Fact]
    public void GetFleetOverview_GeneratedAtAndACardsLastCollection_AreUtcInstantsEndingInZ()
    {
        var card = new FleetServerCard
        {
            ServerId = 1,
            DisplayName = "target-a",
            ServerName = "target-a",
            LastCollectionTime = StoredUnspecified,
        };

        var rollup = DarlingFleetReader.BuildRollup(
            new[] { card },
            StoredUnspecified,
            StoredUnspecified.AddHours(-1),
            StoredUnspecified);

        var json = JsonDocument.Parse(JsonSerializer.Serialize(rollup, DarlingFleetReader.JsonOptions)).RootElement;
        var expected = new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);

        AssertUtcInstant(json.GetProperty("generated_at"), expected);
        AssertUtcInstant(json.GetProperty("window_end"), expected);
        AssertUtcInstant(json.GetProperty("window_start"), expected.AddHours(-1));
        AssertUtcInstant(json.GetProperty("cards")[0].GetProperty("last_collection"), expected);
    }

    [Fact]
    public void GetChangeWatches_EveryInstant_IsAUtcInstantEndingInZ_WhenTheWatchTimesAreUnspecified()
    {
        var change = new ChangeWatchChange("k1", "config", StoredUnspecified.AddMinutes(-5), "max degree of parallelism 4 to 8");
        var watch = new ChangeWatchRow(
            Guid.NewGuid(), 1, "target-a", StoredUnspecified.AddMinutes(-5), StoredUnspecified, StoredUnspecified.AddHours(6),
            "closed", "improved", null, StoredUnspecified.AddHours(6), null, new[] { change });

        var json = JsonSerializer.SerializeToElement(DarlingMcpChangeWatchTools.WatchEntry(watch), McpHelpers.JsonOptions);
        var expected = new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);

        AssertUtcInstant(json.GetProperty("first_change_at"), expected.AddMinutes(-5));
        AssertUtcInstant(json.GetProperty("last_change_at"), expected);
        AssertUtcInstant(json.GetProperty("window_ends_at"), expected.AddHours(6));
        AssertUtcInstant(json.GetProperty("closed_at"), expected.AddHours(6));
        AssertUtcInstant(json.GetProperty("changes")[0].GetProperty("change_time"), expected.AddMinutes(-5));
    }

    [Fact]
    public void GetChangeWatches_ClosedAt_IsNull_WhenTheWatchIsOpen()
    {
        var watch = new ChangeWatchRow(
            Guid.NewGuid(), 1, "target-a", StoredUnspecified, StoredUnspecified, StoredUnspecified.AddHours(6),
            "open", null, null, null, null, Array.Empty<ChangeWatchChange>());

        var json = JsonSerializer.SerializeToElement(DarlingMcpChangeWatchTools.WatchEntry(watch), McpHelpers.JsonOptions);

        Assert.Equal(JsonValueKind.Null, json.GetProperty("closed_at").ValueKind);
    }

    [Fact]
    public void SuggestedRecord_ChangeTimeAndAppliedAt_AreUtcInstantsEndingInZ_WhenTheChangeTimeIsUnspecified()
    {
        var change = new ChangeWatchChange("k2", "plan_force", StoredUnspecified, "plan 7 forced for query 3 in db1", "db1", 3, 7);
        var entry = DarlingMcpAppliedChangesSection.SuggestionEntry(new PerfCastPlanForceCandidate(change, Guid.NewGuid(), "0xABCD"), "target-a");

        var json = JsonSerializer.SerializeToElement(entry, McpHelpers.JsonOptions);
        var expected = new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);

        AssertUtcInstant(json.GetProperty("change_time"), expected);
        AssertUtcInstant(json.GetProperty("record_args").GetProperty("applied_at"), expected);
    }
}
