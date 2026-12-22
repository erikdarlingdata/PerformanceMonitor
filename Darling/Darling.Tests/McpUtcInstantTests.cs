// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Globalization;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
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

    /// <summary>#11469: a fleet card's deadlock_last_seen (a stored, Unspecified time) is a UTC instant ending in Z, beside its last_collection.</summary>
    [Fact]
    public void GetFleetOverview_ACardsDeadlockLastSeen_IsAUtcInstantEndingInZ()
    {
        var card = new FleetServerCard
        {
            ServerId = 1,
            DisplayName = "target-a",
            ServerName = "target-a",
            LastCollectionTime = StoredUnspecified,
            DeadlockLastSeen = StoredUnspecified,
        };

        var rollup = DarlingFleetReader.BuildRollup(new[] { card }, StoredUnspecified, StoredUnspecified.AddHours(-1), StoredUnspecified);
        var json = JsonDocument.Parse(JsonSerializer.Serialize(rollup, DarlingFleetReader.JsonOptions)).RootElement;
        var expected = new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);

        AssertUtcInstant(json.GetProperty("cards")[0].GetProperty("deadlock_last_seen"), expected);
    }

    /// <summary>#11469: get_store_checkpoints' hourly rollup start is a UTC instant ending in Z.</summary>
    [Fact]
    public void GetStoreCheckpoints_HourStart_IsAUtcInstantEndingInZ()
    {
        var hour = new DarlingStoreCheckpointReader.Hour { HourStart = StoredUnspecified };

        var json = JsonSerializer.SerializeToElement(hour, McpHelpers.JsonOptions);

        AssertUtcInstant(json.GetProperty("hour_start"), new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc));
    }

    /// <summary>#11469: get_collection_health's partial rows print every time with the Z, as the full rows do.</summary>
    [Fact]
    public void WholeSecond_OfAStoredTime_EndsInZ()
    {
        Assert.Equal("2026-09-05T12:30:15Z", DarlingMcpDataTools.WholeSecond(StoredUnspecified));
        Assert.Null(DarlingMcpDataTools.WholeSecond(null));
    }

    /// <summary>#11469: the shared trend point stamp (the Performance-Trends and PostgreSQL trend reads) is a UTC instant ending in Z.</summary>
    [Fact]
    public void GetCurrentWaitsTrend_RowCollectionTimes_AreUtcInstantsEndingInZ()
    {
        var json = JsonDocument.Parse(TrendPayloads.CurrentWaitsTrend(
            new System.Collections.Generic.Dictionary<string, object?>(),
            new[] { new CurrentWaitsWaitPoint(StoredUnspecified, "CXPACKET", 10, 20, 3) },
            new[] { new CurrentWaitsBlockedPoint(StoredUnspecified, "Db1", 1.5, 2, 3) },
            5, false, 100)).RootElement;
        var expected = new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);

        AssertUtcInstant(json.GetProperty("waiting_tasks")[0].GetProperty("collection_time"), expected);
        AssertUtcInstant(json.GetProperty("blocked_sessions")[0].GetProperty("collection_time"), expected);
    }

    /// <summary>#11922: list_custom_views, get_custom_view and the custom alert rule reads stamp created_at, updated_at and last_fired from
    /// timestamp columns, which come back Unspecified, so each needs the Z.</summary>
    [Fact]
    public void CustomViewAndRuleReads_CreatedUpdatedAndLastFired_AreUtcInstantsEndingInZ()
    {
        var expected = new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc);
        var view = new CustomView(7, "v", "{}", null, 1, StoredUnspecified, StoredUnspecified, "me", null, false, "me", true);
        var summary = new CustomViewSummary(7, "v", null, 1, StoredUnspecified, "me", null, null, false, "me", true);
        var rule = new CustomAlertRule(3, "r", "{}", null, true, 1, StoredUnspecified, StoredUnspecified, "me");
        var ruleSummary = new CustomAlertRuleSummary(3, "r", null, true, 1, StoredUnspecified, "me", StoredUnspecified);

        var full = JsonDocument.Parse(DarlingWebEndpoints.BuildFullViewNode(view).ToJsonString()).RootElement;
        AssertUtcInstant(full.GetProperty("created_at"), expected);
        AssertUtcInstant(full.GetProperty("updated_at"), expected);

        var listed = JsonDocument.Parse(DarlingWebEndpoints.BuildSummariesNode(new[] { summary }).ToJsonString()).RootElement[0];
        AssertUtcInstant(listed.GetProperty("updated_at"), expected);

        var fullRule = JsonDocument.Parse(DarlingWebEndpoints.BuildFullRuleNode(rule).ToJsonString()).RootElement;
        AssertUtcInstant(fullRule.GetProperty("created_at"), expected);
        AssertUtcInstant(fullRule.GetProperty("updated_at"), expected);

        var listedRule = JsonDocument.Parse(DarlingWebEndpoints.BuildRuleSummariesNode(new[] { ruleSummary }).ToJsonString()).RootElement[0];
        AssertUtcInstant(listedRule.GetProperty("updated_at"), expected);
        AssertUtcInstant(listedRule.GetProperty("last_fired"), expected);
    }

    /// <summary>#11922: run_custom_view_panel stamps a row's bucket (a date_bin of a collection time) with the Z. A time column that is not
    /// the bucket keeps its bare text, because its zone depends on the source.</summary>
    [Fact]
    public void ComposePanelRow_BucketIsAUtcInstantEndingInZ_AndOtherTimeColumnsAreLeftAlone()
    {
        var bucket = ComposePanelRunner.BucketAwareJson("bucket", StoredUnspecified)!;
        AssertUtcInstant(JsonDocument.Parse(bucket.ToJsonString()).RootElement, new DateTime(2026, 9, 5, 12, 30, 15, 250, DateTimeKind.Utc));

        Assert.DoesNotContain("Z", ComposePanelRunner.BucketAwareJson("last_execution", StoredUnspecified)!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(42L, ComposePanelRunner.BucketAwareJson("bucket", 42L)!.GetValue<long>());
    }
}
