/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7724: what an empty answer about an already-offline server says it was collected through. Both apps' offline answers use
/// <see cref="McpHelpers.OfflineReadAnswer"/>, so the window boundary is tested once, with no store.
/// </summary>
public sealed class OfflineEmptyAnswerBoundaryTests
{
    private const string Lead = "srv is offline: the store has had no successful collection from it since 2026-11-01 10:00 UTC, so nothing is arriving to read.";
    private const string DidNotRun = "The deadlocks collector did not run in this range, so nothing was watched.";

    private static readonly DateTime Newest = new(2026, 11, 1, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime WindowEnd = new(2026, 11, 5, 10, 0, 0, DateTimeKind.Utc);

    private static JsonObject? Answer(DateTime? newest, DateTime windowEnd, DateTime? windowStart, object? hints = null) =>
        McpHelpers.OfflineReadAnswer(Lead, newest, null, windowEnd, windowStart, JsonNode.Parse(McpHelpers.Status("empty", "No deadlocks found.", hints))!.AsObject());

    /// <summary>Only a window that holds the newest collection was collected through it.</summary>
    [Theory]
    [InlineData(1, false)]
    [InlineData(0, true)]
    [InlineData(-72 * 3600, true)]
    [InlineData(null, false)]
    public void TheWindowStart_DecidesWhetherTheAnswerSaysCollectedThrough(int? startOffsetSeconds, bool says)
    {
        var answer = Answer(Newest, WindowEnd, startOffsetSeconds is { } offset ? Newest.AddSeconds(offset) : null)!;

        Assert.Equal("unavailable", (string?)answer["status"]);
        Assert.Equal(Lead + " " + McpHelpers.ReadAnsweredOpening + "No deadlocks found.", (string?)answer["message"]);
        Assert.Equal(says ? "2026-11-01T10:00:00.0000000Z" : null, (string?)answer["collected_through"]);
        Assert.Equal(says ? "Nothing after the last collection at 2026-11-01T10:00:00Z is known." : null, (string?)answer["collected_through_note"]);
    }

    /// <summary>#13030: the newest collection can be another collector's, so the claim is the answer's own collector's.</summary>
    [Theory]
    [InlineData("not_watched", null, null)]
    [InlineData("every_run_failed", null, null)]
    [InlineData("partly_watched", "2026-11-01T07:00:00.0000000Z", "2026-11-01T07:00:00Z")]
    [InlineData("partly_watched", "2026-10-20T07:00:00.0000000Z", "2026-11-01T10:00:00Z")]
    [InlineData("partly_watched", "2026-11-01T11:00:00.0000000Z", "2026-11-01T10:00:00Z")]
    [InlineData("partly_watched", null, "2026-11-01T10:00:00Z")]
    [InlineData("all_clear", null, "2026-11-01T10:00:00Z")]
    public void TheAnswersOwnCollector_DecidesWhatIsClaimed(string state, string? effectiveEnd, string? through)
    {
        var answer = Answer(Newest, WindowEnd, Newest.AddDays(-3), new { window_state = state, effective_end = effectiveEnd, truncation_note = DidNotRun })!;

        Assert.Equal(through is null ? DidNotRun : $"Nothing after the last collection at {through} is known.", (string?)answer["collected_through_note"]);
        Assert.Equal(through is not null, answer.ContainsKey("collected_through"));
    }

    /// <summary>A window that ends at or before the newest collection lies inside collected history, so the read's own answer stands.</summary>
    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    public void WindowEndingAtOrBeforeTheNewestCollection_HasNoOfflineAnswer(int endOffsetSeconds) =>
        Assert.Null(Answer(Newest, Newest.AddSeconds(endOffsetSeconds), Newest.AddDays(-7)));

    [Fact]
    public void NoCollectionAtAll_IsOffline_AndNamesNoTime()
    {
        var answer = Answer(null, WindowEnd, WindowEnd.AddDays(-7))!;

        Assert.Equal("unavailable", (string?)answer["status"]);
        Assert.False(answer.ContainsKey("collected_through_note"));
    }

    [Theory]
    [InlineData("server_properties", "server_properties")]
    [InlineData("server_properties,query_store_health", "query_store_health")]
    [InlineData("server_properties,query_store_health,query_store", "query_store")]
    [InlineData("ag_replica_states,ag_database_replica_states", "ag_database_replica_states,ag_replica_states")]
    public void ASupportingCollector_IsKeptOnlyWhenItHoldsTheReadsData(string read, string kept)
    {
        var collectors = read.Split(',').ToHashSet();
        PerformanceMonitor.Collectors.CollectorWatchRules.KeepDataCollectors(collectors, "get_any_other_read");
        Assert.Equal(kept.Split(','), collectors.Order(StringComparer.Ordinal));
    }
}
