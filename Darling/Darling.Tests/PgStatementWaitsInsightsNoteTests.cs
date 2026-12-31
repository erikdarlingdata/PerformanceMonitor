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
using System.Text.Json;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055: <c>get_pg_top_queries</c> says when Performance Insights holds the window's waits. Its rows are keyed by Performance Insights' own statement id, which is not a
/// queryid, so they never join to a statement row. The answer's per-statement waits stay the sampler's alone, and <c>waits_source.performance_insights</c> names the case:
/// <c>not_joined</c> when it has rows in the window, <c>permissions</c> or <c>off</c> from its newest run, null when it claims nothing. The note no longer says
/// <c>get_pg_wait_sampling</c> "reads the same rows" when that tool answers from Performance Insights instead.
/// </summary>
public sealed class PgStatementWaitsInsightsNoteTests
{
    private const long QueryId = 3301;

    private static string Json(bool? insightsRows, string? latestStatus = null, bool pastRange = false)
    {
        var row = new DarlingPgStatementReader.PgStatementRow(
            QueryId: QueryId, DatabaseId: 16384, Calls: 100, TotalExecTimeMs: 5000, RowsReturned: 250, MaxExecTimeMs: 91.5,
            SharedBlocksHit: 10, SharedBlocksRead: 5, StorageBlocksRead: 3, OrcacheBlocksHit: 2, TempBlocksRead: 0, TempBlocksWritten: 0,
            WalBytes: 4096, MaxPeakMemBytes: 2097152, QueryText: "SELECT 1");
        var page = new DarlingPgStatementReader.PgTopQueriesPage([row], row.TotalExecTimeMs);
        var byQuery = new Dictionary<long, List<DarlingPgWaitSamplingReader.StatementWait>>
        {
            [QueryId] = [new("Lock", "relation", 30)],
        };
        return DarlingMcpPgStatementTools.BuildTopQueriesJson(
            "pg-target-01", 24, page, 20,
            statementWaits: new DarlingPgWaitSamplingReader.StatementWaitsRead("ok", "service_sampled", byQuery, InsightsRows: insightsRows),
            insightsLatestStatus: latestStatus, pastRange: pastRange);
    }

    private static JsonElement Source(string json) => JsonDocument.Parse(json).RootElement.GetProperty("waits_source").Clone();

    [Fact]
    public void PerformanceInsightsRowsInTheWindow_ReadNotJoined_AndTheWaitsStayTheSamplers()
    {
        var json = Json(insightsRows: true);
        var source = Source(json);

        Assert.Equal("sampler", source.GetProperty("source").GetString());
        var insights = source.GetProperty("performance_insights");
        Assert.Equal("not_joined", insights.GetProperty("status").GetString());
        Assert.Contains("carries each row's queryid", insights.GetProperty("note").GetString());
        Assert.DoesNotContain("reads the same rows", source.GetProperty("note").GetString());

        var row = JsonDocument.Parse(json).RootElement.GetProperty("queries")[0];
        Assert.Equal(30, row.GetProperty("waits_samples").GetInt64());
    }

    [Fact]
    public void NoPerformanceInsightsRows_ClaimNothingAboutIt_AndTheSameRowsClauseIsMadeOnlyWhenTheProbeSawNone()
    {
        foreach (var insightsRows in new bool?[] { null, false })
        {
            var source = Source(Json(insightsRows));
            Assert.Equal(JsonValueKind.Null, source.GetProperty("performance_insights").ValueKind);
            Assert.Equal("sampler", source.GetProperty("source").GetString());
        }

        Assert.Contains("reads the same rows", Source(Json(insightsRows: false)).GetProperty("note").GetString());
        Assert.DoesNotContain("reads the same rows", Source(Json(insightsRows: null)).GetProperty("note").GetString());
    }

    [Theory]
    [InlineData("PERMISSIONS", "permissions", "pi:DescribeDimensionKeys")]
    [InlineData("EXTENSION_MISSING", "off", "Performance Insights is off")]
    [InlineData("PERMISSIONS", "permissions", "were not read in this range: the monitoring role lacked pi:DescribeDimensionKeys", true)]
    [InlineData("EXTENSION_MISSING", "off", "were not read in this range: Performance Insights was off", true)]
    public void AWindowWithNoPerformanceInsightsRows_SaysWhatItsNewestRunFound(string latest, string status, string noteHas, bool pastRange = false)
    {
        var insights = Source(Json(insightsRows: false, latestStatus: latest, pastRange)).GetProperty("performance_insights");
        Assert.Equal(status, insights.GetProperty("status").GetString());
        var note = insights.GetProperty("note").GetString()!;
        Assert.Contains(noteHas, note);
        Assert.Equal(!pastRange, note.Contains(" are not read", StringComparison.Ordinal));
        Assert.Equal(!pastRange, note.Contains(" lacks ", StringComparison.Ordinal) || note.Contains(" is off", StringComparison.Ordinal));
    }

    [Fact]
    public void ASuccessfulOrUnknownRun_WithNoRows_ClaimsNothing()
    {
        Assert.Equal(JsonValueKind.Null, Source(Json(insightsRows: false, latestStatus: "SUCCESS")).GetProperty("performance_insights").ValueKind);
        Assert.Equal(JsonValueKind.Null, Source(Json(insightsRows: null, latestStatus: null)).GetProperty("performance_insights").ValueKind);
    }
}
