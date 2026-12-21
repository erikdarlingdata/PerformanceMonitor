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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12494: <c>pct_of_statement_samples</c> is a percent, 0 to 100, on both <c>get_pg_top_queries</c> and <c>get_pg_query_detail</c>. The detail read wrote a
/// fraction of 1 rounded to one decimal, so a statement whose every sample was one wait read 1 there and 100 in the list, and a 4% share read 0.
/// </summary>
public sealed class PgStatementWaitsShareScaleTests
{
    private const long QueryId = 3301;

    private static readonly DateTime Start = new(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);

    private static PgQueryDetailPart<T> Part<T>(string status, string? message, T value) => new(status, message, value);

    /// <summary>A detail whose waits part is ok and holds <paramref name="waits"/>. Every other part reads empty, so the reply carries only what a test sets.</summary>
    internal static PgQueryDetail DetailWith(PgQueryDetailWaits waits) => new(
        QueryId, null, Start, Start.AddHours(1), 5, PgQueryDetailStatus.Ok, null, null, null, false, [], 0,
        Part<(IReadOnlyList<DarlingPgTrendReader.PgQueryDurationTrendPoint>, IReadOnlyList<DarlingPgTrendReader.PgQueryResourceBucket>)>(PgQueryDetailStatus.Empty, "none", ([], [])),
        Part<PgQueryDetailWaits?>(PgQueryDetailStatus.Ok, null, waits),
        Part<PgQueryDetailKcache?>(PgQueryDetailStatus.Empty, "none", null),
        Part<IReadOnlyList<PgQueryDetailPlanShape>>(PgQueryDetailStatus.Empty, "none", []),
        [],
        Part<PgQueryDetailRegression?>(PgQueryDetailStatus.Empty, "none", null),
        Part<IReadOnlyList<DarlingPgPredicateStatsReader.PgPredicateStatRow>>(PgQueryDetailStatus.Empty, "none", []),
        Part<IReadOnlyList<PgQueryDetailFinding>>(PgQueryDetailStatus.Empty, "none", []));

    private static DarlingPgStatementReader.PgStatementRow Row(long queryId) =>
        new(
            QueryId: queryId,
            DatabaseId: 16384,
            Calls: 100,
            TotalExecTimeMs: 5000,
            RowsReturned: 250,
            MaxExecTimeMs: 91.5,
            SharedBlocksHit: 10,
            SharedBlocksRead: 5,
            StorageBlocksRead: 3,
            OrcacheBlocksHit: 2,
            TempBlocksRead: 0,
            TempBlocksWritten: 0,
            WalBytes: 4096,
            MaxPeakMemBytes: 2097152,
            QueryText: "SELECT 1");

    private static double[] Shares(JsonElement events) =>
        events.EnumerateArray().Select(e => e.GetProperty("pct_of_statement_samples").GetDouble()).ToArray();

    [Theory]
    [InlineData(3, new long[] { 3 }, new[] { 100.0 })]
    [InlineData(2, new long[] { 1, 1 }, new[] { 50.0, 50.0 })]
    [InlineData(100, new long[] { 4 }, new[] { 4.0 })]
    public void TheDetailWaitsShare_IsAPercentOfTheStatementsSamples(long totalSamples, long[] eventSamples, double[] expected)
    {
        var events = eventSamples.Select((n, i) => new DarlingPgWaitSamplingReader.StatementWait("IO", "Event" + i, n)).ToList();

        var json = DarlingMcpPgStatementTools.BuildQueryDetailJson("pg-target-01", 24, DetailWith(new PgQueryDetailWaits(totalSamples, events)));

        var waits = JsonDocument.Parse(json).RootElement.GetProperty("waits");
        Assert.Equal(expected, Shares(waits.GetProperty("events")));
    }

    [Fact]
    public void ForOneStatement_TheTopQueriesShareAndTheDetailShare_AreTheSameNumbers()
    {
        var byQuery = new Dictionary<long, List<DarlingPgWaitSamplingReader.StatementWait>>
        {
            [QueryId] =
            [
                new("Lock", "relation", 12),
                new("IO", "DataFileRead", 6),
                new("Timeout", "PgSleep", 2),
                new("LWLock", "WALWrite", 1),
            ],
        };
        var read = new DarlingPgWaitSamplingReader.StatementWaitsRead("ok", "service_sampled", byQuery);
        var page = new DarlingPgStatementReader.PgTopQueriesPage([Row(QueryId)], 5000);

        var top = JsonDocument.Parse(DarlingMcpPgStatementTools.BuildTopQueriesJson("pg-target-01", 24, page, 20, statementWaits: read))
            .RootElement.GetProperty("queries").EnumerateArray().Single().GetProperty("waits");

        /* The detail read builds its waits part from the same summary of the same read. */
        var summary = read.For(QueryId);
        var detailJson = DarlingMcpPgStatementTools.BuildQueryDetailJson("pg-target-01", 24, DetailWith(new PgQueryDetailWaits(summary.Samples ?? 0, summary.Top)));
        var detail = JsonDocument.Parse(detailJson).RootElement.GetProperty("waits").GetProperty("events");

        Assert.Equal(new[] { 57.1, 28.6, 9.5 }, Shares(top));
        Assert.Equal(Shares(top), Shares(detail));
    }
}
