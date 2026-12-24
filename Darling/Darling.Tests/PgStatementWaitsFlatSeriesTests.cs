/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12055: a statement whose sampled wait counts stayed flat across the window comes back from the read with events of 0 samples. Its total is 0, and the
/// share (samples / total) was 0 / 0, NaN, which the tool's JSON options cannot write: the whole <c>get_pg_top_queries</c> reply failed. Such a statement
/// reads <c>no_samples</c>, the state a statement the sampler never saw already has.
/// </summary>
public sealed class PgStatementWaitsFlatSeriesTests
{
    private const long FlatQueryId = 2201;
    private const long MovingQueryId = 2202;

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

    [Fact]
    public void AStatementWhoseEventsAllHaveNoSamples_ReadsNoSamples_AndTheReplyStillSerializes()
    {
        var rows = new[] { FlatQueryId, MovingQueryId }.Select(Row).ToList();
        var page = new DarlingPgStatementReader.PgTopQueriesPage(rows, rows.Sum(r => r.TotalExecTimeMs));
        var byQuery = new Dictionary<long, List<DarlingPgWaitSamplingReader.StatementWait>>
        {
            [FlatQueryId] =
            [
                new("Lock", "relation", 0),
                new("IO", "DataFileRead", 0),
            ],
            [MovingQueryId] =
            [
                new("Lock", "relation", 30),
                new("Timeout", "PgSleep", 0),
            ],
        };

        var json = DarlingMcpPgStatementTools.BuildTopQueriesJson(
            "pg-target-01", 24, page, 20, statementWaits: new DarlingPgWaitSamplingReader.StatementWaitsRead("ok", "service_sampled", byQuery));

        var queries = JsonDocument.Parse(json).RootElement.GetProperty("queries").EnumerateArray().ToArray();
        var flat = queries.Single(q => q.GetProperty("queryid").GetString() == FlatQueryId.ToString());
        Assert.Equal(JsonValueKind.Null, flat.GetProperty("waits").ValueKind);
        Assert.Equal(JsonValueKind.Null, flat.GetProperty("waits_samples").ValueKind);
        Assert.Equal("no_samples", flat.GetProperty("waits_status").GetString());

        /* The statement that did move keeps only the event that moved, at its whole share. */
        var moving = queries.Single(q => q.GetProperty("queryid").GetString() == MovingQueryId.ToString());
        Assert.Equal("ok", moving.GetProperty("waits_status").GetString());
        Assert.Equal(30, moving.GetProperty("waits_samples").GetInt64());
        var waits = moving.GetProperty("waits").EnumerateArray().ToArray();
        Assert.Single(waits);
        Assert.Equal(100.0, waits[0].GetProperty("pct_of_statement_samples").GetDouble());
    }
}
