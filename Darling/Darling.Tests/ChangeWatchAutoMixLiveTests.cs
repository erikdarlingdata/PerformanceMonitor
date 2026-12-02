/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.ChangeWatch;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.ChangeWatchLiveTests;

namespace Darling.Tests;

/// <summary>
/// #10246 part 1. A watch that mixes automatic plan correction with another change leaves the queries automatic plan correction acted on out of its duration
/// measure, and a request for a watch whose every change was made inside a declared change window (#9485) is held even when it opens after the window's tail.
/// </summary>
/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres (RunAsync), so the class is deliberately NOT [Collection("live-postgres")]. */
public sealed class ChangeWatchAutoMixLiveTests
{
    private static string AutoForce(string query, long id) =>
        $"plan {id} of query {query} in Sales: forced" + ChangeWatchPlanForcing.Suffix("AUTO");

    /// <summary>One Query Store row per ten minutes over an hour from <paramref name="windowStart"/>, six intervals of <paramref name="executionsPerInterval"/> executions.</summary>
    private static async Task SeedQueryStoreAsync(
        NpgsqlConnection c, DateTime windowStart, long queryId, string queryHash, long executionsPerInterval, long avgUs, CancellationToken ct)
    {
        for (var interval = 0; interval < 6; interval++)
        {
            var start = windowStart.AddMinutes(interval * 10);
            await SeedAsync(c, "query_store_stats", new Dictionary<string, object>
            {
                ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = ChangeWatchDetectionLiveTests.Naive(start.AddMinutes(10)), ["database_name"] = "Sales",
                ["query_id"] = queryId, ["query_hash"] = queryHash, ["plan_id"] = 1L, ["runtime_stats_interval_id"] = (long)interval + 1,
                ["first_execution_time"] = ChangeWatchDetectionLiveTests.Naive(start), ["execution_type_desc"] = "Regular", ["replica_role"] = "PRIMARY",
                ["interval_start_time_utc"] = ChangeWatchDetectionLiveTests.Naive(start), ["interval_end_time_utc"] = ChangeWatchDetectionLiveTests.Naive(start.AddMinutes(10)),
                ["execution_count"] = executionsPerInterval, ["avg_duration_us"] = (double)avgUs,
            }, ct);
        }
    }

    /// <summary>Plan cache rows (query_stats) for one query hash: 30 executions in the hour before <paramref name="change"/> at <paramref name="beforeUs"/>, 30 in the hour after at <paramref name="afterUs"/>.</summary>
    private static async Task SeedPlanCacheAsync(NpgsqlConnection c, DateTime change, string queryHash, long beforeUs, long afterUs, CancellationToken ct)
    {
        for (var i = 0; i < 6; i++)
        {
            foreach (var (at, avgUs) in new[] { (change.AddMinutes(-55 + (i * 8)), beforeUs), (change.AddMinutes(5 + (i * 8)), afterUs) })
            {
                await SeedAsync(c, "query_stats", new Dictionary<string, object>
                {
                    ["server_id"] = ServerId, ["server_name"] = ServerName, ["collection_time"] = ChangeWatchDetectionLiveTests.Naive(at), ["database_name"] = "Sales",
                    ["query_hash"] = queryHash, ["query_plan_hash"] = "0xP1", ["delta_execution_count"] = 5L, ["delta_elapsed_time"] = 5L * avgUs,
                }, ct);
            }
        }
    }

    /// <summary>
    /// A database-scoped configuration change plus a plan automatic plan correction forced. The queries read for the configuration change are the top queries
    /// by total duration. Query "0xA1" is the one automatic plan correction acted on (Query Store names it query 1) and doubles in both runs. Query "0xB2" is
    /// one it did not touch: it doubles only when <paramref name="otherQueryMoves"/>. On the old code the first run opened a request for "0xA1".
    /// </summary>
    [Theory]
    [InlineData(false, "flat", 0)]
    [InlineData(true, "request_opened", 1)]
    public async Task AMixedWatch_LeavesOutTheQueryAutomaticPlanCorrectionActedOn_FromTheTopQueries(bool otherQueryMoves, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedPlanCacheAsync(h.Connection, change, "0xA1", 1_000, 4_000, ct);
            await SeedPlanCacheAsync(h.Connection, change, "0xB2", 1_000, otherQueryMoves ? 4_000 : 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 1, "0xA1", 5, 1_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
            {
                new ChangeWatchChange($"database_scoped_config:Sales:MAXDOP:{change:O}", "database_scoped_config", change, "database Sales: MAXDOP changed from 0 to 4", "Sales"),
                new ChangeWatchChange("plan_force:snapshot:Sales:1:10:x", "plan_force", change.AddMinutes(5), AutoForce("1", 10), "Sales", 1, 10),
            }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("left out 1 query (query 1 in Sales)", json, StringComparison.Ordinal);
            Assert.Equal(otherQueryMoves, json.Contains("query_avg_duration_ms:Sales:0xB2", StringComparison.Ordinal));
            Assert.DoesNotContain("query_avg_duration_ms:Sales:0xA1", json, StringComparison.Ordinal);
        });
    }

    /// <summary>
    /// The other arm: a watch of plan changes alone measures the queries the changes name, from Query Store. Automatic plan correction forced query 1 (it doubles)
    /// and a person forced query 2, which doubles only when <paramref name="namedQueryMoves"/>. The query automatic plan correction acted on is not measured.
    /// </summary>
    [Theory]
    [InlineData(false, "flat", 0)]
    [InlineData(true, "request_opened", 1)]
    public async Task AWatchOfPlanChanges_LeavesOutTheQueryAutomaticPlanCorrectionActedOn_FromTheQueriesItNames(bool namedQueryMoves, string expectedResult, int expectedRequests)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var change = h.Now.AddMinutes(-90);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 1, "0xA1", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 1, "0xA1", 5, 4_000, ct);
            await SeedQueryStoreAsync(h.Connection, change.AddMinutes(-60), 2, "0xB2", 5, 1_000, ct);
            await SeedQueryStoreAsync(h.Connection, change, 2, "0xB2", 5, namedQueryMoves ? 4_000 : 1_000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, new[]
            {
                new ChangeWatchChange("plan_force:snapshot:Sales:1:10:x", "plan_force", change, AutoForce("1", 10), "Sales", 1, 10),
                new ChangeWatchChange("plan_force:snapshot:Sales:2:20:x", "plan_force", change.AddMinutes(5),
                    "plan 20 of query 2 in Sales: forced" + ChangeWatchPlanForcing.Suffix("MANUAL"), "Sales", 2, 20),
            }, ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(expectedRequests, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            Assert.Equal(expectedResult, await TextAsync(h.Connection, "SELECT result FROM config.change_watches", ct));
            var json = (await TextAsync(h.Connection, "SELECT result_json FROM config.change_watches", ct))!;
            Assert.Contains("left out 1 query (query 1 in Sales)", json, StringComparison.Ordinal);
            Assert.DoesNotContain("query_avg_duration_ms:Sales:1\"", json, StringComparison.Ordinal);
        });
    }

    private static async Task<long> AddWindowAsync(NpgsqlConnection connection, int[]? serverIds, DateTime startsAt, DateTime endsAt, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO config.investigation_change_windows (server_ids, starts_at, ends_at, reason, declared_by)
VALUES ($1, $2, $3, 'planned change', 'test')
RETURNING window_id", connection);
        command.Parameters.Add(new NpgsqlParameter<int[]?> { TypedValue = serverIds, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startsAt, DateTimeKind.Utc), NpgsqlDbType = NpgsqlDbType.TimestampTz });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endsAt, DateTimeKind.Utc), NpgsqlDbType = NpgsqlDbType.TimestampTz });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>
    /// The window runs from 140 to 120 minutes ago, so its tail ends 90 minutes ago, and the watch is judged long after that (the request opens "now").
    /// The first change was made 100 minutes ago, inside the tail. The second was made 95 minutes ago (inside) or 85 minutes ago (after the tail).
    /// </summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task AChangeWatchRequest_IsHeld_OnlyWhenEveryChangeWasMadeInsideADeclaredWindow(bool secondChangeInside, bool expectedHeld)
    {
        await RunAsync(true, async (h, ct) =>
        {
            var windowId = await AddWindowAsync(h.Connection, new[] { ServerId }, h.Now.AddMinutes(-140), h.Now.AddMinutes(-120), ct);
            var first = h.Now.AddMinutes(-100);
            await SeedWaitsAsync(h.Connection, first.AddMinutes(-60), 100, ct);
            await SeedWaitsAsync(h.Connection, first, 1000, ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, await OneChange(first, "max degree of parallelism"), ct);
            await h.Store.RecordChangesAsync(ServerId, ServerName, await OneChange(secondChangeInside ? h.Now.AddMinutes(-95) : h.Now.AddMinutes(-85), "cost threshold for parallelism"), ct);

            await h.NewPass().EvaluateDueAsync(ct);

            Assert.Equal(1, await CountAsync(h.Connection, "SELECT count(*) FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct));
            var held = await TextAsync(h.Connection, "SELECT held_window_id FROM config.investigation_requests WHERE trigger_kind = 'change_watch'", ct);
            Assert.Equal(expectedHeld ? windowId.ToString(System.Globalization.CultureInfo.InvariantCulture) : "", held);
        });
    }
}
