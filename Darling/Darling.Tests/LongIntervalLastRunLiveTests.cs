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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
/// <summary>#13428: the last run of a collector whose interval is longer than the connect-time look back.</summary>
public sealed class LongIntervalLastRunLiveTests
{
    private const int ServerId = 1342801;
    private const int Day = 1440;

    private static async Task ExecAsync(NpgsqlDataSource owner, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = owner.CreateCommand(sql);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ALastRunInsideTheInterval_IsFound_ByTheConnectReadAndTheReadinessRead()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratchStore, owner, _) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratchStore;
        await using var ownerHolder = owner;

        var now = DateTime.UtcNow;
        var whole = DateTime.SpecifyKind(new DateTime(now.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
        var weekly = whole.AddDays(-3);
        var quarterly = whole.AddDays(-70);

        var logId = 13_428_000L;
        async Task LogAsync(string collector, DateTime ranAt) => await ExecAsync(owner, """
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            VALUES ($1, $2, 'long-interval', $3, $4, 0, 'SUCCESS', 0)
            """, ct, logId++, ServerId, collector, ranAt);

        await LogAsync("index_object_stats", weekly);
        await LogAsync("wait_stats", weekly);
        await LogAsync("server_properties", whole.AddDays(-9));
        /* Older than collection_log is kept: only the collector's own rows still show the run. */
        await ExecAsync(owner, "INSERT INTO collect.pvs_stats (collection_id, collection_time, server_id, server_name, database_name) VALUES (1, $1, $2, 'long-interval', 'db')",
            ct, quarterly, ServerId);

        ScheduleOverride[] overrides =
        [
            new(ServerId, "index_object_stats", 7 * Day, null, true),
            new(ServerId, "server_properties", 7 * Day, null, true),
            new(ServerId, "pvs_stats", 90 * Day, null, true),
        ];

        var seeded = await DarlingWorker.ReadCollectorWatermarksAsync(owner, ServerId, overrides, logger: null, ct);

        Assert.Equal(weekly.Ticks, seeded["index_object_stats"].Ticks);
        Assert.Equal(DateTimeKind.Utc, seeded["index_object_stats"].Kind);
        Assert.Equal(quarterly.Ticks, seeded["pvs_stats"].Ticks);
        Assert.DoesNotContain("wait_stats", seeded.Keys);
        Assert.DoesNotContain("server_properties", seeded.Keys);

        var before = await DarlingMcpCollectorReadinessTools.ReadLastRunBeforeStartAsync(
            owner,
            [
                new(ServerId, "index_object_stats", 7 * Day, false),
                new(ServerId, "server_properties", 7 * Day, false),
                new(ServerId, "pvs_stats", 90 * Day, false),
                new(ServerId, "wait_stats", 1, false),
            ],
            now, ct);

        Assert.Equal(
            new Dictionary<(int, string), long>
            {
                [(ServerId, "index_object_stats")] = weekly.Ticks,
                [(ServerId, "pvs_stats")] = quarterly.Ticks,
            },
            System.Linq.Enumerable.ToDictionary(before, p => (p.Key.ServerId, p.Key.Collector), p => p.Value.Ticks));
    }
}
