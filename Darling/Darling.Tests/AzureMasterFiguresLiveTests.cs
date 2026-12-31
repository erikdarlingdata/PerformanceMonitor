/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches another one. */

/// <summary>#13667: an Azure SQL Database server added without a database name shows the CPU, waits and memory of its <c>master</c> database,
/// and the tools and the fleet card say so for that server only.</summary>
public sealed class AzureMasterFiguresLiveTests
{
    private const string Key = "master_figures_note";

    /* Id, name, engine edition, database of the entry, and whether the note belongs to it. */
    private static readonly (int Id, string Name, int Edition, string? Database, bool Noted)[] s_servers =
    [
        (1, "azure-no-database", 5, null, true),
        (2, "azure-master", 5, "master", true),
        (3, "azure-sales", 5, "Sales", false),
        (4, "box", 3, null, false),
    ];

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Owner)> OpenAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live master figures tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var ownerString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(ownerString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);
        foreach (var s in s_servers)
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, s.Id, s.Name, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET sql_engine_edition = $2 WHERE server_id = $1", s.Id, s.Edition);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host, database, auth, is_enabled, engine) VALUES ($1, $2, $2, $3::text, 'integrated', TRUE, 'sqlserver')",
                s.Id, s.Name, s.Database);
        }

        return (scratch, NpgsqlDataSource.Create(ownerString));
    }

    private static async Task PlantAsync(NpgsqlDataSource owner, int id, string name, CancellationToken ct)
    {
        var t = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2));
        await using var c = await owner.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1,$2,$3,$4,$2,40,10)", CollectionIdGenerator.Next(), t, id, name);
        foreach (var waitType in new[] { "CXPACKET", "LCK_M_X" })
        {
            await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_wait_time_ms, delta_signal_wait_time_ms, delta_waiting_tasks, sample_interval_seconds)
VALUES ($1,$2,$3,$4,$5,1000,100,50,60)", CollectionIdGenerator.Next(), t, id, name, waitType);
        }

        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds)
VALUES ($1,$2,$3,$4,'BUFFER',1000,20000,50,100,4000,5,60)", CollectionIdGenerator.Next(), t, id, name);
        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO spinlock_stats (collection_id, collection_time, server_id, server_name, spinlock_name, collisions, spins, spins_per_collision, sleep_time, backoffs, delta_collisions, delta_spins, delta_sleep_time, delta_backoffs, sample_interval_seconds)
VALUES ($1,$2,$3,$4,'LOCK_HASH',900000,5000000,5.5,100,200,40000,200000,3,7,60)", CollectionIdGenerator.Next(), t, id, name);
        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO memory_clerks (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
VALUES ($1,$2,$3,$4,'MEMORYCLERK_SQLBUFFERPOOL',40000)", CollectionIdGenerator.Next(), t, id, name);
        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, plan_cache_mb, system_memory_state, sql_memory_model)
VALUES ($1,$2,$3,$4,65536,16384,49152,49152,40000,5000,'Available','CONVENTIONAL')", CollectionIdGenerator.Next(), t, id, name);
        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, available_memory_mb, granted_memory_mb, waiter_count)
VALUES ($1,$2,$3,$4,0,2,6000,2000,0)", CollectionIdGenerator.Next(), t, id, name);
        await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb, total_reserved_mb, unallocated_mb, total_sessions_using_tempdb)
VALUES ($1,$2,$3,$4,100,50,25,175,825,7)", CollectionIdGenerator.Next(), t, id, name);
        await PlantCounterAsync(c, t, id, name, "Batch Requests/sec", ct);
    }

    private static Task PlantCounterAsync(NpgsqlConnection c, DateTime t, int id, string name, string counter, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO perfmon_stats (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1,$2,$3,$4,'SQLServer:SQL Statistics',$5,'',123456,789,60)", CollectionIdGenerator.Next(), t, id, name, counter);

    private static (string Tool, Func<string, Task<string>> Call)[] Tools(NpgsqlDataSource owner, CancellationToken ct) =>
    [
        ("get_server_summary", n => DarlingMcpHealthTools.GetServerSummary(owner, n, cancellationToken: ct)),
        ("get_cpu_utilization", n => DarlingMcpDataTools.GetCpuUtilization(owner, n, cancellationToken: ct)),
        ("get_wait_stats", n => DarlingMcpDataTools.GetWaitStats(owner, n, cancellationToken: ct)),
        ("get_memory_stats", n => DarlingMcpDataTools.GetMemoryStats(owner, n, ct)),
        ("get_resource_semaphore", n => DarlingMcpMemoryGrantTools.GetResourceSemaphore(owner, n, cancellationToken: ct)),
        ("get_memory_grants", n => DarlingMcpMemoryGrantTools.GetMemoryGrants(owner, n, cancellationToken: ct)),
        ("get_memory_grants chart", n => DarlingMcpMemoryGrantTools.GetMemoryGrants(owner, n, chart: true, cancellationToken: ct)),
        ("get_tempdb_trend", n => DarlingMcpDataTools.GetTempDbTrend(owner, n, cancellationToken: ct)),
        ("get_perfmon_stats", n => DarlingMcpDataTools.GetPerfmonStats(owner, n, cancellationToken: ct)),
        ("get_latch_stats", n => DarlingMcpLatchSpinlockTools.GetLatchStats(owner, n, cancellationToken: ct)),
        ("get_spinlock_stats", n => DarlingMcpLatchSpinlockTools.GetSpinlockStats(owner, n, cancellationToken: ct)),
        ("get_wait_trend", n => DarlingMcpDataTools.GetWaitTrend(owner, "CXPACKET", n, cancellationToken: ct)),
        ("get_memory_clerks", n => DarlingMcpDataTools.GetMemoryClerks(owner, n, ct)),
        ("get_memory_trend", n => DarlingMcpTrendTools.GetMemoryTrend(owner, n, cancellationToken: ct)),
        ("get_perfmon_trend", n => DarlingMcpTrendTools.GetPerfmonTrend(owner, "Batch Requests/sec", n, cancellationToken: ct)),
        ("get_lock_wait_trend", n => DarlingMcpBlockingTools.GetLockWaitTrend(owner, n, cancellationToken: ct)),
        /* The day of the stored rows, which are two minutes old. */
        ("get_daily_summary", n => DarlingMcpHealthTools.GetDailySummary(owner, n, DateTime.UtcNow.AddMinutes(-2).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), cancellationToken: ct)),
        ("get_daily_summary_range", n => DarlingMcpHealthTools.GetDailySummaryRange(owner, n, cancellationToken: ct)),
    ];

    [Fact]
    public async Task TheToolsAndTheFleetCard_CarryTheNote_OnlyForAnAzureServerWithoutADatabase()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, owner) = await OpenAsync(ct);
        await using var scratchHold = scratch;
        await using var ownerHold = owner;

        foreach (var (tool, call) in Tools(owner, ct))
        {
            foreach (var s in s_servers)
            {
                var root = JsonNode.Parse(await call(s.Name))!.AsObject();
                Assert.True(root.ContainsKey("message"), $"{tool} on {s.Name} has data before any was stored");
                Assert.False(root.ContainsKey(Key), $"{tool} on {s.Name}: the note of an empty answer is under hints");
                Assert.True(s.Noted == (root["hints"] is JsonObject hints && hints.ContainsKey(Key)), $"{tool} on {s.Name}, empty: {root.ToJsonString()}");
            }
        }

        foreach (var s in s_servers) await PlantAsync(owner, s.Id, s.Name, ct);

        foreach (var (tool, call) in Tools(owner, ct))
        {
            foreach (var s in s_servers)
            {
                var root = JsonNode.Parse(await call(s.Name))!.AsObject();
                Assert.False(root.ContainsKey("message"), $"{tool} on {s.Name}: {root.ToJsonString()}");
                Assert.True(s.Noted == root.ContainsKey(Key), $"{tool} on {s.Name}");
                if (s.Noted) Assert.Equal(AzureMasterFigures.Detail, (string?)root[Key]);
            }
        }

        var now = DateTime.UtcNow;
        var fleet = await DarlingFleetReader.GetFleetOverviewAsync(owner, now.AddHours(-1), now, now, cancellationToken: ct);
        foreach (var s in s_servers)
        {
            var card = System.Text.Json.JsonSerializer.SerializeToNode(fleet.Cards.Single(c => c.ServerId == s.Id), DarlingFleetReader.JsonOptions)!.AsObject();
            Assert.Equal(s.Noted, card.ContainsKey("master_figures"));
            Assert.Equal(s.Noted ? AzureMasterFigures.ScreenNote : null, (string?)card["master_figures_line"]);
            Assert.Equal(s.Noted ? AzureMasterFigures.Detail : null, (string?)card[Key]);
        }
    }

    [Fact]
    public async Task AFailedReadOfTheEntry_CostsTheNote_NotTheAnswer()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, owner) = await OpenAsync(ct);
        await using var scratchHold = scratch;
        await using var ownerHold = owner;
        await PlantAsync(owner, 1, "azure-no-database", ct);
        await using (var c = await owner.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE config.config_monitored_servers RENAME COLUMN database TO database_moved");
        }

        var root = JsonNode.Parse(await DarlingMcpDataTools.GetMemoryStats(owner, "azure-no-database", ct))!.AsObject();
        Assert.True(root.ContainsKey("buffer_pool_mb"), root.ToJsonString());
        Assert.False(root.ContainsKey(Key));
    }

    [Fact]
    public async Task ACutCounterPage_WithTheNote_StaysInsideTheReplyBudget()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, owner) = await OpenAsync(ct);
        await using var scratchHold = scratch;
        await using var ownerHold = owner;
        var t = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2));
        await using (var c = await owner.OpenConnectionAsync(ct))
        {
            for (var i = 0; i < 400; i++) await PlantCounterAsync(c, t, 1, "azure-no-database", $"Counter {i:000}", ct);
        }

        var json = await DarlingMcpDataTools.GetPerfmonStats(owner, "azure-no-database", cancellationToken: ct);
        var root = JsonNode.Parse(json)!;
        Assert.True((bool)root["truncated"]!);
        Assert.NotNull(root[Key]);
        Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
    }

    [Fact]
    public async Task ACutMemoryTrendOrDayRange_WithTheNote_StaysInsideTheReplyBudget()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, owner) = await OpenAsync(ct);
        await using var scratchHold = scratch;
        await using var ownerHold = owner;
        var t = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-2));
        await using (var c = await owner.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, plan_cache_mb)
SELECT g, $1::timestamp - g * INTERVAL '1 minute', 1, 'azure-no-database', 65536, 16384, 49152, 49152, 40000, 5000 FROM generate_series(1, 600) AS g", t);
            await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_wait_time_ms, delta_signal_wait_time_ms, delta_waiting_tasks, sample_interval_seconds)
SELECT g, $1::timestamp - g * INTERVAL '1 day', 1, 'azure-no-database', 'CXPACKET', 1000, 100, 50, 60 FROM generate_series(1, 150) AS g", t);
            await DarlingMcpTestData.ExecAsync(c, ct, @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
SELECT g, 1, 'azure-no-database', 'wait_stats', $1::timestamp - g * INTERVAL '1 day', 10, 'SUCCESS' FROM generate_series(1, 150) AS g", t);
        }

        foreach (var json in new[]
        {
            await DarlingMcpTrendTools.GetMemoryTrend(owner, "azure-no-database", hours_back: 12, bucket_minutes: 1, cancellationToken: ct),
            await DarlingMcpHealthTools.GetDailySummaryRange(owner, "azure-no-database", days_back: 160, cancellationToken: ct),
        })
        {
            var root = JsonNode.Parse(json)!;
            Assert.True((bool?)root["budget_truncated"], json[..Math.Min(json.Length, 400)]);
            Assert.NotNull(root[Key]);
            Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
        }
    }
}
