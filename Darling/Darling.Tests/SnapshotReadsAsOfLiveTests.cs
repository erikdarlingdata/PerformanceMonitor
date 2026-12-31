/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13582: the snapshot reads answer with the newest snapshot at or before <c>as_of</c>. Lite's twin is
/// <c>McpSnapshotReadsAsOfTests</c>.</summary>
[Collection("live-postgres")]
public sealed class SnapshotReadsAsOfLiveTests
{
    private const string ServerName = "darling-snapshot-as-of";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public async Task AsOf_ReturnsTheOlderSnapshot_AndNeverANewerOne()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live as_of snapshot test.");
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        /* On a fresh database the migration creates the schemas after this connection opened. */
        await using (var searchPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection))
        {
            await searchPath.ExecuteNonQueryAsync(ct);
        }

        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(cs) { SearchPath = "collect,config,public" }.ConnectionString);

        (string Tool, Func<string?, string?, Task<string>> Call)[] Tools() =>
        [
            ("get_database_sizes", (asOf, db) => DarlingMcpObjectStatsTools.GetDatabaseSizes(postgres, ServerName, db, asOf, ct)),
            ("get_file_io_stats", (asOf, db) => DarlingMcpDataTools.GetFileIoStats(postgres, ServerName, db, asOf, ct)),
            ("get_running_jobs", (asOf, _) => DarlingMcpJobTools.GetRunningJobs(postgres, ServerName, asOf, ct)),
            ("get_pvs_stats", (asOf, db) => DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, db, asOf, ct)),
        ];

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
            var older = newer.AddHours(-5);
            var at = older.AddMinutes(5);
            foreach (var t in new[] { older, newer })
            {
                await SeedAsync(connection, t, ct);
            }

            foreach (var (tool, call) in Tools())
            {
                Assert.True(Captured(await call(null, null)) == newer, tool + " without as_of");
                Assert.True(Captured(await call(Iso(at), null)) == older, tool + " with as_of");
                Assert.True(StatusOf(await call(Iso(older.AddMinutes(-10)), null)) == "unavailable", tool + " before the first snapshot");
            }

            /* The filter's probe and the trend read the same past snapshot. */
            foreach (var (tool, call) in Tools().Where(t => t.Tool != "get_running_jobs"))
            {
                Assert.True(StatusOf(await call(Iso(at), "NoSuchDb")) == "empty", tool + " filter at as_of");
                Assert.True(StatusOf(await call(Iso(older.AddMinutes(-10)), "NoSuchDb")) == "unavailable", tool + " filter before the first snapshot");
            }

            Assert.Equal([older], TrendTimes(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 24, null, Iso(at), ct)));

            /* A later run that found no job, still before the time asked for, proves that none was running. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,'running_jobs',$4,0,'SUCCESS',0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(older.AddMinutes(4)));
            Assert.Equal("empty", StatusOf(await DarlingMcpJobTools.GetRunningJobs(postgres, ServerName, Iso(at), ct)));

            /* A later run that found jobs, whose rows are gone, takes that proof away. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,'running_jobs',$4,0,'SUCCESS',2)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(older.AddMinutes(4.5)));
            Assert.Equal("unavailable", StatusOf(await DarlingMcpJobTools.GetRunningJobs(postgres, ServerName, Iso(at), ct)));
        }
        finally
        {
            await using var cleanup = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(cs) { SearchPath = "collect,config,public" }.ConnectionString);
            await cleanup.OpenAsync(CancellationToken.None);
            await DeleteRowsAsync(cleanup, CancellationToken.None);
        }
    }

    [Fact]
    public async Task ServerSummary_AsOf_EndsEveryFigureAtTheTime()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
            var older = newer.AddHours(-5);
            var at = older.AddMinutes(5);
            await SeedSummaryAsync(connection, older, cpu: 20, memoryMb: 1000, reports: 2, snapshots: 1, deadlocks: 1, ct);
            await SeedSummaryAsync(connection, newer, cpu: 70, memoryMb: 9000, reports: 3, snapshots: 4, deadlocks: 5, ct);

            async Task<string> SummaryAsync(string? asOf) => await DarlingMcpHealthTools.GetServerSummary(postgres, ServerName, asOf, null, null, ct);

            AssertSummary(await SummaryAsync(null), newer, cpu: 70, memoryMb: 9000, blocking: 3, deadlocks: 5);
            AssertSummary(await SummaryAsync(Iso(at)), older, cpu: 20, memoryMb: 1000, blocking: 2, deadlocks: 1);
            Assert.Equal("unavailable", StatusOf(await SummaryAsync(Iso(older.AddMinutes(-10)))));

            /* Without blocked process reports the count comes from the blocking snapshots. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM blocked_process_reports WHERE server_id = $1", ServerId);
            AssertSummary(await SummaryAsync(null), newer, cpu: 70, memoryMb: 9000, blocking: 4, deadlocks: 5);
            AssertSummary(await SummaryAsync(Iso(at)), older, cpu: 20, memoryMb: 1000, blocking: 1, deadlocks: 1);
        });
    }

    [Fact]
    public async Task AgHealth_AsOf_ReturnsTheOlderCollection()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
            var older = newer.AddHours(-5);
            await SeedAgAsync(connection, older, "SECONDARY", "NOT_HEALTHY", "DISCONNECTED", redoQueueKb: 500, ct);
            await SeedAgAsync(connection, newer, "PRIMARY", "HEALTHY", "CONNECTED", redoQueueKb: 20, ct);

            async Task<string> HealthAsync(string? asOf) => await DarlingMcpAgTools.GetAgHealth(postgres, ServerName, 1000, asOf, ct);

            AssertAg(await HealthAsync(null), newer, "PRIMARY", "HEALTHY", "CONNECTED", redoQueueKb: 20);
            AssertAg(await HealthAsync(Iso(older.AddMinutes(5))), older, "SECONDARY", "NOT_HEALTHY", "DISCONNECTED", redoQueueKb: 500);
            Assert.Equal("unavailable", StatusOf(await HealthAsync(Iso(older.AddMinutes(-10)))));
        });
    }

    [Fact]
    public async Task PgDeadlockDetail_AsOf_ReturnsTheOlderGraph_AndAHashIgnoresTheTime()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
            var older = newer.AddHours(-5);
            var at = Iso(older.AddMinutes(5));
            foreach (var (hash, time) in new[] { ("OLDER", older), ("NEWER", newer) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_deadlocks (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, lock_modes, resources, victim_statement, graph_text)
VALUES ($1,$2,$3,$4,$2,4242,2,$5,'ShareLock','relation','UPDATE t','graph text')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(time), ServerId, ServerName, hash);
            }

            async Task<string?[]> HashesAsync(string? hash, string? asOf) =>
                JsonDocument.Parse(await DarlingMcpPgDeadlockTools.GetPgDeadlockDetail(postgres, ServerName, hash, 5, as_of: asOf, cancellationToken: ct))
                    .RootElement.GetProperty("deadlocks").EnumerateArray().Select(d => d.GetProperty("deadlock_hash").GetString()).ToArray();

            Assert.Equal(["NEWER", "OLDER"], await HashesAsync(null, null));
            Assert.Equal(["OLDER"], await HashesAsync(null, at));
            Assert.Equal(["NEWER"], await HashesAsync("NEWER", at));
        });
    }

    /// <summary>#13761: the page's Deadlock Graphs panel sends its range, and a quiet range gets the answer of the Deadlocks panel beside it.</summary>
    [Fact]
    public async Task PgDeadlockDetail_Hours_KeepsOnlyTheGraphsOfTheRange_AndAQuietRangeAnswersAsTheListDoes()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
            var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
            var older = newer.AddHours(-5);
            foreach (var (hash, time) in new[] { ("OLDER", older), ("NEWER", newer) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_deadlocks (collection_id, collection_time, server_id, server_name, occurred_at, victim_pid, participant_count, deadlock_hash, lock_modes, resources, victim_statement, graph_text)
VALUES ($1,$2,$3,$4,$2,4242,2,$5,'ShareLock','relation','UPDATE t','graph text')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(time), ServerId, ServerName, hash);
            }

            async Task<JsonElement> WebAsync(string read, string? hours, DateTime? asOf, string? hash = null)
            {
                var query = new List<KeyValuePair<string, string?>> { new("server", ServerName) };
                if (hours is not null) query.Add(new("hours", hours));
                if (asOf is { } end) query.Add(new("as_of", Iso(end)));
                if (hash is not null) query.Add(new("deadlock_hash", hash));
                var context = new DefaultHttpContext();
                context.Request.QueryString = QueryString.Create(query);
                context.RequestAborted = ct;
                return JsonDocument.Parse(await DarlingWebEndpoints.BuildReadDispatch()[read](context, postgres, null!)).RootElement;
            }

            async Task<string?[]> HashesAsync(string? hours, DateTime? asOf, string? hash = null) =>
                (await WebAsync("get_pg_deadlock_detail", hours, asOf, hash)).GetProperty("deadlocks").EnumerateArray()
                    .Select(d => d.GetProperty("deadlock_hash").GetString()).ToArray();

            Assert.Equal(["NEWER"], await HashesAsync("1", null));
            Assert.Equal(["OLDER"], await HashesAsync("1", older.AddMinutes(5)));
            Assert.Equal(["NEWER", "OLDER"], await HashesAsync("24", null));
            Assert.Equal(["NEWER", "OLDER"], await HashesAsync(null, null));
            Assert.Equal(["OLDER"], await HashesAsync("1", null, "OLDER"));
            Assert.Equal("deadlock_detail", StatusOf(await DarlingMcpPgDeadlockTools.GetPgDeadlockDetail(postgres, ServerName, "OLDER", hours_back: 0, cancellationToken: ct)));

            var quiet = older.AddHours(2);
            var graphs = await WebAsync("get_pg_deadlock_detail", "1", quiet);
            var list = await WebAsync("get_pg_deadlocks", "1", quiet);
            Assert.False(graphs.TryGetProperty("deadlocks", out _));
            Assert.Equal(list.GetProperty("status").GetString(), graphs.GetProperty("status").GetString());
            Assert.Equal(list.GetProperty("message").GetString(), graphs.GetProperty("message").GetString());

            /* Without hours the web route asks for no range, so a server without a deadlock gets the tool's own answer. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_deadlocks WHERE server_id = $1", ServerId);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1,$2,$3,'pg_deadlocks',$4,0,'SUCCESS',0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow));
            var (_, body) = await FinOpsWebReadParityLiveTests.GetAsync(postgres, "/api/read/get_pg_deadlock_detail?server=" + ServerName, ct);
            Assert.Equal("empty", StatusOf(body));
        });
    }

    /// <summary>#13761: an empty buffer pool range names the extension only when a run was refused for it.</summary>
    [Fact]
    public async Task PgBufferUsage_EmptyRange_NamesTheExtensionOnlyWhenARunWasRefusedForIt()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
            async Task RunAsync(string status, string? error, int minutesAgo) => await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1,$2,$3,'pg_buffer_usage',$4,0,$5,0,$6)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-minutesAgo)), status, (object?)error ?? DBNull.Value);

            await RunAsync("SUCCESS", null, 20);
            var recorded = await DarlingMcpPgServerStateTools.GetPgBufferUsage(postgres, ServerName, 24, cancellationToken: ct);
            Assert.Equal("empty", StatusOf(recorded));
            Assert.DoesNotContain("pg_buffercache", recorded, StringComparison.Ordinal);

            await RunAsync("EXTENSION_MISSING", "relation \"public.pg_buffercache\" does not exist", 5);
            var refused = await DarlingMcpPgServerStateTools.GetPgBufferUsage(postgres, ServerName, 24, cancellationToken: ct);
            Assert.Equal("precondition", StatusOf(refused));
            Assert.Contains("pg_buffercache", refused, StringComparison.Ordinal);
        });
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live as_of snapshot test.");
        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var searchPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection))
        {
            await searchPath.ExecuteNonQueryAsync(ct);
        }

        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(cs) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await body(connection, postgres, ct);
        }
        finally
        {
            await using var cleanup = await postgres.OpenConnectionAsync(CancellationToken.None);
            await DeleteRowsAsync(cleanup, CancellationToken.None);
        }
    }

    private static async Task SeedSummaryAsync(
        NpgsqlConnection connection, DateTime utc, int cpu, decimal memoryMb, int reports, int snapshots, int deadlocks, CancellationToken ct)
    {
        var t = DarlingMcpTestData.Naive(utc);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc)
VALUES ($1,$2,$3,$4,$2,$5,1,$2)", CollectionIdGenerator.Next(), t, ServerId, ServerName, cpu);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_server_memory_mb, target_server_memory_mb)
VALUES ($1,$2,$3,$4,$5,16000)", CollectionIdGenerator.Next(), t, ServerId, ServerName, memoryMb);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,'memory_stats',$4,1,'SUCCESS',1)", CollectionIdGenerator.Next(), ServerId, ServerName, t);

        /* Another blocked session per row, so each row is its own wait. */
        for (var i = 0; i < reports; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, wait_time_ms, blocking_spid, blocked_spid, blocking_status, database_name)
VALUES ($1,$2,$3,$4,$2,1000,51,$5,'suspended','db')", CollectionIdGenerator.Next(), t, ServerId, ServerName, 60 + i);
        }

        for (var i = 0; i < snapshots; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms, blocking_status)
VALUES ($1,$2,$3,$4,$2,'db',$5,51,1000,'suspended')", CollectionIdGenerator.Next(), t, ServerId, ServerName, 60 + i);
        }

        for (var i = 0; i < deadlocks; i++)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml, database_name)
VALUES ($1,$2,$3,$4,$5,'<deadlock/>','db')", CollectionIdGenerator.Next(), t, ServerId, ServerName, DarlingMcpTestData.Naive(utc.AddSeconds(-i)));
        }
    }

    private static void AssertSummary(string json, DateTime captured, int cpu, double memoryMb, int blocking, int deadlocks)
    {
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.TryGetProperty("cpu_percent", out var cpuPercent), json);
        Assert.Equal(cpu, cpuPercent.GetDouble());
        Assert.Equal(captured, Utc(root.GetProperty("cpu_captured_at")));
        Assert.Equal(memoryMb, root.GetProperty("memory_mb").GetDouble());
        Assert.Equal(captured, Utc(root.GetProperty("memory_captured_at")));
        Assert.Equal(blocking, root.GetProperty("blocking_count").GetInt32());
        Assert.Equal(deadlocks, root.GetProperty("deadlock_count").GetInt32());
        Assert.Equal(captured, Utc(root.GetProperty("last_collection")));
    }

    private static async Task SeedAgAsync(
        NpgsqlConnection connection, DateTime utc, string role, string health, string linkState, long redoQueueKb, CancellationToken ct)
    {
        var t = DarlingMcpTestData.Naive(utc);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, operational_state_desc, connected_state_desc, recovery_health_desc, synchronization_health_desc, availability_mode_desc, failover_mode_desc, endpoint_url)
VALUES ($1,$2,$3,$4,'AG1','NODE1',$5,'ONLINE','CONNECTED','ONLINE',$6,'SYNCHRONOUS_COMMIT','AUTOMATIC','TCP://NODE1:5022')",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, role, health);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local, synchronization_state_desc, log_send_queue_size, redo_queue_size, log_send_rate, redo_rate, is_suspended, availability_mode_desc, secondary_lag_seconds)
VALUES ($1,$2,$3,$4,'AG1','Sales','NODE1',false,'SYNCHRONIZED',10,$5,100,200,false,'SYNCHRONOUS_COMMIT',0)",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, redoQueueKb);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, operational_state_desc, connected_state_desc, synchronization_health_desc, availability_mode_desc, is_local, group_id)
VALUES ($1,$2,$3,$4,'DAG1','AG1','SECONDARY','ONLINE',$5,'HEALTHY','ASYNCHRONOUS_COMMIT',true,'dag-guid')",
            CollectionIdGenerator.Next(), t, ServerId, ServerName, linkState);
    }

    private static void AssertAg(string json, DateTime captured, string role, string health, string linkState, long redoQueueKb)
    {
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.TryGetProperty("availability_groups", out var groups), json);
        var group = Assert.Single(groups.EnumerateArray());
        Assert.Equal(captured, Utc(group.GetProperty("collection_time")));
        var replica = Assert.Single(group.GetProperty("replicas").EnumerateArray());
        Assert.Equal(role, replica.GetProperty("role").GetString());
        Assert.Equal(health, replica.GetProperty("synchronization_health").GetString());
        Assert.Equal(redoQueueKb, Assert.Single(group.GetProperty("databases").EnumerateArray()).GetProperty("redo_queue_kb").GetInt64());
        var link = Assert.Single(root.GetProperty("distributed_ags").EnumerateArray());
        Assert.Equal(captured, Utc(link.GetProperty("collection_time")));
        Assert.Equal(linkState, Assert.Single(link.GetProperty("members").EnumerateArray()).GetProperty("connected_state").GetString());
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime utc, CancellationToken ct)
    {
        var t = DarlingMcpTestData.Naive(utc);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc, file_name, physical_name, total_size_mb)
VALUES ($1,$2,$3,$4,'AsOfDb',5,1,'ROWS','data','D:\data\x.mdf',1024)", CollectionIdGenerator.Next(), t, ServerId, ServerName);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
    delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
VALUES ($1,$2,$3,$4,'AsOfDb','data','ROWS','D:\data\x.mdf',100,10,10,81920,81920,20,30,60)", CollectionIdGenerator.Next(), t, ServerId, ServerName);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pvs_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES ($1,$2,$3,$4,'AsOfDb',5,TRUE,10,1000)", CollectionIdGenerator.Next(), t, ServerId, ServerName);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average)
VALUES ($1,$2,$3,'Nightly ETL','job-1',TRUE,$1,1800,600,900,42,TRUE,300)", t, ServerId, ServerName);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "database_size_stats", "file_io_stats", "pvs_stats", "running_jobs", "collection_log",
            "cpu_utilization_stats", "memory_stats", "blocked_process_reports", "dmv_blocking_snapshots", "deadlocks",
            "ag_replica_states", "ag_database_replica_states", "dag_link_states", "pg_deadlocks", "servers" })
        {
            await using var command = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {ServerId}", connection);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static string Iso(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    private static DateTime TrimToSecond(DateTime t) => new(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);

    private static DateTime Utc(JsonElement stamp) =>
        DateTime.Parse(stamp.GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

    /// <summary>The reply's snapshot time (<c>get_pvs_stats</c> calls it <c>as_of</c>), or null for a status reply.</summary>
    private static DateTime? Captured(string json)
    {
        var root = JsonDocument.Parse(json).RootElement;
        return root.TryGetProperty("captured_at", out var at) || root.TryGetProperty("as_of", out at) ? Utc(at) : null;
    }

    private static string? StatusOf(string json) =>
        JsonDocument.Parse(json).RootElement.TryGetProperty("status", out var status) ? status.GetString() : null;

    private static DateTime[] TrendTimes(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("trend").EnumerateArray()
            .SelectMany(d => d.GetProperty("points").EnumerateArray()).Select(p => Utc(p.GetProperty("collection_time"))).ToArray();
}
