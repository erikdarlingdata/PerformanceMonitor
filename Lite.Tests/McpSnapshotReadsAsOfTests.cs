/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13582: the snapshot reads answer with the newest snapshot at or before <c>as_of</c>. Darling's twin is
/// <c>SnapshotReadsAsOfLiveTests</c>.</summary>
public sealed class McpSnapshotReadsAsOfTests : IClassFixture<SharedDuckDbFixture>
{
    private const string ServerName = "SnapshotAsOfSrv";
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _data;
    private readonly ServerManager _servers;
    private readonly int _serverId;

    public McpSnapshotReadsAsOfTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _data = new LocalDataService(_duckDb);
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-snapshot-as-of-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);
        _servers = new ServerManager(configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _servers.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    private (string Tool, Func<string?, string?, Task<string>> Call)[] Tools() =>
    [
        ("get_database_sizes", (asOf, db) => McpServerInfoTools.GetDatabaseSizes(_data, _servers, ServerName, db, asOf)),
        ("get_file_io_stats", (asOf, db) => McpIoTools.GetFileIoStats(_data, _servers, ServerName, db, asOf)),
        ("get_running_jobs", (asOf, _) => McpJobTools.GetRunningJobs(_data, _servers, ServerName, asOf)),
        ("get_pvs_stats", (asOf, db) => McpPvsTools.GetPvsStats(_data, _servers, ServerName, 0, db, asOf)),
    ];

    [Fact]
    public async Task AsOf_ReturnsTheOlderSnapshot_AndNeverANewerOne()
    {
        var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
        var older = newer.AddHours(-5);
        var at = older.AddMinutes(5);
        await SeedAsync(1, older);
        await SeedAsync(2, newer);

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

        Assert.Equal([older], TrendTimes(await McpPvsTools.GetPvsStats(_data, _servers, ServerName, 24, null, Iso(at))));

        /* A later run that found no job, still before the time asked for, proves that none was running. */
        await ExecAsync(@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'running_jobs', $4, 0, 'SUCCESS', 0)", 1L, _serverId, ServerName, older.AddMinutes(4));
        Assert.Equal("empty", StatusOf(await McpJobTools.GetRunningJobs(_data, _servers, ServerName, Iso(at))));

        /* A later run that found jobs, whose rows are gone, takes that proof away. */
        await ExecAsync(@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'running_jobs', $4, 0, 'SUCCESS', 2)", 2L, _serverId, ServerName, older.AddMinutes(4.5));
        Assert.Equal("unavailable", StatusOf(await McpJobTools.GetRunningJobs(_data, _servers, ServerName, Iso(at))));
    }

    [Fact]
    public async Task ServerSummary_AsOf_EndsEveryFigureAtTheTime()
    {
        var newer = TrimToSecond(DateTime.UtcNow).AddMinutes(-2);
        var older = newer.AddHours(-5);
        var at = older.AddMinutes(5);
        await SeedSummaryAsync(100, older, cpu: 20, memoryMb: 1000, reports: 2, snapshots: 1, deadlocks: 1);
        await SeedSummaryAsync(200, newer, cpu: 70, memoryMb: 9000, reports: 3, snapshots: 4, deadlocks: 5);

        Task<string> SummaryAsync(string? asOf) => McpHealthTools.GetServerSummary(_data, _servers, ServerName, asOf);

        AssertSummary(await SummaryAsync(null), newer, cpu: 70, memoryMb: 9000, blocking: 3, deadlocks: 5);
        AssertSummary(await SummaryAsync(Iso(at)), older, cpu: 20, memoryMb: 1000, blocking: 2, deadlocks: 1);
        Assert.Equal("unavailable", StatusOf(await SummaryAsync(Iso(older.AddMinutes(-10)))));

        /* Without blocked process reports the count comes from the blocking snapshots. */
        await ExecAsync("DELETE FROM blocked_process_reports WHERE server_id = $1", _serverId);
        AssertSummary(await SummaryAsync(null), newer, cpu: 70, memoryMb: 9000, blocking: 4, deadlocks: 5);
        AssertSummary(await SummaryAsync(Iso(at)), older, cpu: 20, memoryMb: 1000, blocking: 1, deadlocks: 1);
    }

    private async Task SeedSummaryAsync(long id, DateTime t, int cpu, decimal memoryMb, int reports, int snapshots, int deadlocks)
    {
        await ExecAsync(@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, $4, $2, $2, $5, 1)", id, t, _serverId, ServerName, cpu);
        await ExecAsync(@"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
VALUES ($1, $2, $3, $4, 32000, 8000, 16000, $5, 500)", id, t, _serverId, ServerName, memoryMb);
        await ExecAsync(@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'memory_stats', $4, 1, 'SUCCESS', 1)", id, _serverId, ServerName, t);

        /* Another blocked session per row, so each row is its own wait. */
        for (var i = 0; i < reports; i++)
            await ExecAsync(@"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms)
VALUES ($1, $2, $3, $4, $2, 'db', $5, 51, 1000)", id + i, t, _serverId, ServerName, 60 + i);

        for (var i = 0; i < snapshots; i++)
            await ExecAsync(@"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, event_time, monitor_loop, database_name, blocked_spid, blocking_spid, wait_time_ms)
VALUES ($1, $2, $3, $4, $2, 1, 'db', $5, 51, 1000)", id + i, t, _serverId, ServerName, 60 + i);

        for (var i = 0; i < deadlocks; i++)
            await ExecAsync(@"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml)
VALUES ($1, $2, $3, $4, $5, $6)", id + i, t, _serverId, ServerName, t.AddSeconds(-i), $"<deadlock id=\"{id + i}\"/>");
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

    private async Task SeedAsync(long id, DateTime t)
    {
        await ExecAsync(@"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc, file_name, physical_name, total_size_mb)
VALUES ($1, $2, $3, $4, 'AsOfDb', 5, 1, 'ROWS', 'data', 'D:\data\x.mdf', 1024)", id, t, _serverId, ServerName);
        await ExecAsync(@"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
    delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'AsOfDb', 'data', 'ROWS', '', 100, 10, 10, 81920, 81920, 20, 30, 60)", id, t, _serverId, ServerName);
        await ExecAsync(@"INSERT INTO pvs_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES ($1, $2, $3, $4, 'AsOfDb', 5, true, 10, 1000)", id, t, _serverId, ServerName);
        await ExecAsync(@"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average)
VALUES ($1, $2, $3, 'Nightly ETL', 'job-1', true, $1, 1800, 600, 900, 42, true, 300)", t, _serverId, ServerName);
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var value in values)
            command.Parameters.Add(new DuckDBParameter { Value = value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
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
