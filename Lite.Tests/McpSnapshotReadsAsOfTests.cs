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

/// <summary>#13582: the four snapshot reads answer with the newest snapshot at or before <c>as_of</c>. Darling's twin is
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
