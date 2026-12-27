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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13582: the four snapshot reads answer with the newest snapshot at or before <c>as_of</c>. Lite's twin is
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
        }
        finally
        {
            await using var cleanup = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(cs) { SearchPath = "collect,config,public" }.ConnectionString);
            await cleanup.OpenAsync(CancellationToken.None);
            await DeleteRowsAsync(cleanup, CancellationToken.None);
        }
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
        foreach (var table in new[] { "database_size_stats", "file_io_stats", "pvs_stats", "running_jobs", "collection_log", "servers" })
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
