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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12100: what the host stats read says without a store, in the two cases the extension is not usable.</summary>
public sealed class PgHostStatsTests
{
    [Fact]
    public void AMissingExtension_IsRecordedAsExtensionMissing_AndNamesSystemStats()
    {
        var fault = new PostgresException("function pg_catalog.pg_sys_cpu_usage_info() does not exist", "ERROR", "ERROR", "42883");

        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(fault, "pg_host_stats", "appdb");

        Assert.Equal("EXTENSION_MISSING", status);
        Assert.Contains("CREATE EXTENSION system_stats", explanation, StringComparison.Ordinal);
    }

    [Fact]
    public void AnInstalledExtensionTheLoginMayNotRun_NamesTheGrantPgMonitorDoesNotCarry()
    {
        var fault = new PostgresException("permission denied for function pg_sys_cpu_usage_info", "ERROR", "ERROR", "42501");

        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(fault, "pg_host_stats", "appdb");

        Assert.Equal("PERMISSIONS", status);
        Assert.Contains("GRANT monitor_system_stats TO", explanation, StringComparison.Ordinal);
    }

    [Fact]
    public void TheSeriesIsThinnedToAtMostTheCapWithTheFirstAndLastKept()
    {
        var thinned = DarlingMcpPgHostStatsTools.Thin(Enumerable.Range(0, 500).ToList(), 48);

        Assert.Equal(48, thinned.Count);
        Assert.Equal(0, thinned[0]);
        Assert.Equal(499, thinned[^1]);
        Assert.Equal(thinned.OrderBy(i => i), thinned);
        Assert.Equal(10, DarlingMcpPgHostStatsTools.Thin(Enumerable.Range(0, 10).ToList(), 48).Count);
    }
}

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgHostStatsLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the host stats live tests.");
        return connectionString!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string FsLiteral(IReadOnlyDictionary<string, string?>? fsTypes, string mount) =>
        fsTypes is not null && fsTypes.TryGetValue(mount, out var fs) ? (fs is null ? "NULL::text" : $"'{fs}'::text") : "'ext4'::text";

    /// <summary>The five functions the collector calls, as SQL stand-ins with the extension's own column names, in their own schema. The CPU row is Linux-shaped or Windows-shaped.</summary>
    private static string StandIns(string schema, bool linux, IReadOnlyList<(string Mount, long Total, long Used, long Free)> disks, IReadOnlyDictionary<string, string?>? fsTypes = null)
    {
        var cpu = linux
            ? "SELECT 20::float4, 1::float4, 5::float4, 60::float4, 10::float4, 1::float4, 3::float4, NULL::float4, NULL::float4, NULL::float4, NULL::float4"
            : "SELECT NULL::float4, NULL::float4, NULL::float4, NULL::float4, NULL::float4, NULL::float4, NULL::float4, 30::float4, 42::float4, 12::float4, 1::float4";
        var load = linux ? "SELECT 3.456::float4, 2::float4, 1::float4, 0.5::float4" : "SELECT NULL::float4, NULL::float4, NULL::float4, NULL::float4";
        var diskRows = string.Join(" UNION ALL ", disks.Select(d =>
            $"SELECT '{d.Mount.Replace("'", "''", StringComparison.Ordinal)}'::text, 'fs'::text, NULL::text, 0, {FsLiteral(fsTypes, d.Mount)}, {d.Total}::int8, {d.Used}::int8, {d.Free}::int8, 0::int8, 0::int8, 0::int8"));
        return $@"
DROP SCHEMA IF EXISTS {schema} CASCADE;
CREATE SCHEMA {schema};
CREATE FUNCTION {schema}.pg_sys_cpu_usage_info(OUT usermode_normal_process_percent float4, OUT usermode_niced_process_percent float4, OUT kernelmode_process_percent float4,
    OUT idle_mode_percent float4, OUT io_completion_percent float4, OUT servicing_irq_percent float4, OUT servicing_softirq_percent float4,
    OUT user_time_percent float4, OUT processor_time_percent float4, OUT privileged_time_percent float4, OUT interrupt_time_percent float4)
    RETURNS SETOF record AS $$ {cpu} $$ LANGUAGE sql;
CREATE FUNCTION {schema}.pg_sys_cpu_info(OUT vendor text, OUT description text, OUT model_name text, OUT processor_type int, OUT logical_processor int,
    OUT physical_processor int, OUT no_of_cores int, OUT architecture text, OUT clock_speed_hz int8, OUT cpu_type text, OUT cpu_family text, OUT byte_order text,
    OUT l1dcache_size int, OUT l1icache_size int, OUT l2cache_size int, OUT l3cache_size int)
    RETURNS SETOF record AS $$ SELECT 'v'::text, 'd'::text, 'm'::text, NULL::int, 0, 8, 4, 'x86_64'::text, 3000000000::int8, NULL::text, NULL::text, NULL::text, 1, 1, 1, 1 $$ LANGUAGE sql;
CREATE FUNCTION {schema}.pg_sys_memory_info(OUT total_memory int8, OUT used_memory int8, OUT free_memory int8, OUT swap_total int8, OUT swap_used int8, OUT swap_free int8,
    OUT cache_total int8, OUT kernel_total int8, OUT kernel_paged int8, OUT kernel_non_paged int8, OUT total_page_file int8, OUT avail_page_file int8)
    RETURNS SETOF record AS $$ SELECT 1000::int8, 600::int8, 400::int8, 200::int8, 20::int8, 180::int8, 300::int8, 0::int8, 0::int8, 0::int8, 0::int8, 0::int8 $$ LANGUAGE sql;
CREATE FUNCTION {schema}.pg_sys_load_avg_info(OUT load_avg_one_minute float4, OUT load_avg_five_minutes float4, OUT load_avg_ten_minutes float4, OUT load_avg_fifteen_minutes float4)
    RETURNS SETOF record AS $$ {load} $$ LANGUAGE sql;
CREATE FUNCTION {schema}.pg_sys_disk_info(OUT mount_point text, OUT file_system text, OUT drive_letter text, OUT drive_type int, OUT file_system_type text,
    OUT total_space int8, OUT used_space int8, OUT free_space int8, OUT total_inodes int8, OUT used_inodes int8, OUT free_inodes int8)
    RETURNS SETOF record AS $$ {diskRows} $$ LANGUAGE sql;";
    }

    private static async Task<List<PgHostStatsCollector.Row>> RunAsync(NpgsqlConnection connection, string schema, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgHostStatsCollector.BuildQueryText(schema), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgHostStatsCollector.Instance.ReadAsync(reader, null!, ct);
    }

    [Fact]
    public async Task TheCollectorQuery_ReadsLinuxShapedFigures_AndPicksTheMountThatHoldsTheDataDirectoryBySegment()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await using var dirCommand = new NpgsqlCommand("SELECT setting FROM pg_settings WHERE name = 'data_directory'", connection);
        var dataDirectory = ((string?)await dirCommand.ExecuteScalarAsync(ct))?.Replace('\\', '/');
        Assert.False(string.IsNullOrEmpty(dataDirectory), "the scratch login must see data_directory");
        var lastSlash = dataDirectory!.LastIndexOf('/');
        var parent = dataDirectory[..lastSlash];
        /* A string prefix of the data directory that is not a path prefix, and longer than the parent: it must lose. */
        var lookalike = dataDirectory[..(lastSlash + 2)];

        await ExecAsync(connection, StandIns("pm12100_linux", linux: true, new[]
        {
            ("/", 10_000L, 1_000L, 9_000L),
            (parent, 5_000L, 4_000L, 1_000L),
            (lookalike, 8_000L, 1L, 7_999L),
            ("/elsewhere", 7_000L, 0L, 7_000L),
        }), ct);

        var row = Assert.Single(await RunAsync(connection, "pm12100_linux", ct));

        Assert.Equal(30.0, row.CpuBusyPercent);
        Assert.Equal(21.0, row.CpuUserPercent);
        Assert.Equal(9.0, row.CpuSystemPercent);
        Assert.Equal(10.0, row.CpuIowaitPercent);
        Assert.Equal(8, row.CpuCount);
        Assert.Equal(4, row.CpuCores);
        Assert.Equal(1000L, row.MemoryTotalBytes);
        Assert.Equal(600L, row.MemoryUsedBytes);
        Assert.Equal(300L, row.MemoryCacheBytes);
        Assert.Equal(3.46, row.LoadAvg1M);
        Assert.Equal(parent, row.DataDirMount);
        Assert.Equal(1_000L, row.DataDirFreeBytes);

        using var disks = JsonDocument.Parse(row.Disks!);
        var mounts = disks.RootElement.EnumerateArray().Select(d => d.GetProperty("mount").GetString()).ToList();
        Assert.Equal(4, mounts.Count);
        Assert.Equal("/", mounts[0]);
        Assert.Equal(new[] { 10_000L, 8_000L, 7_000L, 5_000L }, disks.RootElement.EnumerateArray().Select(d => d.GetProperty("total_bytes").GetInt64()).ToArray());

        await ExecAsync(connection, "DROP SCHEMA pm12100_linux CASCADE", ct);
    }

    /// <summary>
    /// #12186: on a Docker host every container overlay reports the root file system's size, so with more overlays than the mount cap the cut, largest first, used to
    /// drop a small pg_wal volume. The pseudo types go before the cut, a mount whose type is NULL stays, and the data directory reading still comes from the root overlay.
    /// </summary>
    [Fact]
    public async Task TheCollectorQuery_DropsPseudoFileSystemsBeforeTheMountCap_SoASmallRealVolumeIsKept()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var mounts = new List<(string Mount, long Total, long Used, long Free)> { ("/", 10_000L, 9_000L, 1_000L), ("/pgwal", 100L, 90L, 10L), ("/nofs", 50L, 25L, 25L) };
        var fsTypes = new Dictionary<string, string?> { ["/"] = "overlay", ["/pgwal"] = "ext4", ["/nofs"] = null };
        for (var i = 0; i < PgHostStatsCollector.MaxDisks + 8; i++)
        {
            mounts.Add(($"/var/lib/docker/overlay2/{i:00}/merged", 10_000L, 9_000L, 1_000L));
            fsTypes[$"/var/lib/docker/overlay2/{i:00}/merged"] = i % 2 == 0 ? "overlay" : "tmpfs";
        }

        await ExecAsync(connection, StandIns("pm12186_overlay", linux: true, mounts, fsTypes), ct);

        var row = Assert.Single(await RunAsync(connection, "pm12186_overlay", ct));

        using var disks = JsonDocument.Parse(row.Disks!);
        var listed = disks.RootElement.EnumerateArray().Select(d => d.GetProperty("mount").GetString()).ToList();
        Assert.Equal(new[] { "/pgwal", "/nofs" }, listed);
        Assert.Equal("/", row.DataDirMount);

        await ExecAsync(connection, "DROP SCHEMA pm12186_overlay CASCADE", ct);
    }

    [Fact]
    public async Task TheCollectorQuery_ReadsWindowsShapedFigures_WithNullLoadAndIoWait_AndTheRootMountForAnUnmatchedDirectory()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await ExecAsync(connection, StandIns("pm12100_win", linux: false, new[] { ("/", 100L, 40L, 60L), ("/nowhere/near", 50L, 0L, 50L) }), ct);

        var row = Assert.Single(await RunAsync(connection, "pm12100_win", ct));

        Assert.Equal(42.0, row.CpuBusyPercent);
        Assert.Equal(30.0, row.CpuUserPercent);
        Assert.Equal(12.0, row.CpuSystemPercent);
        Assert.Null(row.CpuIowaitPercent);
        Assert.Null(row.LoadAvg1M);
        Assert.Null(row.LoadAvg15M);
        /* A root mount holds every path, so it is the data directory's mount when nothing longer matches. */
        Assert.Equal("/", row.DataDirMount);
        Assert.Equal(60L, row.DataDirFreeBytes);

        await ExecAsync(connection, "DROP SCHEMA pm12100_win CASCADE", ct);
    }

    [Fact]
    public async Task TheRead_ReturnsTheNewestSnapshot_WithPercentsAndASummary()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912100, "hoststats-srv", ct);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task InsertAsync(DateTime at, double cpu, long freeBytes) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_host_stats
    (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, memory_total_bytes, memory_used_bytes, load_avg_1m,
     data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes, disks)
VALUES ($1, $2, 912100, 'hoststats-srv', $3, 4, 1000, 600, 6, '/data', 1000, $5, $4, '[{""mount"":""/data"",""fs_type"":""ext4"",""total_bytes"":1000,""used_bytes"":900,""free_bytes"":100}]')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), cpu, freeBytes, 1000 - freeBytes);

        await InsertAsync(now.AddHours(-3), 95, 400);
        await InsertAsync(now.AddMinutes(-5), 20, 100);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgHostStatsTools.GetPgHostStats(dataSource, "hoststats-srv", cancellationToken: ct));
        var root = doc.RootElement;

        var latest = root.GetProperty("latest");
        Assert.Equal(20, latest.GetProperty("cpu").GetProperty("busy_percent").GetDouble());
        Assert.Equal(60, latest.GetProperty("memory").GetProperty("used_percent").GetDouble());
        Assert.Equal(1.5, latest.GetProperty("load").GetProperty("load_per_cpu").GetDouble());
        Assert.Equal(10, latest.GetProperty("data_dir").GetProperty("free_percent").GetDouble());
        Assert.Equal(10, Assert.Single(latest.GetProperty("disks").EnumerateArray()).GetProperty("free_percent").GetDouble());
        var summary = root.GetProperty("summary");
        Assert.Equal(2, summary.GetProperty("samples").GetInt32());
        Assert.Equal(95, summary.GetProperty("cpu_busy_max_percent").GetDouble());
        Assert.Equal(100, summary.GetProperty("data_dir_free_min_bytes").GetInt64());
        Assert.False(root.GetProperty("truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("series_oldest_at").ValueKind);
    }

    /* #12100 review: frequency_minutes can be 1, so a week holds about ten thousand rows and the read page (2100) holds about a day and a half. The summary must still
       count every row and find a peak planted in the oldest part, and the answer must say the series is only the newest rows. */
    [Fact]
    public async Task AWindowLongerThanTheReadPage_SummarisesEveryRow_AndSaysTheSeriesIsTruncated()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912102, "hoststats-minute", ct);

        const int rows = DarlingPgHostStatsReader.MaxRows + 400;
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        /* One row a minute, the oldest (g = rows) carrying the CPU peak and the lowest free space. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_host_stats
    (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, memory_total_bytes, memory_used_bytes, load_avg_1m,
     data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes)
SELECT $1 + g, $2::timestamp - g * interval '1 minute', 912102, 'hoststats-minute',
       CASE WHEN g = $3 THEN 99 ELSE 10 END, 4, 1000, 600, 1,
       '/data', 1000, 1000 - CASE WHEN g = $3 THEN 50 ELSE 500 END, CASE WHEN g = $3 THEN 50 ELSE 500 END
FROM generate_series(1, $3) AS g",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now), rows);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgHostStatsTools.GetPgHostStats(dataSource, "hoststats-minute", hours_back: 168, cancellationToken: ct));
        var root = doc.RootElement;

        var summary = root.GetProperty("summary");
        Assert.Equal(rows, summary.GetProperty("samples").GetInt32());
        Assert.Equal(99, summary.GetProperty("cpu_busy_max_percent").GetDouble());
        Assert.Equal(50, summary.GetProperty("data_dir_free_min_bytes").GetInt64());
        var oldest = DateTime.Parse(summary.GetProperty("first_sample_at").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.Equal(now.AddMinutes(-rows), oldest);

        Assert.True(root.GetProperty("truncated").GetBoolean());
        var seriesOldest = DateTime.Parse(root.GetProperty("series_oldest_at").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.Equal(now.AddMinutes(-DarlingPgHostStatsReader.MaxRows), seriesOldest);
        Assert.Equal(48, root.GetProperty("series_points").GetInt32());
    }

    [Fact]
    public async Task AnEmptyRead_AfterTheCollectorRecordedAMissingExtension_AnswersPreconditionNamingTheExtension()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912101, "hoststats-missing", ct);

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1,$2,$3,$4,$5,0,$6,$7,0)",
            CollectionIdGenerator.Next(), 912101, "hoststats-missing", "pg_host_stats", DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2)),
            "EXTENSION_MISSING", "function pg_sys_cpu_usage_info() does not exist: the system_stats extension is not created in database 'appdb'. Run CREATE EXTENSION system_stats there.");

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = JsonDocument.Parse(await DarlingMcpPgHostStatsTools.GetPgHostStats(dataSource, "hoststats-missing", cancellationToken: ct));

        Assert.Equal("precondition", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("system_stats", doc.RootElement.GetRawText(), StringComparison.Ordinal);
    }
}
