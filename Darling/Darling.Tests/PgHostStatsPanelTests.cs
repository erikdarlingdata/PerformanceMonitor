/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Darling.Tests;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #12100 part B1: the panels over <c>get_pg_host_stats</c>. The web page calls the read through the web read dispatch, so the tests drive that
/// dispatch (an empty store, a store whose collector recorded a missing extension, a store with one snapshot), and the Viewer's grid rows are the
/// mapping of a stored row.
/// </summary>
/* #1776 own-store: each live test mints its own scratch database through ScratchPostgres. */
public sealed class PgHostStatsPanelTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the host stats panel tests.");
        return connectionString!;
    }

    private static async Task<JsonDocument> WebReadAsync(NpgsqlDataSource postgres, string serverName)
    {
        var context = new DefaultHttpContext();
        context.Request.QueryString = QueryString.Create(new List<KeyValuePair<string, string?>> { new("server_name", serverName), new("hours_back", "24") });
        return JsonDocument.Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_pg_host_stats"](context, postgres, null!));
    }

    [Fact]
    public async Task TheWebRead_OnAStoreWithNoSnapshot_AnswersUnavailable_NotAnEmptyList()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912110, "hostpanel-none", ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = await WebReadAsync(dataSource, "hostpanel-none");

        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task TheWebRead_AfterTheCollectorRecordedAMissingExtension_AnswersPreconditionNamingCreateExtension()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912111, "hostpanel-missing", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) VALUES ($1,$2,$3,$4,$5,0,$6,$7,0)",
            CollectionIdGenerator.Next(), 912111, "hostpanel-missing", "pg_host_stats", DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2)),
            "EXTENSION_MISSING", "function pg_sys_cpu_usage_info() does not exist: the system_stats extension is not created in database 'appdb'. Run CREATE EXTENSION system_stats there.");

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = await WebReadAsync(dataSource, "hostpanel-missing");

        Assert.Equal("precondition", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("CREATE EXTENSION system_stats", doc.RootElement.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheWebRead_WithOneSnapshot_AnswersTheKeysThePanelTilesAndChartRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912112, "hostpanel-row", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_host_stats
    (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, memory_total_bytes, memory_used_bytes, load_avg_1m, load_avg_5m, load_avg_15m,
     data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes)
VALUES ($1, $2, 912112, 'hostpanel-row', 35, 4, 1000, 600, 2, 1.5, 1, '/data', 1000, 900, 100)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5)));

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        using var doc = await WebReadAsync(dataSource, "hostpanel-row");

        /* The paths PG_HOST_STATS in pg-overview.js reads, and the series PG_HOST_SERIES draws. */
        var latest = doc.RootElement.GetProperty("latest");
        Assert.Equal(35, latest.GetProperty("cpu").GetProperty("busy_percent").GetDouble());
        Assert.Equal(60, latest.GetProperty("memory").GetProperty("used_percent").GetDouble());
        Assert.Equal(1.5, latest.GetProperty("load").GetProperty("avg_5m").GetDouble());
        Assert.Equal(100, latest.GetProperty("data_dir").GetProperty("free_bytes").GetInt64());
        Assert.Equal("/data", latest.GetProperty("data_dir").GetProperty("mount").GetString());
        var point = Assert.Single(doc.RootElement.GetProperty("series").EnumerateArray());
        Assert.Equal(35, point.GetProperty("cpu_busy_percent").GetDouble());
        Assert.Equal(60, point.GetProperty("memory_used_percent").GetDouble());
    }

    [Fact]
    public void TheViewerRows_CarryThePercentsAndLeaveAnUnreportedFigureNull()
    {
        var at = new DateTime(2026, 12, 1, 8, 0, 0, DateTimeKind.Utc);
        var windows = new DarlingPgHostStatsReader.PgHostStatsRow(
            at, 41.5, null, null, null, 8, null,
            16_000, 4_000, null, null, null, null,
            null, null, null,
            null, null, null, null, null);
        var linux = new DarlingPgHostStatsReader.PgHostStatsRow(
            at.AddMinutes(-5), 12, null, null, null, 4, null,
            1_000, 600, null, null, null, null,
            2, 1.5, 1,
            "/data", 1_000, 900, 100, null);

        var rows = ViewerDataService.MapPgHostStats([windows, linux]);

        Assert.Equal(2, rows.Count);
        Assert.Equal(41.5, rows[0].CpuBusyPercent);
        Assert.Equal(25, rows[0].MemoryUsedPercent);
        Assert.Null(rows[0].Load1M);
        Assert.Null(rows[0].DataDirFreeBytes);
        Assert.Null(rows[0].DataDirFreePercent);
        Assert.Equal(at, rows[0].CollectionTimeUtc);
        Assert.Equal(2, rows[1].Load1M);
        Assert.Equal(10, rows[1].DataDirFreePercent);
        Assert.Equal("/data", rows[1].DataDirMount);
    }

    [Fact]
    public void TheViewerRows_ShowBytesWithAUnit_AndKeepTheNumberToSortBy()
    {
        var at = new DateTime(2026, 12, 1, 8, 0, 0, DateTimeKind.Utc);
        DarlingPgHostStatsReader.PgHostStatsRow Row(long used, long? free) => new(
            at, 1, null, null, null, 4, null,
            32L << 30, used, null, null, null, null,
            2, 1.5, 1,
            "/data", 64L << 30, null, free, null);

        var rows = ViewerDataService.MapPgHostStats([Row(9L << 20, null), Row(20L << 30, 3L << 30)]);

        Assert.EndsWith(" MB", rows[0].MemoryUsed, StringComparison.Ordinal);
        Assert.EndsWith(" GB", rows[1].MemoryUsed, StringComparison.Ordinal);
        Assert.EndsWith(" GB", rows[1].MemoryTotal, StringComparison.Ordinal);
        Assert.EndsWith(" GB", rows[1].DataDirFree, StringComparison.Ordinal);
        Assert.Equal("", rows[0].DataDirFree);
        /* As text "9..." sorts after "20...", so the column sorts by the raw figure. */
        Assert.True(rows[0].MemoryUsedBytes < rows[1].MemoryUsedBytes);
    }
}
