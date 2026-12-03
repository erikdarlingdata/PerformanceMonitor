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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8881, Darling's half, against live PostgreSQL: the tempdb log columns written by V269 (or the generated table) come back through the
/// alert read as the log's percent, reasons and holder, and a row stored without them reads back null, never zero.
/// </summary>
[Collection("live-postgres")]
public sealed class TempDbLogSpaceLiveTests
{
    /* #1776 own-store: negative sentinel server ids no registered server uses; the rows are deleted in the cleanup. */
    private const int Logged = -9881, Unlogged = -9882, Charted = -9883;

    [Fact]
    public async Task TheAlertRead_ReturnsTheLogAndItsHolder_AndNullForARowWithoutIt()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live tempdb log test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        var adapter = new DarlingAlertReadAdapter(dataSource);

        var bodySucceeded = false;
        try
        {
            await DeleteAsync(connection, ct);
            var now = DateTime.UtcNow;
            await InsertAsync(connection, Logged, now, withLog: true, ct);
            await InsertAsync(connection, Unlogged, now, withLog: false, ct);

            var logged = await adapter.GetTempDbSpaceAsync(Logged.ToString(CultureInfo.InvariantCulture), ct);
            Assert.NotNull(logged);
            Assert.Equal(91.25, logged!.LogUsedPercent!.Value, precision: 2);
            Assert.Equal(2048d, logged.LogTotalMb!.Value, precision: 2);
            Assert.Equal("ACTIVE_TRANSACTION", logged.LogReuseWaitDesc);
            Assert.Equal("ACTIVE_TRANSACTION", logged.LogTruncationHoldupReason);
            Assert.Equal(57, logged.HolderSessionId);
            Assert.Equal("etl_login", logged.HolderLoginName);
            Assert.Equal("nightly load", logged.HolderProgramName);
            Assert.Equal(734003200L, logged.HolderLogBytesUsed);
            Assert.NotNull(logged.HolderBeginTimeUtc);

            var unlogged = await adapter.GetTempDbSpaceAsync(Unlogged.ToString(CultureInfo.InvariantCulture), ct);
            Assert.NotNull(unlogged);
            Assert.Equal(100d, unlogged!.TotalReservedMb, precision: 2);
            Assert.Null(unlogged.LogUsedPercent);
            Assert.Null(unlogged.LogTruncationHoldupReason);
            Assert.Null(unlogged.HolderSessionId);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, (c, token) => DeleteAsync(c, token));
        }
    }

    /// <summary>
    /// #8881 second step against live PostgreSQL: the chart read the viewer makes and the bucketed read the web page's tempdb chart is built from both
    /// carry the log's used MB (null, never zero, for a row stored without the log), and the holder read says who holds the newest collection's log.
    /// </summary>
    [Fact]
    public async Task TheChartReads_CarryLogUsedMb_AndTheHolderLineComesFromTheNewestCollection()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live tempdb log test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(connectionString!);
        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            await DeleteAsync(connection, ct);
            var now = DateTime.UtcNow;
            var oldest = now.AddMinutes(-30);
            var middle = now.AddMinutes(-20);
            var newest = now.AddMinutes(-10);
            await InsertAsync(connection, Charted, oldest, withLog: false, ct);
            await InsertChartedAsync(connection, middle, usedMb: 409.6, percent: 40, holder: false, ct);
            await InsertChartedAsync(connection, newest, usedMb: 1868.8, percent: 91.25, holder: true, ct);
            var start = now.AddHours(-1);
            var end = now.AddMinutes(1);

            var viewerTrend = await viewer.GetTempDbTrendAsync(Charted, start, end, ct);
            Assert.Equal(3, viewerTrend.Count);
            Assert.Null(viewerTrend[0].LogUsedMb);
            Assert.Equal(409.6, viewerTrend[1].LogUsedMb!.Value, precision: 2);
            Assert.Equal(1868.8, viewerTrend[2].LogUsedMb!.Value, precision: 2);

            var webBuckets = await DarlingDataReader.GetTempDbBucketsAsync(dataSource, Charted, start, end, bucketMinutes: 1, ct);
            Assert.Equal(3, webBuckets.Count);
            Assert.Null(webBuckets[0].PeakLogUsedMb);
            Assert.Equal(409.6, webBuckets[1].PeakLogUsedMb!.Value, precision: 2);
            Assert.Equal(1868.8, webBuckets[2].PeakLogUsedMb!.Value, precision: 2);

            const string expected = "Oldest tempdb log transaction: session 57, login etl_login, program nightly load, open 14 minutes, 700 MB of log used. Log truncation is held up by ACTIVE_TRANSACTION.";
            var viewerHolder = await viewer.GetNewestTempDbLogHolderAsync(Charted, start, end, ct);
            var webHolder = await DarlingDataReader.GetNewestTempDbLogHolderAsync(dataSource, Charted, start, end, ct);
            /* The Viewer caption names the login. The web page draws log_holder_note, which is Build(holder) with the login left out (#10369). */
            const string expectedWeb = "Oldest tempdb log transaction: session 57, program nightly load, open 14 minutes, 700 MB of log used. Log truncation is held up by ACTIVE_TRANSACTION.";
            Assert.Equal(expected, TempDbLogHolderLine.Build(viewerHolder, includeLogin: true));
            Assert.Equal(expectedWeb, TempDbLogHolderLine.Build(webHolder));

            /* A window that ends before the holder's collection has a newest collection with no holder, so no line. */
            var before = await DarlingDataReader.GetNewestTempDbLogHolderAsync(dataSource, Charted, start, middle.AddMinutes(1), ct);
            Assert.NotNull(before);
            Assert.Null(TempDbLogHolderLine.Build(before));
            Assert.Null(await DarlingDataReader.GetNewestTempDbLogHolderAsync(dataSource, Charted, now.AddDays(-3), now.AddDays(-2), ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, (c, token) => DeleteAsync(c, token));
        }
    }

    [Fact]
    public async Task GetTempDbTrend_SurfacesPeakHistoricalHolderWhenCleared_AndIgnoresNothingWithNoHolder()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live tempdb log space test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(connectionString!);

        var bodySucceeded = false;
        const string peakServerName = "darling-tempdb-peak-holder-e2e";
        var peakServerId = ServerIdHelper.GetDeterministicHashCode(peakServerName);
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, peakServerId, peakServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM tempdb_stats WHERE server_id = $1", peakServerId);

            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var tSpike = now.AddMinutes(-20);
            var tCleared = now.AddMinutes(-5);
            var tNothingOnly = now.AddMinutes(-15);

            /* (c) log_reuse_wait_desc = NOTHING with high percent and NO holder (#9247), AND a routine 3%-used
               ACTIVE_TRANSACTION with NO holder (below the 50% floor): neither may invent noise. */
            await InsertPeakRowAsync(connection, peakServerId, peakServerName, tNothingOnly, 1800, 90.0, "NOTHING", null, null, null, null, null, ct);
            await InsertPeakRowAsync(connection, peakServerId, peakServerName, tNothingOnly.AddMinutes(1), 60, 3.0, "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", null, null, null, null, ct);
            var nothingPeak = await DarlingDataReader.GetPeakTempDbLogHolderAsync(dataSource, peakServerId, now.AddHours(-1), now.AddMinutes(1), ct);
            Assert.Null(nothingPeak);

            using (var nothingJson = JsonDocument.Parse(await DarlingMcpDataTools.GetTempDbTrend(dataSource, peakServerName, hours_back: 1, cancellationToken: ct)))
            {
                var root = nothingJson.RootElement;
                Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_session_id").ValueKind);
                Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_source").ValueKind);
                Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_captured_at").ValueKind);
                Assert.False(root.TryGetProperty("peak_log_holder", out _));
            }

            /* (a) Active holder on newest sample -> log_holder_source = latest_sample. */
            await InsertPeakRowAsync(connection, peakServerId, peakServerName, tSpike, 1960, 96.0, "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 88, "bulk_loader", "BulkLoader", 1_500_000_000L, ct);
            using (var activeJson = JsonDocument.Parse(await DarlingMcpDataTools.GetTempDbTrend(dataSource, peakServerName, hours_back: 1, as_of: tSpike.AddMinutes(1).ToString("o"), cancellationToken: ct)))
            {
                var root = activeJson.RootElement;
                Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
                Assert.Equal("bulk_loader", root.GetProperty("log_holder_login_name").GetString());
                Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
                Assert.Equal(DateTime.SpecifyKind(tSpike, DateTimeKind.Unspecified).ToString("o"), root.GetProperty("log_holder_captured_at").GetString());
            }

            /* (b) Spike cleared before newest sample -> surfaces historical holder with peak_in_window + captured_at. */
            await InsertPeakRowAsync(connection, peakServerId, peakServerName, tCleared, 200, 10.0, "NOTHING", null, null, null, null, null, ct);
            using (var clearedJson = JsonDocument.Parse(await DarlingMcpDataTools.GetTempDbTrend(dataSource, peakServerName, hours_back: 1, cancellationToken: ct)))
            {
                var root = clearedJson.RootElement;
                Assert.Equal("NOTHING", root.GetProperty("log_reuse_wait_desc").GetString());
                Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
                Assert.Equal("bulk_loader", root.GetProperty("log_holder_login_name").GetString());
                Assert.Equal("peak_in_window", root.GetProperty("log_holder_source").GetString());
                Assert.Equal(DateTime.SpecifyKind(tSpike, DateTimeKind.Unspecified).ToString("o"), root.GetProperty("log_holder_captured_at").GetString());
                Assert.Contains("session 88", root.GetProperty("log_holder_note").GetString(), StringComparison.Ordinal);
                Assert.DoesNotContain("is held up by", root.GetProperty("log_holder_note").GetString(), StringComparison.Ordinal);
            }

            /* (d) Empty window -> null peak holder. */
            Assert.Null(await DarlingDataReader.GetPeakTempDbLogHolderAsync(dataSource, peakServerId, now.AddDays(-3), now.AddDays(-2), ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (c, token) =>
            {
                await DarlingMcpTestData.ExecAsync(c, token, "DELETE FROM tempdb_stats WHERE server_id = $1", peakServerId);
                await DarlingMcpTestData.ExecAsync(c, token, "DELETE FROM servers WHERE server_id = $1", peakServerId);
                await DeleteAsync(c, token);
            });
        }
    }

    private static async Task InsertPeakRowAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime collectionTimeUtc,
        double usedMb, double percent, string? reuseWait, string? holdup,
        int? sessionId, string? loginName, string? programName, long? logBytesUsed, CancellationToken ct)
    {
        const string sql = @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason, holder_session_id, holder_login_name,
    holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, $4, 100, 900, 2048, $5, $6, $7, $8, $9, $10, $11, $12, $13)";
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        var stamp = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified);
        command.Parameters.AddWithValue(collectionTimeUtc.Ticks ^ serverId);
        command.Parameters.AddWithValue(stamp);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(usedMb);
        command.Parameters.AddWithValue(percent);
        command.Parameters.AddWithValue((object?)reuseWait ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)holdup ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)sessionId ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)loginName ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)programName ?? DBNull.Value);
        command.Parameters.AddWithValue(sessionId.HasValue ? stamp.AddMinutes(-10) : (object)DBNull.Value);
        command.Parameters.AddWithValue((object?)logBytesUsed ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertChartedAsync(NpgsqlConnection connection, DateTime collectionTimeUtc, double usedMb, double percent, bool holder, CancellationToken ct)
    {
        var sql = @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason, holder_session_id, holder_login_name,
    holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1, $2, $3, 'sentinel', 100, 900, 2048, $4, $5, 'ACTIVE_TRANSACTION', 'ACTIVE_TRANSACTION', $6, $7, $8, $9, $10)";
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        var stamp = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified);
        command.Parameters.AddWithValue(collectionTimeUtc.Ticks);
        command.Parameters.AddWithValue(stamp);
        command.Parameters.AddWithValue(Charted);
        command.Parameters.AddWithValue(usedMb);
        command.Parameters.AddWithValue(percent);
        command.Parameters.AddWithValue(holder ? 57 : (object)DBNull.Value);
        command.Parameters.AddWithValue(holder ? "etl_login" : (object)DBNull.Value);
        command.Parameters.AddWithValue(holder ? "nightly load" : (object)DBNull.Value);
        command.Parameters.AddWithValue(holder ? stamp.AddMinutes(-14) : (object)DBNull.Value);
        command.Parameters.AddWithValue(holder ? 734003200L : (object)DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertAsync(NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, bool withLog, CancellationToken ct)
    {
        var sql = withLog
            ? @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb,
    log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason, holder_session_id, holder_login_name,
    holder_program_name, holder_begin_time, holder_log_bytes_used, holder_log_bytes_reserved)
VALUES ($1, $2, $3, 'sentinel', 100, 900, 2048, 1868.8, 91.25, 'ACTIVE_TRANSACTION', 'ACTIVE_TRANSACTION', 57, 'etl_login', 'nightly load', $2, 734003200, 1048576000)"
            : @"INSERT INTO tempdb_stats (collection_id, collection_time, server_id, server_name, total_reserved_mb, unallocated_mb)
VALUES ($1, $2, $3, 'sentinel', 100, 900)";
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        command.Parameters.AddWithValue(collectionTimeUtc.Ticks);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM tempdb_stats WHERE server_id IN ({Logged}, {Unlogged}, {Charted});", connection) { CommandTimeout = 60 };
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
