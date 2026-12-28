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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: reads only the scratch database each test mints. */
/// <summary>
/// The reads of <c>collect.server_config</c> that need one server's newest value answer the newest value of that one server as of
/// the end of their window (#11009). The analysis facts read is held to the server's newest capture so it does not walk every
/// capture the server has written. Each read is run over a store with several captures per server, a setting that changed between
/// captures, and a NEWER capture from another server, so a bound that took the table's newest capture instead of the server's
/// would fail. The other three reads (max degree of parallelism for the high-DOP count, the plan-analysis server metadata and
/// the Viewer's blocked process threshold) were already cheap and stay as they were, and are pinned here so a later bound keeps
/// their answer.
/// </summary>
[Collection("live-postgres")]
public sealed class ServerConfigLatestValueReadsLiveTests
{
    private const int ServerId = -9481;
    private const int OtherServerId = -9482;
    private const string ServerName = "config-latest";

    private static readonly DateTime s_t1 = new(2026, 3, 1, 8, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime s_t2 = new(2026, 3, 1, 9, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime s_t3 = new(2026, 3, 1, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime s_other = new(2026, 3, 1, 11, 0, 0, DateTimeKind.Unspecified);

    private const string SkipReason =
        "Set DARLING_TEST_PG to a Postgres connection string to run the live server_config latest-value tests (each mints its own scratch database).";

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly string[] s_settings =
    {
        "max degree of parallelism", "cost threshold for parallelism", "max server memory (MB)",
        "blocked process threshold (s)", "priority boost",
    };

    /// <summary>Three captures of the server where every setting changes at each one, and a newer capture from another server with values nobody asked for.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        long id = 1;
        async Task CaptureAsync(int serverId, DateTime at, long maxdop, long ctfp, long memory, long blockedThreshold)
        {
            var values = new Dictionary<string, long>
            {
                ["max degree of parallelism"] = maxdop,
                ["cost threshold for parallelism"] = ctfp,
                ["max server memory (MB)"] = memory,
                ["blocked process threshold (s)"] = blockedThreshold,
                ["priority boost"] = 0,
            };
            foreach (var name in s_settings)
            {
                await using var cmd = new NpgsqlCommand(@"
INSERT INTO collect.server_config
    (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1, $2, $3, $4, $5, $6, $6, TRUE, TRUE)", connection);
                cmd.Parameters.AddWithValue(id++);
                cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, at);
                cmd.Parameters.AddWithValue(serverId);
                cmd.Parameters.AddWithValue(serverId == ServerId ? ServerName : "other");
                cmd.Parameters.AddWithValue(name);
                cmd.Parameters.AddWithValue(values[name]);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        await CaptureAsync(ServerId, s_t1, 16, 5, 1000, 0);
        await CaptureAsync(ServerId, s_t2, 8, 25, 2000, 5);
        await CaptureAsync(ServerId, s_t3, 4, 50, 3000, 0);
        await CaptureAsync(OtherServerId, s_other, 99, 99, 99, 99);
    }

    private static async Task<(NpgsqlConnection Connection, ScratchPostgres Scratch)> OpenSeededAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        return (connection, scratch);
    }

    [Fact]
    public async Task TheAnalysisFactsRead_ReturnsTheNewestValueAtTheWindowEnd_WhenSettingsChangedBetweenCaptures()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenSeededAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        async Task<Dictionary<string, long>> ReadAsync(DateTime windowEnd)
        {
            var rows = new Dictionary<string, long>();
            await using var cmd = new NpgsqlCommand(PgFactCollector.ServerConfigSql, connection);
            cmd.Parameters.AddWithValue(ServerId);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, windowEnd);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows[reader.GetString(0)] = Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
            }

            return rows;
        }

        /* After every capture (and after the other server's newer one): the third capture wins, for this server only. */
        var newest = await ReadAsync(s_other.AddHours(1));
        Assert.Equal(4L, newest["max degree of parallelism"]);
        Assert.Equal(50L, newest["cost threshold for parallelism"]);
        Assert.Equal(3000L, newest["max server memory (MB)"]);
        Assert.Equal(0L, newest["priority boost"]);
        Assert.DoesNotContain("blocked process threshold (s)", newest.Keys);

        /* A window that ended between the second and third captures reads the second. */
        var atSecond = await ReadAsync(s_t2.AddMinutes(30));
        Assert.Equal(8L, atSecond["max degree of parallelism"]);
        Assert.Equal(25L, atSecond["cost threshold for parallelism"]);
        Assert.Equal(2000L, atSecond["max server memory (MB)"]);

        /* A window that ended before the first capture reads nothing. */
        Assert.Empty(await ReadAsync(s_t1.AddMinutes(-1)));
    }

    [Fact]
    public async Task TheHighDopCount_UsesTheNewestMaxDopAtTheWindowEnd_WhenItChangedBetweenCaptures()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenSeededAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        /* One query ran at DOP 16 at 08:30, between the first capture (max degree of parallelism 16) and the second (8). */
        await using (var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     sql_handle, plan_handle, query_text, delta_execution_count, delta_worker_time, delta_elapsed_time,
     delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows, delta_spills,
     min_dop, max_dop, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time)
VALUES
    (1, $1, $2, $3, 'db1', '0xHASH', '0xPLANHASH', '0xSQLH', '0xPLANH', 'SELECT 1', 10, 10000, 20000, 500, 0, 5, 100, 0, 1, 16, 800, 1500, 1600, 3000)", connection))
        {
            insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, s_t1.AddMinutes(30));
            insert.Parameters.AddWithValue(ServerId);
            insert.Parameters.AddWithValue(ServerName);
            await insert.ExecuteNonQueryAsync(ct);
        }

        async Task<long> HighDopAsync(DateTime windowEnd)
        {
            await using var cmd = new NpgsqlCommand(PgFactCollector.QueryStatsSql, connection);
            cmd.Parameters.AddWithValue(ServerId);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, s_t1);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, windowEnd);
            cmd.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = DBNull.Value });
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            return Convert.ToInt64(reader.GetValue(reader.GetOrdinal("high_dop_queries")), CultureInfo.InvariantCulture);
        }

        /* A window ending after the first capture: the server's DOP was 16, so a DOP 16 plan is real. */
        Assert.Equal(1L, await HighDopAsync(s_t1.AddMinutes(45)));
        /* A window ending after the newest capture: the server's DOP is 4, which a plan at DOP 16 cannot have run under. */
        Assert.Equal(0L, await HighDopAsync(s_other.AddHours(1)));
    }

    [Fact]
    public async Task TheServerMetadataRead_ReturnsTheNewestSettings_WhenTheyChangedBetweenCaptures()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenSeededAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;

        await using (var props = new NpgsqlCommand(@"
INSERT INTO collect.server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition)
VALUES (1, $1, $2, $3, 'Edition', '15.0.2000.5', 'RTM', 3)", connection))
        {
            props.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, s_t1);
            props.Parameters.AddWithValue(ServerId);
            props.Parameters.AddWithValue(ServerName);
            await props.ExecuteNonQueryAsync(ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var metadata = await DarlingServerMetadataReader.ReadAsync(dataSource, ServerId, cancellationToken: ct);

        Assert.NotNull(metadata);
        Assert.Equal(4, metadata!.MaxDop);
        Assert.Equal(50, metadata.CostThresholdForParallelism);
        Assert.Equal(3000L, metadata.MaxServerMemoryMB);
    }

    [Fact]
    public async Task TheBlockedProcessThresholdRead_ReadsTheNewestCaptureAtOrBeforeTheWindowStart_WhenItChangedBetweenCaptures()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch) = await OpenSeededAsync(ct);
        await using var _ = scratch;
        await using var __ = connection;
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        static DateTime Utc(DateTime naive) => DateTime.SpecifyKind(naive, DateTimeKind.Utc);

        /* The threshold read 0, then 5, then 0. A window that starts between the second and third captures starts with it on. */
        var onAtStart = await viewer.GetBlockedProcessThresholdOnAsync(ServerId, Utc(s_t2.AddMinutes(30)), Utc(s_other.AddHours(1)), ct);
        Assert.True(onAtStart.OnAtWindowStart);
        Assert.Null(onAtStart.FirstOnInWindow);
        Assert.True(onAtStart.SawZeroSnapshot);

        /* A window that starts after the newest capture (and after the other server's newer one) starts with it off, and saw a zero. */
        var offAtStart = await viewer.GetBlockedProcessThresholdOnAsync(ServerId, Utc(s_other.AddHours(1)), Utc(s_other.AddHours(2)), ct);
        Assert.False(offAtStart.OnAtWindowStart);
        Assert.Null(offAtStart.FirstOnInWindow);
        Assert.True(offAtStart.SawZeroSnapshot);

        /* A window that starts before the second capture sees it come on inside the window. */
        var turnsOn = await viewer.GetBlockedProcessThresholdOnAsync(ServerId, Utc(s_t1.AddMinutes(30)), Utc(s_other.AddHours(1)), ct);
        Assert.False(turnsOn.OnAtWindowStart);
        Assert.Equal(s_t2, turnsOn.FirstOnInWindow);
        Assert.True(turnsOn.SawZeroSnapshot);
    }
}
