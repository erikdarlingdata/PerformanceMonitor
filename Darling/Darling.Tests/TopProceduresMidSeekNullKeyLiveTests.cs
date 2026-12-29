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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Line = (string Database, string Schema, string Object, string Type, long Executions, long CpuUs, long ElapsedUs);

namespace Darling.Tests;

/// <summary>
/// #11878: the top-procedures mid route's per-winner seek reads a winner with a NULL database or object NULL-safely, so a NULL-key winner's rows
/// are summed on their own key and ranked at the winner's own place. The store has the interval hourly rollup (the mid), the name index (the seek)
/// and rows on both sides of the seek boundary (a day before now): the rows after it are read per winner, the rows before it by the join.
///
/// <para><b>The seed.</b> A window of 48 whole hours ending at the current hour. An anchor row in the first mid hour gives the rollup a floor at the
/// mid's start. One keyed procedure has a row 36 hours back (before the boundary) and a row 6 hours back (after it). Each test adds its own
/// procedures. Every row is an honest sample (interval 300). Each test pins the page as literals.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database, because it builds continuous aggregates the shared fixture must never inherit.</para>
/// </summary>
public sealed class TopProceduresMidSeekNullKeyLiveTests
{
    private const int ServerId = -1187801;
    private const string ServerName = "a11878-mid-seek-null-key";
    private const int Top = 10;

    /// <summary>One sample: <c>HoursBack</c> hours and <c>Minute</c> minutes after the hour that many hours before the window's end.</summary>
    private sealed record Seed(int HoursBack, int Minute, string? Database, string? Schema, string? Object, string Type, long Executions, long Cpu, long Elapsed);

    private static readonly Seed[] Common =
    [
        new(47, 5, "Sales", "dbo", "usp_Anchor", "P", 1, 10, 20),
        new(36, 5, "Sales", "dbo", "usp_Keyed", "P", 2, 500, 900),
        new(6, 0, "Sales", "dbo", "usp_Keyed", "P", 3, 700, 1100),
    ];

    private static readonly Line Anchor = ("Sales", "dbo", "usp_Anchor", "P", 1, 10, 20);

    private static readonly Line Keyed = ("Sales", "dbo", "usp_Keyed", "P", 5, 1200, 2000);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A NULL-database winner with two samples after the seek boundary: its sums and its place (first by CPU) come back.</summary>
    [Fact]
    public Task ANullDatabaseWinner_ComesBackWithItsSums_AndItsRankPlace() =>
        WithMidStoreAsync(
            [
                new(6, 0, null, "dbo", "usp_NullDb", "P", 4, 900, 1500),
                new(5, 0, null, "dbo", "usp_NullDb", "P", 6, 1100, 1800),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("", "dbo", "usp_NullDb", "P", 10, 2000, 3300),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>A winner with a database and a NULL object, two samples after the seek boundary: its sums and its place (first by CPU) come back.</summary>
    [Fact]
    public Task ANullObjectWinner_ComesBackWithItsSums_AndItsRankPlace() =>
        WithMidStoreAsync(
            [
                new(4, 0, "Sales", "dbo", null, "P", 7, 1500, 2500),
                new(3, 0, "Sales", "dbo", null, "P", 2, 300, 500),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("Sales", "dbo", "", "P", 9, 1800, 3000),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>
    /// One NULL-database name holds two object types. The seek statement returns one row per type, each with its own sums, both at the winner's
    /// place (ordered by type). The routed read sees a repeated name in that page and reads the raw statement instead, whose page ranks each type on
    /// its own CPU. Both pages are pinned.
    /// </summary>
    [Fact]
    public Task TwoObjectTypesUnderOneNullKeyName_EachKeepsItsOwnSums() =>
        WithMidStoreAsync(
            [
                new(6, 0, null, "dbo", "usp_TwoTypes", "P", 3, 600, 1000),
                new(5, 0, null, "dbo", "usp_TwoTypes", "P", 2, 400, 700),
                new(4, 0, null, "dbo", "usp_TwoTypes", "FN", 4, 300, 400),
            ],
            async (source, start, end, ct) =>
            {
                var seek = await RunSeekStatementAsync(source, start, end, ct);

                Line[] expectedSeek =
                [
                    ("", "dbo", "usp_TwoTypes", "FN", 4, 300, 400),
                    ("", "dbo", "usp_TwoTypes", "P", 5, 1000, 1700),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expectedSeek, seek);

                var page = await ReadPageAsync(source, start, end, servedByMid: false, ct);

                Line[] expectedRaw =
                [
                    Keyed,
                    ("", "dbo", "usp_TwoTypes", "P", 5, 1000, 1700),
                    ("", "dbo", "usp_TwoTypes", "FN", 4, 300, 400),
                    Anchor,
                ];
                Assert.Equal(expectedRaw, page);
            });

    /// <summary>No winner has a NULL key: the page is the keyed winners alone.</summary>
    [Fact]
    public Task WithNoNullKeyWinner_ThePageIsTheKeyedWinnersAlone() =>
        WithMidStoreAsync(
            [
                new(5, 0, "Sales", "dbo", "usp_Other", "P", 3, 800, 1200),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    Keyed,
                    ("Sales", "dbo", "usp_Other", "P", 3, 800, 1200),
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>A NULL-database winner with a sample before the seek boundary and two after it: the one row adds the part the join reads and the parts the seek reads.</summary>
    [Fact]
    public Task ANullKeyWinnerOnBothSidesOfTheSeekBoundary_AddsTheTwoParts() =>
        WithMidStoreAsync(
            [
                new(36, 10, null, "dbo", "usp_NullBoth", "P", 5, 700, 1300),
                new(6, 0, null, "dbo", "usp_NullBoth", "P", 3, 900, 1700),
                new(5, 0, null, "dbo", "usp_NullBoth", "P", 2, 400, 600),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("", "dbo", "usp_NullBoth", "P", 10, 2000, 3600),
                    Keyed,
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>
    /// Three NULL-key winners on one page: a NULL database, a NULL object under a known database, and both NULL (all in schema dbo), plus a NULL
    /// object under a second database. Each winner is read through its own arm of the seek statement, so each comes back with its own sums at its own
    /// place, and the second database's NULL-object rows are not added to the first database's winner.
    /// </summary>
    [Fact]
    public Task MixedNullKeyWinnersOnOnePage_EachKeepsItsOwnSumsAndRankPlace() =>
        WithMidStoreAsync(
            [
                new(6, 0, null, "dbo", "usp_NullDb", "P", 2, 1300, 2100),
                new(5, 0, null, "dbo", "usp_NullDb", "P", 3, 1500, 2400),
                new(4, 0, "Sales", "dbo", null, "P", 7, 1000, 1700),
                new(3, 0, "Sales", "dbo", null, "P", 2, 600, 900),
                new(4, 0, null, "dbo", null, "P", 4, 2200, 3100),
                new(3, 0, null, "dbo", null, "P", 1, 500, 800),
                new(5, 0, "Other", "dbo", null, "P", 3, 400, 700),
                new(4, 0, "Other", "dbo", null, "P", 1, 300, 500),
            ],
            async (source, start, end, ct) =>
            {
                var page = await ReadPageAsync(source, start, end, servedByMid: true, ct);

                Line[] expected =
                [
                    ("", "dbo", "usp_NullDb", "P", 5, 2800, 4500),
                    ("", "dbo", "", "P", 5, 2700, 3900),
                    ("Sales", "dbo", "", "P", 9, 1600, 2600),
                    Keyed,
                    ("Other", "dbo", "", "P", 4, 700, 1200),
                    Anchor,
                ];
                Assert.Equal(expected, page);
            });

    /// <summary>#14007: the seek statement reads raw rows with plain index scans off, and the setting ends with the read. A view over the table counts
    /// the reads under each setting, in sequences because the read's transaction is rolled back.</summary>
    [Fact]
    public Task TheSeekRead_TurnsPlainIndexScansOff_ForItselfOnly() =>
        WithMidStoreAsync(
            [],
            async (source, start, end, ct) =>
            {
                await using (var connection = await source.OpenConnectionAsync(ct))
                {
                    await RunAsync(connection, """
                        CREATE SCHEMA spy;
                        CREATE SEQUENCE spy.prefetched;
                        CREATE SEQUENCE spy.indexed;
                        CREATE VIEW spy.procedure_stats AS
                        SELECT *
                        FROM collect.procedure_stats
                        WHERE nextval(CASE current_setting('enable_indexscan') WHEN 'off' THEN 'spy.prefetched' ELSE 'spy.indexed' END::regclass) > 0;
                        """, ct);
                }

                Assert.Contains(Keyed, await ReadPageAsync(source, start, end, servedByMid: true, ct));

                await using var after = await source.OpenConnectionAsync(ct);
                await using var seen = new NpgsqlCommand(
                    "SELECT (SELECT is_called FROM spy.prefetched), (SELECT is_called FROM spy.indexed), current_setting('enable_indexscan')", after);
                await using var reader = await seen.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.True(reader.GetBoolean(0), "the read must run with plain index scans off");
                Assert.False(reader.GetBoolean(1), "no part of the read may keep plain index scans");
                Assert.Equal("on", reader.GetString(2));
            },
            searchPath: "spy," + PgSchemaGenerator.SearchPath);

    /// <summary>
    /// The routed read over the window, after proving the route can seek: the name index is there and the mid is planned from the rollup.
    /// <paramref name="servedByMid"/> says whether the mid's page is the one returned.
    /// </summary>
    private static async Task<List<Line>> ReadPageAsync(
        NpgsqlDataSource source, DateTime start, DateTime end, bool servedByMid, CancellationToken ct)
    {
        await PlanMidAsync(source, start, end, ct);

        var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);

        Assert.Equal(RetentionTier.Raw, result.Tier);
        Assert.Equal(servedByMid, result.ServedByHourlyMid);
        return result.Rows
            .Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.ObjectType.Trim(), r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs))
            .ToList();
    }

    /// <summary>The mid the routed read plans for the window: the whole hours after the start, up to the rollup's ceiling.</summary>
    private static async Task<DarlingDataReader.HourlyMid> PlanMidAsync(NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        Assert.True(await ProcedureStatsNameIndex.IsPresentAsync(source, ct), "the store has the name index, so the mid route seeks");
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        var mid = DarlingDataReader.PlanProceduresHourlyMid(rollups, coverage, TopRanking.Cpu, start, end);
        Assert.True(mid is not null, "the rollup settles the window's whole hours, so the mid is planned");
        return mid!;
    }

    /// <summary>The seek statement itself, bound the way the routed read binds it, read as the page its own order gives.</summary>
    private static async Task<List<Line>> RunSeekStatementAsync(
        NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        var mid = await PlanMidAsync(source, start, end, ct);
        var sql = QueryTagReadJoin.Apply(DarlingDataReader.BuildProceduresMidSql(TopRanking.Cpu, mid, seek: true), ServerId, null);

        await using var command = source.CreateCommand(sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        DarlingMcpReadParameters.AddInt(command, Top);
        command.Parameters.Add(DatabaseFilter.All.Parameter());
        command.Parameters.Add(DatabaseFilter.All.ExcludeParameter());
        DarlingMcpReadParameters.AddTimestamp(command, mid.MidStart);
        DarlingMcpReadParameters.AddTimestamp(command, mid.MidEnd);
        DarlingMcpReadParameters.AddTimestamp(command, DarlingDataReader.SeekBoundary(DateTime.UtcNow));

        var rows = new List<Line>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? "" : reader.GetString(2),
                reader.IsDBNull(3) ? "" : reader.GetString(3).Trim(),
                reader.GetInt64(6),
                reader.GetInt64(7),
                reader.GetInt64(8)));
        }

        return rows;
    }

    /// <summary>
    /// Mints a scratch TimescaleDB store with the rollups, the name index and the common seed plus <paramref name="extra"/>, refreshes the rollups over the
    /// seeded hours, and runs the body with a fresh data source (coverage is cached per data source) and the window.
    /// </summary>
    private static async Task WithMidStoreAsync(
        Seed[] extra, Func<NpgsqlDataSource, DateTime, DateTime, CancellationToken, Task> body, string? searchPath = null)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live top procedures mid seek tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The mid route reads a TimescaleDB continuous aggregate.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await RunAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await RunAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);

        var end = FloorToHour(DateTime.UtcNow);
        var start = end.AddHours(-48);
        var bodySucceeded = false;
        try
        {
            var rows = Common.Concat(extra).ToArray();
            for (var i = 0; i < rows.Length; i++)
            {
                await PlantAsync(connection, i, end.AddHours(-rows[i].HoursBack).AddMinutes(rows[i].Minute), rows[i], ct);
            }

            foreach (var view in new[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, start.AddHours(-1));
                refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
                await refresh.ExecuteNonQueryAsync(ct);
            }

            var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString);
            if (searchPath is not null)
            {
                connectionString.SearchPath = searchPath;
            }

            await using var source = NpgsqlDataSource.Create(connectionString.ConnectionString);
            await body(source, start, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task PlantAsync(NpgsqlConnection connection, int index, DateTime at, Seed row, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats
                (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                 delta_execution_count, delta_worker_time, delta_elapsed_time, last_execution_time, sample_interval_seconds)
            VALUES ({ServerId}::bigint * 1000 + $1, $2, {ServerId}, '{ServerName}', $3, $4, $5, $6, $7, $8, $9, $10, $2, 300)
            """, connection);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, (long)index);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Database ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Schema ?? DBNull.Value });
        insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)row.Object ?? DBNull.Value });
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, row.Type);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, "0x" + (row.Object ?? "null"));
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Executions);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Cpu);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, row.Elapsed);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
