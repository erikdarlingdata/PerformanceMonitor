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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test works inside the scratch database it creates and drops. */

/// <summary>
/// The rows of the Query Store duration trend statements. A plain table stands in for the hourly rollup, so its rows at and after
/// the seam are exact. Every time below is relative to <see cref="Seam"/>, where the rollup ends and the raw rows begin.
/// </summary>
public sealed class QueryStoreTrendRollupRowsLiveTests
{
    private const int ServerId = -1467301;
    private const int OtherServerId = -1467302;
    private static readonly DateTime Seam = new(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);

    private sealed record Point(DateTime At, double? DurationPerSecond, double? ExecutionsPerSecond, long? Executions, double? Covered, DateTime? End);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRollupServesTheHoursBelowTheSeam_AndEachRawIntervalAboveItIsRatedOverItsOwnLength(bool withDatabaseFilter)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        var sql = QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter);
        var start = Seam.AddHours(-4.5);
        var end = Seam.AddHours(3);

        /* The hour at -6 ends before the range, the one at -5 overlaps its start, -4 is quiet, and the seam's own hour is the raw rows'. */
        await SeedHourAsync(connection, ServerId, "a", -6, 9_000_000, 9_000, ct);
        await SeedHourAsync(connection, ServerId, "a", -5, 7_200_000, 3_600, ct);
        await SeedHourAsync(connection, ServerId, "b", -5, 3_600_000, 1_800, ct);
        await SeedHourAsync(connection, ServerId, "a", -3, 3_600_000, 360, ct);
        await SeedHourAsync(connection, OtherServerId, "a", -3, 9_000_000, 9_000, ct);
        await SeedHourAsync(connection, ServerId, "a", 0, 9_000_000, 9_000, ct);

        /* Started before the seam and already read before it: the rollup's work, though the raw scan reaches it. */
        await SeedAsync(connection, new("a", Seam.AddHours(-2), Seam.AddHours(-1), Seam.AddMinutes(-30), 9_000), ct);

        /* The interval at the seam: the last of three snapshots, and seven more that each differ from it in one part of the identity. */
        var close = Seam.AddMinutes(30);
        var read = Seam.AddMinutes(31);
        await SeedAsync(connection, new("a", Seam, close, Seam.AddMinutes(10), 100), ct);
        await SeedAsync(connection, new("a", Seam, close, read, 200), ct);
        await SeedAsync(connection, new("a", Seam, close, read, 150), ct);
        var later = read.AddMinutes(1);
        await SeedAsync(connection, new("b", Seam, close, later, 1), ct);
        await SeedAsync(connection, new("a", Seam, close, later, 2) { Query = 2 }, ct);
        await SeedAsync(connection, new("a", Seam, close, later, 4) { Plan = 2 }, ct);
        await SeedAsync(connection, new("a", Seam, close, later, 8) { Interval = 2 }, ct);
        await SeedAsync(connection, new("a", Seam, close, later, 16) { FirstExecution = Seam.AddMinutes(5) }, ct);
        await SeedAsync(connection, new("a", Seam, close, later, 32) { ExecutionType = "Aborted" }, ct);
        await SeedAsync(connection, new("a", Seam, close, later, 64) { Role = "PRIMARY" }, ct);
        await SeedAsync(connection, new("a", Seam, close, later, 9_000) { Server = OtherServerId }, ct);

        /* Rows with no interval start count at their collection time: one on each side of the seam, one inside, one at the end. */
        await SeedAsync(connection, new("a", null, null, Seam.AddMinutes(-1), 9_000), ct);
        await SeedAsync(connection, new("a", null, null, Seam, 128), ct);
        await SeedAsync(connection, new("a", null, null, Seam.AddMinutes(165), 90), ct);
        await SeedAsync(connection, new("a", null, null, end, 9_000), ct);

        /* After a quiet hour. The scan reads collections from an hour below the seam to a day after the end, both ends in. */
        var two = Seam.AddHours(2);
        await SeedAsync(connection, new("a", two, end, end.AddMinutes(1), 3_600) { Duration = 500 }, ct);
        await SeedAsync(connection, new("late", two, end, end.AddDays(1), 720) { Duration = 500 }, ct);
        await SeedAsync(connection, new("late", two, end, end.AddDays(1).AddMinutes(1), 9_000) { Duration = 500 }, ct);
        await SeedAsync(connection, new("early", two, end, Seam.AddHours(-1), 36) { Duration = 500 }, ct);
        await SeedAsync(connection, new("too early", two, end, Seam.AddMinutes(-61), 9_000) { Duration = 500 }, ct);

        /* An interval that stored no end is rated over the time since the point before it. */
        await SeedAsync(connection, new("a", two.AddMinutes(30), null, end, 180), ct);
        await SeedAsync(connection, new("a", end, end.AddHours(1), end.AddHours(1), 9_000), ct);

        Point[] expected =
        [
            new(Seam.AddHours(-5), 3, 1.5, 5_400, null, null),
            new(Seam.AddHours(-3), 1, 0.1, 360, null, null),
            new(Seam, 0.252778, 0.252778, 455, null, close),
            new(two, 0.605, 1.21, 4_356, null, end),
            new(two.AddMinutes(30), 0.1, 0.1, 180, null, null),
            new(two.AddMinutes(45), 0.1, 0.1, 90, null, null),
        ];
        Assert.Equal(expected, await ReadRollupAsync(connection, sql, withDatabaseFilter, start, end, ct));

        /* Below the seam the range alone bounds the hours: one that ends at the start and one that begins at the end are out. */
        Assert.Empty(await ReadRollupAsync(connection, sql, withDatabaseFilter, Seam.AddHours(-4), Seam.AddHours(-3), ct));
        Assert.Equal([expected[1]], await ReadRollupAsync(connection, sql, withDatabaseFilter, Seam.AddHours(-3), Seam.AddHours(-2), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARangeLongAfterTheSeam_ReadsRawRowsFromADayAndAnHourBeforeIt_NotFromTheSeam(bool withDatabaseFilter)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        var start = Seam.AddDays(3);
        var scanStart = start.AddHours(-25);
        await SeedAsync(connection, new("a", start, null, scanStart, 10), ct);
        await SeedAsync(connection, new("b", start, null, scanStart.AddMinutes(-1), 9_000), ct);
        await SeedAsync(connection, new("a", null, null, start, 5), ct);
        await SeedAsync(connection, new("a", null, null, start.AddMinutes(-1), 9_000), ct);

        /* Nothing before the point and no stored end, so its rate is unknown and not zero. */
        Assert.Equal(
            [new Point(start, null, null, 15, null, null)],
            await ReadRollupAsync(connection, QueryStoreTrendRouting.BuildRollupTrendSql(withDatabaseFilter), withDatabaseFilter, start, start.AddHours(1), ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRawRead_TakesCollectionsFromADayBeforeTheRangeToThirtyDaysAfterIt(bool viewer)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        var end = Seam.AddHours(1);
        await SeedAsync(connection, new("a", Seam, end, Seam.AddDays(-1), 10), ct);
        await SeedAsync(connection, new("b", Seam, end, Seam.AddDays(-1).AddMinutes(-1), 9_000), ct);
        await SeedAsync(connection, new("c", Seam, end, end.AddDays(30), 20), ct);
        await SeedAsync(connection, new("c", Seam, end, end.AddDays(30).AddMinutes(1), 9_000), ct);

        var sql = viewer ? ViewerDataService.QueryStoreDurationTrendSql : DarlingTrendReader.QueryStoreDurationTrendFilteredSql;
        var point = Assert.Single(await ReadAsync(connection, sql, [Seam, end], filter: true, ct));
        Assert.Equal((Seam, (double?)0.008333), (point.At, point.ExecutionsPerSecond));
    }

    private static Task<List<Point>> ReadRollupAsync(
        NpgsqlConnection connection, string sql, bool withDatabaseFilter, DateTime start, DateTime end, CancellationToken ct) =>
        ReadAsync(connection, sql, [start, end, Seam], withDatabaseFilter, ct);

    private static async Task<List<Point>> ReadAsync(NpgsqlConnection connection, string sql, DateTime[] times, bool filter, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(ServerId);
        foreach (var time in times)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = time });
        }

        if (filter)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = DBNull.Value });
        }

        var points = new List<Point>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        /* The viewer's raw read returns no count. */
        var hasCount = Enumerable.Range(0, reader.FieldCount).Any(i => reader.GetName(i) == "execution_count");
        while (await reader.ReadAsync(ct))
        {
            double? Number(string name) => reader[name] is DBNull ? null : Math.Round(Convert.ToDouble(reader[name], CultureInfo.InvariantCulture), 6);
            points.Add(new(
                (DateTime)reader["collection_time"],
                Number("duration_ms_per_second"),
                Number("executions_per_second"),
                hasCount ? reader["execution_count"] as long? : null,
                Number("covered_seconds"),
                reader["interval_end"] as DateTime?));
        }

        return points;
    }

    private static Task SeedHourAsync(
        NpgsqlConnection connection, int serverId, string database, int hour, long durationUs, long executions, CancellationToken ct) =>
        ExecAsync(connection, "INSERT INTO collect.query_store_stats_corrected_hourly VALUES ($1, $2, $3, $4, $5)", ct,
            serverId, database, Seam.AddHours(hour), (decimal)durationUs, (decimal)executions);

    /// <summary>One collected row. The rows of one interval differ only in when they were read and in what they had counted.</summary>
    private sealed record Row(string Database, DateTime? Started, DateTime? Ended, DateTime Collected, long Executions)
    {
        public int Server { get; init; } = ServerId;
        public long Query { get; init; } = 1;
        public long Plan { get; init; } = 1;
        public long Interval { get; init; } = (long)((Started ?? Collected) - Seam).TotalMinutes;
        public DateTime FirstExecution { get; init; } = Seam;
        public string ExecutionType { get; init; } = "Regular";
        public string? Role { get; init; }
        public long Duration { get; init; } = 1_000;
    }

    private static Task SeedAsync(NpgsqlConnection connection, Row row, CancellationToken ct) =>
        StoreRowSeed.InsertAsync(connection, "query_store_stats", row.Server, "trend-rows", row.Collected, ct,
            ("database_name", row.Database),
            ("query_id", row.Query),
            ("plan_id", row.Plan),
            ("runtime_stats_interval_id", row.Interval),
            ("first_execution_time", row.FirstExecution),
            ("execution_type_desc", row.ExecutionType),
            ("replica_role", row.Role),
            ("interval_start_time_utc", row.Started),
            ("interval_end_time_utc", row.Ended),
            ("execution_count", row.Executions),
            ("avg_duration_us", row.Duration));

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        return await ScratchPostgres.CreateAsync(baseCs!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, """
            CREATE TABLE collect.query_store_stats_corrected_hourly
                (server_id integer, database_name text, bucket timestamp, duration_us_weighted_sum numeric, execution_count_sum numeric)
            """, ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
