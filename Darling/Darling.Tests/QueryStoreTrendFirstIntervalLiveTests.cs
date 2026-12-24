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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13035: the Query Store duration trend returns each interval that overlaps the range, the one that began before it included. An
/// interval that ends at the range's start, or starts at its end, is not returned (#7945).
/// </summary>
/* #1776 own-store: works entirely inside the database ScratchPostgres creates and drops. */
public sealed class QueryStoreTrendFirstIntervalLiveTests
{
    private const string ServerName = "query-store-first-interval-13035";
    private const string Hash = "0xFIRST13035";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly DateTime Day = new(2026, 11, 13, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>A day-long interval that is open across every range below: 10:00 the day before to 10:00.</summary>
    private static readonly DateTime Daily = Day.AddHours(-14);

    public enum Form
    {
        Raw,
        ViewerRaw,
        ViewerTable,
        RollupRawTail,
    }

    [Theory]
    [InlineData(Form.Raw)]
    [InlineData(Form.ViewerRaw)]
    [InlineData(Form.ViewerTable)]
    [InlineData(Form.RollupRawTail)]
    public async Task EachForm_ReturnsTheIntervalsThatOverlapTheRange(Form form)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        if (form == Form.RollupRawTail)
        {
            await EnableTimescaleAsync(connection, ct);
        }

        var wide = form == Form.ViewerTable;
        await SeedAsync(connection, "daily", Daily, TimeSpan.FromDays(1), wide, ct);
        foreach (var hour in new[] { 6, 7, 8 })
        {
            await SeedAsync(connection, "hourly", Day.AddHours(hour), TimeSpan.FromHours(1), wide, ct);
        }

        await SeedAsync(connection, "no_end", Day.AddHours(9), TimeSpan.FromHours(1), wide, ct, storesEnd: false);
        if (form == Form.RollupRawTail)
        {
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        }

        await using var postgres = Source(scratch);
        Task<List<DateTime>> Read(TimeSpan start, TimeSpan end) => ReadAsync(form, postgres, Day + start, Day + end, ct);

        /* Inside one hour, across an hour's end, and exactly one hour. */
        Assert.Equal([Daily, Day.AddHours(7)], await Read(new(7, 5, 0), new(7, 29, 0)));
        Assert.Equal([Daily, Day.AddHours(7), Day.AddHours(8)], await Read(new(7, 50, 0), new(8, 20, 0)));
        Assert.Equal([Daily, Day.AddHours(7)], await Read(new(7, 0, 0), new(8, 0, 0)));
        /* A row that stored no end counts from its start. */
        Assert.Equal([Daily, Day.AddHours(8), Day.AddHours(9)], await Read(new(8, 50, 0), new(9, 20, 0)));
        Assert.Equal([Daily], await Read(new(9, 5, 0), new(9, 30, 0)));
        /* The day-long interval ends at the start. */
        Assert.Empty(await Read(new(10, 0, 0), new(10, 30, 0)));
    }

    [Fact]
    public async Task TheRollup_ReturnsTheHourThatOverlapsTheStart_AndEachIntervalAtTheSplitOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await EnableTimescaleAsync(connection, ct);
        foreach (var hour in new[] { 6, 7, 8 })
        {
            await SeedAsync(connection, "hourly", Day.AddHours(hour), TimeSpan.FromHours(1), wide: false, ct);
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await ExecAsync(connection, $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)", ct);
        }

        foreach (var view in new[] { TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView })
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', timestamp '2026-11-13 06:00', timestamp '2026-11-13 08:00')", ct);
        }

        await using var postgres = Source(scratch);
        var route = await QueryStoreTrendRouting.ResolveAsync(postgres, ct);
        Assert.Equal(Day.AddHours(8), route.RawStartUtc);

        async Task<(DateTime, long?)[]> Read(TimeSpan start, TimeSpan end) =>
            (await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, ServerId, Day + start, Day + end, route, ct))
                .Select(p => (p.CollectionTime, p.ExecutionCount)).ToArray();

        Assert.Equal([(Day.AddHours(7), 10L)], await Read(new(7, 5, 0), new(7, 29, 0)));
        Assert.Equal([(Day.AddHours(7), 10L), (Day.AddHours(8), 10L)], await Read(new(7, 50, 0), new(8, 20, 0)));
        Assert.Equal([(Day.AddHours(7), 10L)], await Read(new(7, 0, 0), new(8, 0, 0)));
        Assert.Equal([(Day.AddHours(8), 10L)], await Read(new(8, 0, 0), new(9, 0, 0)));
        Assert.Equal([(Day.AddHours(8), 10L)], await Read(new(8, 20, 0), new(8, 40, 0)));
    }

    [Fact]
    public async Task TheTool_CoversTheRangeFromItsStart_AndTheFleetSummaryLeavesTheEarlierIntervalOut()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await SeedAsync(connection, "began_before", Day.AddHours(7), TimeSpan.FromHours(1), wide: false, ct);
        await SeedAsync(connection, "began_inside", Day.AddHours(8), TimeSpan.FromHours(1), wide: false, ct);
        await using var postgres = Source(scratch);

        var trend = JsonNode.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            postgres, ServerName, hours_back: 1, as_of: "2026-11-13T08:20:00Z", cancellationToken: ct))!;

        Assert.Equal(2, trend["trend"]!.AsArray().Count);
        Assert.Equal(new DateTimeOffset(Day.AddHours(7), TimeSpan.Zero), DateTimeOffset.Parse((string)trend["trend"]![0]!["time"]!, System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(new DateTimeOffset(Day.AddMinutes(440), TimeSpan.Zero), DateTimeOffset.Parse((string)trend["effective_start"]!, System.Globalization.CultureInfo.InvariantCulture));
        Assert.Equal(1.0, (double)trend["effective_hours_back"]!);
        Assert.False((bool)trend["window_truncated"]!);

        /* A total over the range keeps to the intervals that start inside it. */
        var fleet = JsonNode.Parse(await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(
            postgres, Hash, 1, as_of: "2026-11-13T08:20:00Z", limit: 200, cancellationToken: ct))!;
        Assert.Equal(["began_inside"], fleet["servers"]!.AsArray()
            .Where(r => (string?)r!["source"] == DarlingMcpQueryFleetSummaryTools.QueryStoreSource)
            .Select(r => (string)r!["database_name"]!));
    }

    private static async Task<List<DateTime>> ReadAsync(Form form, NpgsqlDataSource postgres, DateTime start, DateTime end, CancellationToken ct)
    {
        if (form is Form.Raw or Form.RollupRawTail)
        {
            /* The split sits two days back, so the raw arm serves the whole range. */
            var route = form == Form.Raw
                ? QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly
                : new QueryStoreTrendRouting.QueryStoreTrendRoute(true, Day.AddDays(-2), null);
            return (await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, ServerId, start, end, route, ct)).Select(p => p.CollectionTime).ToList();
        }

        await using var command = postgres.CreateCommand(form == Form.ViewerRaw ? ViewerDataService.QueryStoreDurationTrendSql : ViewerDataService.QueryStoreDurationTrendTableSql);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = start, NpgsqlDbType = NpgsqlDbType.Timestamp });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end, NpgsqlDbType = NpgsqlDbType.Timestamp });
        if (form == Form.ViewerTable)
        {
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end, NpgsqlDbType = NpgsqlDbType.Timestamp });
        }

        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        var times = new List<DateTime>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            times.Add(reader.GetDateTime(0));
        }

        return times;
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13035 live test.");
        return await ScratchPostgres.CreateAsync(baseCs!, ct);
    }

    private static NpgsqlDataSource Source(ScratchPostgres scratch) =>
        NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static async Task EnableTimescaleAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
    }

    /// <summary>One interval of ten executions, last collected halfway through it.</summary>
    private static Task SeedAsync(NpgsqlConnection connection, string database, DateTime started, TimeSpan length, bool wide, CancellationToken ct, bool storesEnd = true)
    {
        static string At(DateTime t) => $"timestamp '{t:yyyy-MM-dd HH:mm}'";
        var id = (long)(started - Day.AddDays(-2)).TotalHours;
        var (first, last, collected, ended) = (At(started.AddMinutes(5)), At(started.AddMinutes(25)), At(started + (length / 2)), storesEnd ? At(started + length) : "NULL");
        return ExecAsync(connection, wide
            ? $"""
                INSERT INTO collect.query_store_interval_wide
                    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
                     last_execution_time, query_hash, query_plan_hash, execution_count, avg_duration_us, avg_cpu_time_us,
                     avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, runtime_stats_interval_id,
                     interval_start_time_utc, interval_end_time_utc)
                VALUES ({collected}, {ServerId}, '{database}', 1, 1, 'Regular', {first}, {last}, '{Hash}', 'ph', 10, 500, 300, 100, 0, 0, 1, {id}, {At(started)}, {ended})
                """
            : $"""
                INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
                    execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
                    max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc, last_execution_time)
                VALUES ({id}, {collected}, {ServerId}, '{ServerName}', '{database}', 1, 1, 'Regular', {first}, 'mod', '{Hash}', 10, 500, 300, 900, 700, NULL, {id},
                        {At(started)}, {ended}, {last})
                """, ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
