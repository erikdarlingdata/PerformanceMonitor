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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test works inside the scratch database it creates and drops. */

/// <summary>
/// #13458: an interval that started before the end of the hourly rollup and was first collected after it is read from the raw rows, once.
/// The rollup ends at <see cref="End"/>.
/// </summary>
public sealed class QueryStoreFirstCollectedAfterRollupLiveTests
{
    private const string Hash = "0x0000000000013458";
    private const int ServerId = -1345801;
    private const string ServerName = "first-hour-13458";
    private static readonly DateTime End = DateTime.SpecifyKind(DateTime.UtcNow.Date.AddDays(-2).AddHours(10), DateTimeKind.Unspecified);

    [Theory]
    [InlineData(true, 6)]
    [InlineData(false, 6)]
    [InlineData(true, 0)]
    public async Task TheFleetSummary_CountsAnIntervalFirstCollectedAfterTheRollup_Once(bool byServerIndex, int endsHoursAfterTheRollup)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await SeedAndRefreshAsync(connection, ct);
        await ExecAsync(connection, $"DROP INDEX IF EXISTS collect.{PgTableTuning.QueryStoreServerHashIndexName}", ct);
        if (byServerIndex)
        {
            await ExecAsync(connection, $"CREATE INDEX {PgTableTuning.QueryStoreServerHashIndexName} ON collect.query_store_stats (server_id, query_hash, collection_time DESC)", ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var asOf = End.AddHours(endsHoursAfterTheRollup).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Hash, 72, as_of: asOf, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("servers", out var servers), json);
        var rows = servers.EnumerateArray()
            .Where(r => r.GetProperty("source").GetString() == "query_store")
            .Select(r => (r.GetProperty("database_name").GetString()!, r.GetProperty("execution_count").GetInt64(), r.GetProperty("last_hour").GetString()![..13]))
            .OrderBy(r => r.Item1, StringComparer.Ordinal)
            .ToArray();
        static string Hour(DateTime t) => t.ToString("yyyy-MM-ddTHH", CultureInfo.InvariantCulture);
        Assert.Equal(
            [
                ("both", 5L, Hour(End.AddHours(-1))),
                ("day", 100L, Hour(End.AddHours(-20))),
                ("known", 47L, Hour(End.AddHours(-1))),
                ("late", 30L, Hour(End.AddHours(-3))),
                ("new", 7L, Hour(End.AddHours(-1))),
            ],
            rows);
    }

    [Fact]
    public async Task TheTrend_AddsAnIntervalFirstCollectedAfterTheRollup_ToItsStartHour_Once()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await SeedAndRefreshAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString);
        var route = await QueryStoreTrendRouting.ResolveAsync(postgres, ct);
        Assert.Equal(End, route.RawStartUtc);

        var points = (await DarlingTrendReader.GetQueryStoreDurationTrendAsync(postgres, ServerId, End.AddHours(-30), End.AddHours(6), route, ct))
            .Select(p => (p.CollectionTime, p.ExecutionCount)).ToArray();

        /* The hour before the end: 5 of "both" and 40 of "known" from the rollup, 7 of "known" and 7 of "new" from raw. */
        Assert.Equal([(End.AddHours(-20), (long?)100L), (End.AddHours(-3), 30L), (End.AddHours(-1), 59L)], points);
    }

    /// <summary>Each database holds one case.</summary>
    private static async Task SeedAndRefreshAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var hour = TimeSpan.FromHours(1);
        var lastHour = End.AddHours(-1);

        await SeedAsync(connection, "new", 1, lastHour, hour, End.AddMinutes(2), 7, ct);
        await SeedAsync(connection, "known", 2, lastHour, hour, End.AddMinutes(-20), 40, ct);
        await SeedAsync(connection, "known", 3, lastHour, hour, End.AddMinutes(2), 7, ct);
        await SeedAsync(connection, "both", 4, lastHour, hour, End.AddMinutes(-3), 5, ct);
        await SeedAsync(connection, "both", 4, lastHour, hour, End.AddMinutes(2), 6, ct);

        /* The earlier row is outside the hour below the end that the tail scans. */
        await SeedAsync(connection, "day", 5, End.AddHours(-20), TimeSpan.FromDays(1), End.AddHours(-20).AddMinutes(10), 100, ct);
        await SeedAsync(connection, "day", 5, End.AddHours(-20), TimeSpan.FromDays(1), End.AddMinutes(2), 300, ct);

        /* Started before that hour too, with no earlier row. */
        await SeedAsync(connection, "late", 6, End.AddHours(-3), TimeSpan.FromDays(1), End.AddMinutes(2), 30, ct);

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await ExecAsync(connection, $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)", ct);
        }

        foreach (var view in new[] { TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView })
        {
            await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', {At(End.AddDays(-2))}, {At(End)})", ct);
        }
    }

    private static string At(DateTime t) => $"timestamp '{t:yyyy-MM-dd HH:mm}'";

    /// <summary>One collected row. The replica role is NULL, as on a server with no replicas.</summary>
    private static Task SeedAsync(
        NpgsqlConnection connection, string database, long id, DateTime started, TimeSpan length, DateTime collected, long executions, CancellationToken ct) =>
        ExecAsync(connection, $"""
            INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
                execution_type_desc, first_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us,
                max_duration_us, max_cpu_time_us, replica_role, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
            VALUES ({id}, {At(collected)}, {ServerId}, '{ServerName}', '{database}', {id}, {id}, 'Regular', {At(started)}, 'mod', '{Hash}', {executions}, 500, 300,
                    900, 700, NULL, {id}, {At(started)}, {At(started + length)})
            """, ct);

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13458 live test.");
        return await ScratchPostgres.CreateAsync(baseCs!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "This live test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
