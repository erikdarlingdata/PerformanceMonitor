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
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #11226: the plan-cache duration trend's Past week form reads its whole hours from the per-collection summary.
/// </summary>
/* #1776 own-store: every test here mints a scratch database, never the shared one. */
public sealed class DurationTrendWeekRouteLiveTests
{
    private const int ServerId = -112261;
    private const string ServerName = "week-route-11226";

    private static async Task ExecAsync(NpgsqlConnection c, CancellationToken ct, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// The Past week form (168 hours) is past the raw horizon, so it reads the hourly rollup. #11226: it sums its whole hours from the
    /// per-collection summary instead where that covers them, and answers exactly what the rollup answers: the same buckets and the same
    /// values for a window that ends on the hour, just after it and mid-hour (the start lands mid-hour with it), for one database or all,
    /// with a NULL database and a restart collection in the data. The rollup is refreshed through the last whole hour only, as it is in the field.
    /// </summary>
    [Fact]
    public async Task TheWeekForm_SumsItsWholeHoursFromTheSummary_AndAnswersWhatTheRollupAnswers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11226 week route test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database, because the test creates continuous aggregates the shared fixture must never inherit. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var (start, lastHour) = await SeedStoreAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        foreach (var end in new[] { lastHour, lastHour.AddMinutes(5), lastHour.AddMinutes(20) })
        {
            foreach (var database in new string?[] { null, "db1" })
            {
                var fromSummary = await ReadTrendAsync(postgres, end, database, ct);
                Assert.Equal("hourly", fromSummary.Source);

                /* Tamper proof: the answer is the summary's, because a changed summary row changes it. */
                await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed * 100 WHERE server_id = {ServerId}");
                var tampered = await ReadTrendAsync(postgres, end, database, ct);
                Assert.NotEqual(fromSummary.Trend, tampered.Trend);

                /* A server floor inside the window: the summary does not cover it, so the rollup answers and the tampered summary is not read. */
                await SetFloorAsync(connection, ct, lastHour.AddDays(-1));
                var fromRollup = await ReadTrendAsync(postgres, end, database, ct);
                await SetFloorAsync(connection, ct, start);
                await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed / 100 WHERE server_id = {ServerId}");

                Assert.NotEqual("[]", fromRollup.Trend);
                Assert.Equal(fromRollup.Trend, fromSummary.Trend);
            }
        }
    }

    /// <summary>
    /// #11226: a rollback hole. The summary stops early (a store restored to an earlier point, or a summary write that rolled back) while raw collections
    /// continue after its newest row. The summary does not cover the window then, so the rollup answers. A summary read here would drop every hour after its
    /// newest row. The summary is tampered so a summary read cannot match the rollup by chance.
    /// </summary>
    [Fact]
    public async Task TheWeekForm_ReadsTheRollup_WhenRawCollectionsRunPastTheSummarysNewestRow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11226 rollback hole test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database, because the test creates continuous aggregates the shared fixture must never inherit. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var (start, lastHour) = await SeedStoreAsync(connection, ct);
        var end = lastHour.AddMinutes(20);

        /* The rollup's own answer: a server floor inside the window sends the read to it whatever the summary holds. */
        await SetFloorAsync(connection, ct, lastHour.AddDays(-1));
        var fromRollup = await ReadTrendAsync(postgres, end, null, ct);
        await SetFloorAsync(connection, ct, start);
        Assert.NotEqual("[]", fromRollup.Trend);

        /* The hole: the summary ends three hours before the last whole hour, raw runs on to the window's end. */
        await ExecAsync(connection, ct, $"DELETE FROM collect.query_stats_collection WHERE server_id = {ServerId} AND collection_time > TIMESTAMP '{Stamp(lastHour.AddHours(-3))}'");
        await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed * 100 WHERE server_id = {ServerId}");

        var withHole = await ReadTrendAsync(postgres, end, null, ct);
        Assert.Equal("hourly", withHole.Source);
        Assert.Equal(fromRollup.Trend, withHole.Trend);
    }

    /// <summary>Seeds eight days of raw rows, the per-collection summary and the hourly rollups through the last whole hour (the rollup is refreshed through it only, as in the field). Answers the first seeded instant and that hour.</summary>
    private static async Task<(DateTime Start, DateTime LastHour)> SeedStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* The newest whole hour the rollup holds is lastHour. The data runs 25 minutes past it, a partial hour the rollup does not hold. */
        var realNow = LiveClock.NowNotAfterReal();
        var lastHour = new DateTime(realNow.Year, realNow.Month, realNow.Day, realNow.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-2);
        var start = lastHour.AddDays(-8);
        var dataEnd = lastHour.AddMinutes(25);
        await SeedRawAsync(connection, ct, start, dataEnd, identities: 12);

        /* One restart collection (every row interval 0, deltas 0) three days in. */
        var restartAt = start.AddDays(3).AddMinutes(35);
        await ExecAsync(connection, ct,
            $"UPDATE query_stats SET sample_interval_seconds = 0, delta_elapsed_time = 0, delta_execution_count = 0 WHERE server_id = {ServerId} AND collection_time = TIMESTAMP '{Stamp(restartAt)}'");

        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            for (var at = start; at <= dataEnd; at = at.AddMinutes(5))
            {
                await QueryStatsCollectionSummary.UpsertBatchAsync(connection, transaction, ServerId, at, 1, 60, null, ct);
            }

            await transaction.CommitAsync(ct);
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await ExecAsync(connection, ct, $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)");
        }

        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            if (view.StartsWith("query_stats", StringComparison.Ordinal) && view.Contains("hourly", StringComparison.Ordinal))
            {
                await RefreshAsync(connection, ct, view, start, lastHour);
            }
        }

        return (start, lastHour);
    }

    /// <summary>
    /// #11226 parity: the Viewer's plan-cache Query Duration chart (the hourly tier, one point per hour) sums its whole hours from the same summary where it
    /// covers them, and answers what the rollup answers for a window that ends on the hour, just after it and mid-hour, for one database or all. A tampered
    /// summary changes the answer (it is the summary's), and a server floor inside the window sends the read back to the rollup.
    /// </summary>
    [Fact]
    public async Task TheViewersWeekForm_SumsItsWholeHoursFromTheSummary_AndAnswersWhatTheRollupAnswers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11226 viewer week route test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database, because the test creates continuous aggregates the shared fixture must never inherit. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        var (start, lastHour) = await SeedStoreAsync(connection, ct);
        var now = LiveClock.NowNotAfterReal();

        foreach (var end in new[] { lastHour, lastHour.AddMinutes(5), lastHour.AddMinutes(20) })
        {
            foreach (var database in new string[]?[] { null, new[] { "db1" } })
            {
                var fromSummary = await ReadViewerTrendAsync(scratch.ConnectionString, end, database, now, ct);
                Assert.Equal(RetentionTier.Hourly, fromSummary.Tier);

                /* Tamper proof: the answer is the summary's, because a changed summary row changes it. */
                await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed * 100 WHERE server_id = {ServerId}");
                var tampered = await ReadViewerTrendAsync(scratch.ConnectionString, end, database, now, ct);
                Assert.NotEqual(Project(fromSummary), Project(tampered));

                /* A server floor inside the window: the summary does not cover it, so the rollup answers and the tampered summary is not read. */
                await SetFloorAsync(connection, ct, lastHour.AddDays(-1));
                var fromRollup = await ReadViewerTrendAsync(scratch.ConnectionString, end, database, now, ct);
                await SetFloorAsync(connection, ct, start);
                await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed / 100 WHERE server_id = {ServerId}");

                Assert.NotEmpty(fromRollup.Points);
                Assert.Equal(Project(fromRollup), Project(fromSummary));
            }
        }
    }

    /// <summary>The week form from a fresh viewer (its rollup probe is cached per instance).</summary>
    private static async Task<QueryTrendSeries> ReadViewerTrendAsync(string connectionString, DateTime end, string[]? databases, DateTime now, CancellationToken ct)
    {
        await using var viewer = new ViewerDataService(connectionString);
        return await viewer.GetQueryDurationTrendAsync(ServerId, end.AddHours(-168), end, databases, nowUtc: now, cancellationToken: ct);
    }

    private static string Project(QueryTrendSeries series) =>
        string.Join(";", series.Points.Select(p => string.Create(CultureInfo.InvariantCulture, $"{p.CollectionTime:O}|{p.Value:R}|{p.ExecutionCount}")));

    private static Task SetFloorAsync(NpgsqlConnection connection, CancellationToken ct, DateTime validFrom) =>
        ExecAsync(connection, ct,
            $"INSERT INTO collect.query_stats_collection_floor (server_id, valid_from) VALUES ({ServerId}, TIMESTAMP '{Stamp(validFrom)}') ON CONFLICT (server_id) DO UPDATE SET valid_from = EXCLUDED.valid_from");

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task RefreshAsync(NpgsqlConnection connection, CancellationToken ct, string view, DateTime from, DateTime to)
    {
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}', $1::timestamp, $2::timestamp)", connection) { CommandTimeout = 900 };
                refresh.Parameters.AddWithValue(from);
                refresh.Parameters.AddWithValue(to);
                await refresh.ExecuteNonQueryAsync(ct);
                return;
            }
            catch (PostgresException ex) when (ex.SqlState == "55P03" && attempt < 12)
            {
                await Task.Delay(1000, ct);
            }
        }
    }

    private static async Task<(string Source, string Trend)> ReadTrendAsync(NpgsqlDataSource postgres, DateTime end, string? database, CancellationToken ct)
    {
        var json = await DarlingMcpTrendTools.GetQueryDurationTrend(
            postgres, ServerName, hours_back: 168, as_of: end.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture), database_name: database, cancellationToken: ct);
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        return (root.GetProperty("source").GetString()!, root.GetProperty("trend").GetRawText());
    }

    /// <summary>Raw rows at the collector's five minute cadence over [start, end], the identities spread across four databases and a NULL one.</summary>
    private static Task SeedRawAsync(NpgsqlConnection connection, CancellationToken ct, DateTime start, DateTime end, int identities) =>
        ExecAsync(connection, ct, $@"
INSERT INTO query_stats
  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
   min_dop, max_dop, sample_interval_seconds)
SELECT 7000000000 + t.i * 1000 + q, t.ts, {ServerId}, '{ServerName}', CASE WHEN q % 5 = 0 THEN NULL ELSE 'db' || (q % 4) END, '0xH' || q, '0xP', '0xS' || q, '0xL', 'SELECT 1', decode('00', 'hex'),
       5 + (q % 7), 1000 + q * 3, 2000 + ((q * 37 + t.i) % 5000), 100, 0, 0, 1, 1000, 1, 2000, 1, 1, 300
FROM (SELECT g AS i, TIMESTAMP '{Stamp(start)}' + g * INTERVAL '5 minutes' AS ts FROM generate_series(0, 9 * 24 * 12) AS g) AS t
CROSS JOIN generate_series(1, {identities}) AS q
WHERE t.ts <= TIMESTAMP '{Stamp(end)}'");
}
