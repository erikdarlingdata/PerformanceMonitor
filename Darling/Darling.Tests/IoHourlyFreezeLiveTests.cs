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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Live pins for the #10226 freeze: the query and procedure interval hourlies, their hourly sample-count children and their interval dailies are
/// frozen (<see cref="TimescaleSupport.FrozenRollupAggregates"/>), so after the start path one hourly pass of every refresh policy the store carries
/// refreshes none of them, and the raw purge gate (<see cref="TimescaleSupport.RawTierCoverage"/>) waits for the io hourlies, not for the frozen interval
/// hourlies.
///
/// <para><b>#1776 own-store</b>: each fact mints a scratch database because it materializes continuous aggregates. The TimescaleDB scheduler is stopped,
/// so only the facts' own calls run a job or move a watermark.</para>
/// </summary>
public sealed class IoHourlyFreezeLiveTests
{
    private const int ServerId = -1022612;
    private const string ServerName = "a10226-io-freeze";

    /// <summary>Fixed anchor date for the purge gate fact (never wall clock).</summary>
    private static readonly DateTime D0 = new(2026, 2, 9, 0, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The relations the freeze stops: the two io-paired interval hourlies, their sample-count children and their interval dailies.</summary>
    private static readonly string[] NewlyFrozen =
    {
        TimescaleSupport.QueryStatsIntervalHourlyView,
        TimescaleSupport.ProcedureStatsIntervalHourlyView,
        IntervalHourlySampleCounts.QueryStatsView,
        IntervalHourlySampleCounts.ProcedureStatsView,
        TimescaleSupport.QueryStatsIntervalDailyView,
        TimescaleSupport.ProcedureStatsIntervalDailyView,
    };

    /// <summary>
    /// A store that refreshed the interval hourlies before the freeze carries a refresh policy on each of the six. The start path detaches every one
    /// (one <c>remove_continuous_aggregate_policy</c> command per relation in the product's command stream), and one hourly pass afterwards (every
    /// refresh job the store still has, run once in order) fills the io hourlies from raw and leaves every frozen relation empty.
    /// </summary>
    [Fact]
    public async Task AfterTheRung_OneHourlyPass_RefreshesNoFrozenRelation()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 freeze tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);

            /* Raw rows inside the hourly policy window: from six hours ago, four hourly buckets, all older than the policy's one hour end offset. */
            var now = DateTime.UtcNow;
            var windowStart = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-6);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, windowStart);

            /* The pre-freeze store: a refresh policy on each relation the freeze stops. */
            foreach (var view in NewlyFrozen)
            {
                var daily = view.EndsWith("_daily", StringComparison.Ordinal);
                await ExecuteAsync(connection, TimescaleSupport.AddContinuousAggregatePolicySql(
                    view,
                    daily ? TimescaleSupport.DailyRefreshStartOffset : TimescaleSupport.HourlyRefreshStartOffset,
                    daily ? TimescaleSupport.DailyRefreshScheduleInterval : TimescaleSupport.HourlyRefreshScheduleInterval,
                    daily ? TimescaleSupport.DailyRefreshScheduleInterval : TimescaleSupport.HourlyRefreshScheduleInterval,
                    phaseMinutes: null), ct);
            }

            foreach (var view in NewlyFrozen)
            {
                Assert.Equal(1L, await RefreshJobCountAsync(connection, view, ct));
            }

            /* The start path. Its detach commands are counted per relation in the product's command stream; a control command proves the counter sees this database. */
            var counters = NewlyFrozen.ToDictionary(
                view => view,
                view => new NpgsqlCommandCounter(connection.Database, "remove_continuous_aggregate_policy", "'collect." + view + "'"),
                StringComparer.Ordinal);
            try
            {
                await ExecuteAsync(connection, "SELECT 'remove_continuous_aggregate_policy' AS control, 'collect." + NewlyFrozen[0] + "' AS v", ct);
                Assert.Equal(1L, counters[NewlyFrozen[0]].Count);

                await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

                Assert.Equal(2L, counters[NewlyFrozen[0]].Count);
                foreach (var view in NewlyFrozen.Skip(1))
                {
                    Assert.True(counters[view].Count == 1L, $"{view}: expected 1 detach command from the start path, counted {counters[view].Count}");
                }
            }
            finally
            {
                foreach (var counter in counters.Values)
                {
                    counter.Dispose();
                }
            }

            foreach (var view in NewlyFrozen)
            {
                Assert.True(await RefreshJobCountAsync(connection, view, ct) == 0L, $"{view} still has a refresh policy after the start path");
            }

            /* One hourly pass: every refresh job the store carries, run once, hourly tier first. */
            var jobs = await RefreshJobsAsync(connection, ct);
            Assert.NotEmpty(jobs);
            foreach (var job in jobs)
            {
                await ExecuteAsync(connection, "CALL run_job(" + job.ToString(CultureInfo.InvariantCulture) + ")", ct);
            }

            /* The control: the io hourlies refreshed from the same raw rows. */
            Assert.True(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView}", ct) > 0);
            Assert.True(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.ProcedureStatsIoHourlyView}", ct) > 0);

            foreach (var view in NewlyFrozen)
            {
                Assert.True(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{view}", ct) == 0L, $"{view} was refreshed by the hourly pass");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>
    /// The raw purge gate's slot for each raw table is its io hourly stitched to the frozen interval hourly it stands for, as each interval hourly is
    /// stitched to its frozen legacy hourly: raw is covered where either holds it, with the seam between them probed. With the frozen interval hourlies
    /// holding raw's oldest day only and the io hourlies starting two hours into the next day, the raw hours of that seam are in neither and the gate holds
    /// both raw tables. With the io hourlies filled back to the seam, the union covers raw and the gate arms both, though the io hourlies still start after
    /// raw's oldest row. With the frozen interval hourlies emptied (their state once their own retention trims them) and the io hourlies reaching raw's
    /// oldest day, it arms both on the io hourlies alone. The db-grain successor, query_stats' other consumer, covers every day throughout.
    /// </summary>
    [Fact]
    public async Task RawPurgeGate_HoldsRawNeitherTheIoHourlyNorTheFrozenIntervalHourlyCovers()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 freeze tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);

            var d1 = D0.AddDays(1);
            var d2 = D0.AddDays(2);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, D0);
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, d1);

            /* The frozen interval hourlies hold raw's oldest day (frozen at its end), the io hourlies start two hours into the next day: raw's first two
               hours of that day are in neither. */
            var seamEnd = d1.AddHours(2);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, D0, d1, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, D0, d1, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsDbIntervalHourlyView, D0, d2, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, seamEnd, d2, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, seamEnd, d2, ct);

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, ct);
            Assert.Equal(false, await IsRawArmedAsync(connection, "query_stats", ct));
            Assert.Equal(false, await IsRawArmedAsync(connection, "procedure_stats", ct));

            /* The io hourlies filled back to the seam: the union covers every raw hour while the io hourlies still start after raw's oldest row. */
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, d1, seamEnd, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, d1, seamEnd, ct);
            Assert.True(await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket < '{d1:yyyy-MM-dd HH:mm:ss}'", ct) == 0L,
                "the io hourly must start after raw's oldest day, or this phase proves nothing about the stitch");

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, ct);
            Assert.Equal(true, await IsRawArmedAsync(connection, "query_stats", ct));
            Assert.Equal(true, await IsRawArmedAsync(connection, "procedure_stats", ct));

            /* The frozen interval hourlies emptied (their state on a store whose retention trimmed them), the io hourlies filled back to raw's oldest day. */
            await DropAllChunksAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ct);
            await DropAllChunksAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, ct);
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.ProcedureStatsIntervalHourlyView}", ct));
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, D0, d1, ct);
            await RefreshAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, D0, d1, ct);

            await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, ct);
            Assert.Equal(true, await IsRawArmedAsync(connection, "query_stats", ct));
            Assert.Equal(true, await IsRawArmedAsync(connection, "procedure_stats", ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>Migrates the scratch store, makes the rollups, stops the TimescaleDB scheduler and registers the server.</summary>
    private static async Task PrepareStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.True(timescaleEnabled, "The #10226 freeze tests need TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    }

    private const string RefreshJobJoin = @"
FROM timescaledb_information.jobs AS j
JOIN timescaledb_information.continuous_aggregates AS a
  ON (a.view_schema = j.hypertable_schema AND a.view_name = j.hypertable_name)
  OR (a.materialization_hypertable_schema = j.hypertable_schema AND a.materialization_hypertable_name = j.hypertable_name)
WHERE a.view_schema = 'collect' AND j.proc_name = 'policy_refresh_continuous_aggregate'";

    private static async Task<long> RefreshJobCountAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*)" + RefreshJobJoin + " AND a.view_name = $1", connection);
        command.Parameters.AddWithValue(view);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>Every refresh job, the hourly schedule before the daily one, then by job id, so a hierarchical view runs after its parent.</summary>
    private static async Task<List<int>> RefreshJobsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT j.job_id" + RefreshJobJoin + " ORDER BY j.schedule_interval, j.job_id", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var jobs = new List<int>();
        while (await reader.ReadAsync(ct))
        {
            jobs.Add(reader.GetInt32(0));
        }

        return jobs;
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Drops every chunk of <paramref name="view"/>'s materialization, the way its retention trims it.</summary>
    private static async Task DropAllChunksAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var drop = new NpgsqlCommand($"SELECT drop_chunks('collect.{view}', older_than => $1::timestamp)", connection);
        drop.Parameters.AddWithValue(D0.AddYears(1));
        await drop.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The raw relation's armed verdict, read the way the product reads it (<see cref="TimescaleSupport.RawArmedStateSql"/>).</summary>
    private static async Task<bool?> IsRawArmedAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(TimescaleSupport.RawArmedStateSql(relation), connection);
        var value = await read.ExecuteScalarAsync(ct);
        return value is bool b ? b : null;
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task NoScheduler(NpgsqlConnection cleanup, CancellationToken cleanupCt)
    {
        await using var probe = new NpgsqlCommand(
            "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
            "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
        Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
    }
}
