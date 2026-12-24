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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11220: <c>collect.plan_regression_daily</c> partitioned by day. The rung (V360) and the shared partition steps are run on a plain
/// table seeded the way a store before the rung holds it, and the builder's own statements, the retention and the tuning are run on
/// the partitioned result.
/// </summary>
/* #1776 own-store: every test works inside its own ScratchPostgres database. */
public sealed class PlanRegressionDailyPartitionLiveTests
{
    private static readonly QueryStoreIntervalPartitions.IntervalTable Daily = QueryStoreIntervalPartitions.Daily;
    private static readonly TimeSpan NoDelay = TimeSpan.FromMilliseconds(50);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private readonly DateTime _clock = DateTime.UtcNow;

    private DateTime Today => DateTime.SpecifyKind(_clock.Date, DateTimeKind.Unspecified);

    private static string D(DateTime day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, sql, ct);

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        Convert.ToString(await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(connection, sql, ct), CultureInfo.InvariantCulture) ?? string.Empty;

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    /* The table as a store before V360 holds it: a plain table with V168's two indexes, then seeded. */
    private async Task MakePlainAndSeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "CREATE TABLE collect.pr_shape (LIKE collect.plan_regression_daily INCLUDING DEFAULTS)", ct);
        await ExecAsync(connection, "DROP TABLE collect.plan_regression_daily CASCADE", ct);
        await ExecAsync(connection, "ALTER TABLE collect.pr_shape RENAME TO plan_regression_daily", ct);
        await ExecAsync(
            connection,
            "CREATE UNIQUE INDEX ux_plan_regression_daily ON collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) NULLS NOT DISTINCT;"
            + "CREATE INDEX ix_plan_regression_daily_server_day ON collect.plan_regression_daily (server_id, day);",
            ct);

        /* Seven days ending tomorrow, 20 plans each, a NULL replica_role and a NULL plan hash among them, plus one row dated three days ahead (a monitored clock ahead of the store's). */
        await ExecAsync(
            connection,
            $@"INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs, cpu_us_sum, dur_us_sum)
               SELECT 1, DATE '{D(Today)}' + d, 'db', q, q, CASE WHEN q % 5 = 0 THEN NULL ELSE 'PRIMARY' END, CASE WHEN q % 7 = 0 THEN NULL ELSE 'h' || q END, q * 10, q * 100, q * 1000
               FROM generate_series(-5, 1) AS d, generate_series(1, 20) AS q;
               INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs)
               VALUES (1, DATE '{D(Today.AddDays(3))}', 'db', 999, 999, 'PRIMARY', 'far', 1);
               INSERT INTO collect.plan_regression_daily_built (server_id, day) VALUES (1, DATE '{D(Today.AddDays(1))}') ON CONFLICT DO NOTHING;",
            ct);
    }

    private static Task<string> RowsHashAsync(NpgsqlConnection connection, CancellationToken ct) =>
        TextAsync(connection, "SELECT md5(string_agg(t::text, '|' ORDER BY server_id, day, query_id, plan_id)) FROM collect.plan_regression_daily AS t", ct);

    private static Task<string> KindAsync(NpgsqlConnection connection, CancellationToken ct) =>
        TextAsync(connection, "SELECT relkind::text FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily')", ct);

    private static Task<string> PartitionOfAsync(NpgsqlConnection connection, long query, CancellationToken ct) =>
        TextAsync(connection, $"SELECT c.relname FROM collect.plan_regression_daily AS t JOIN pg_class AS c ON c.oid = t.tableoid WHERE t.query_id = {query}", ct);

    /// <summary>
    /// #11522: the partition steps' log lines name the table they ran on and its own key column. The daily table is keyed by
    /// <c>day</c>, so a warning about it must not say "Query Store interval table" or <c>first_execution_time</c>.
    /// </summary>
    [Fact]
    public async Task AStepWarningAboutTheDailyTable_NamesTheDailyTableAndItsDayColumn()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11522 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await MakePlainAndSeedAsync(connection, ct);

        /* Before the rung there is no legacy table and no legacy index, so the newest day is not read, and the step says so. */
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            Assert.Null(await QueryStoreIntervalPartitions.ReadLegacyMaxAsync(connection, Daily, transaction, logger, ct));
            await transaction.RollbackAsync(ct);
        }

        Assert.True(logger.Has(Microsoft.Extensions.Logging.LogLevel.Warning, "Plan regression daily table collect.plan_regression_daily: "));
        Assert.True(logger.Has(Microsoft.Extensions.Logging.LogLevel.Warning, "so the newest day of collect.plan_regression_daily_legacy was not read."));
        Assert.False(logger.Has(Microsoft.Extensions.Logging.LogLevel.Warning, "Query Store interval table"));
        Assert.False(logger.Has(Microsoft.Extensions.Logging.LogLevel.Warning, "first_execution_time"));
    }

    [Fact]
    public async Task TheRungAndTheBackgroundSteps_GiveAPartitionedTableWithTheSameRows_AndResumeAfterAnInterruption()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await MakePlainAndSeedAsync(connection, ct);
        var before = await RowsHashAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        /* Before the rung every step says not ready and writes nothing. */
        Assert.Equal("r", await KindAsync(connection, ct));
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NotReady, (await QueryStoreIntervalPartitions.ArmAsync(connection, Daily, _clock, logger, NoDelay, ct)).Outcome);

        await ExecAsync(connection, PlanRegressionDailyPartitions.MigrationSql, ct);
        Assert.Equal("p", await KindAsync(connection, ct));
        Assert.Equal(before, await RowsHashAsync(connection, ct));

        /* Step 2, with an interruption after it: a second connection runs it again and goes on. S is a day above the legacy table's newest day. */
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ArmAsync(connection, Daily, _clock, logger, NoDelay, ct)).Outcome);
        await using var resumed = await OpenAsync(scratch, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, (await QueryStoreIntervalPartitions.ArmAsync(resumed, Daily, _clock, logger, NoDelay, ct)).Outcome);
        var armed = await QueryStoreIntervalPartitions.ReadStateAsync(resumed, Daily, ct);
        Assert.True(armed.CheckPresent);
        Assert.Equal(Today.AddDays(4), armed.CheckBound);

        /* Steps 3 and 4, each repeated: the second run changes nothing, and the end state is the promoted one. */
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ValidateAsync(resumed, Daily, _clock, logger, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, (await QueryStoreIntervalPartitions.ValidateAsync(connection, Daily, _clock, logger, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.PromoteAsync(connection, Daily, _clock, logger, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, (await QueryStoreIntervalPartitions.PromoteAsync(resumed, Daily, _clock, logger, ct)).Outcome);
        var promoted = await QueryStoreIntervalPartitions.ReadStateAsync(connection, Daily, ct);
        Assert.True(promoted.Promoted);
        Assert.Equal(Today.AddDays(4), promoted.LegacyUpper);
        Assert.Equal(before, await RowsHashAsync(connection, ct));

        /* A day with no partition lands in DEFAULT. The create-ahead step makes the day's partition and moves the row into it. */
        await ExecAsync(connection, $"INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs) VALUES (1, DATE '{D(Today.AddDays(5))}', 'db', 555, 555, 'PRIMARY', 'x', 1)", ct);
        Assert.Equal("plan_regression_daily_default", await PartitionOfAsync(connection, 555, ct));
        var ahead = await QueryStoreIntervalPartitions.CreateAheadAsync(connection, Daily, _clock.AddDays(3), logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, ahead.Outcome);
        Assert.Equal("plan_regression_daily_p" + Today.AddDays(5).ToString("yyyyMMdd", CultureInfo.InvariantCulture), await PartitionOfAsync(connection, 555, ct));
        Assert.Equal("plan_regression_daily_p" + Today.AddDays(6).ToString("yyyyMMdd", CultureInfo.InvariantCulture),
            await TextAsync(connection, $"SELECT c.relname FROM pg_inherits AS i JOIN pg_class AS c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass('collect.plan_regression_daily') AND c.relname LIKE '%p{Today.AddDays(6):yyyyMMdd}'", ct));

        /* The builder's own statements run on the parent: the per-key upsert, the day delete and the cleanup's delete. */
        await ExecAsync(connection, $"INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs) VALUES (1, DATE '{D(Today.AddDays(5))}', 'db', 555, 555, 'PRIMARY', 'x', 4) ON CONFLICT (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) DO UPDATE SET execs = collect.plan_regression_daily.execs + EXCLUDED.execs", ct);
        Assert.Equal("5", await TextAsync(connection, "SELECT execs FROM collect.plan_regression_daily WHERE query_id = 555", ct));
        await using (var delete = new NpgsqlCommand(PlanRegressionDaily.DeleteDaySql, connection))
        {
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = 1 });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Date, Value = DateOnly.FromDateTime(Today.AddDays(5)) });
            Assert.Equal(1, await delete.ExecuteNonQueryAsync(ct));
        }

        /* Retention: the legacy table is dropped only once the horizon passes its newest day (S), and a day partition once it has wholly expired. */
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, (await QueryStoreIntervalPartitions.DropExpiredAsync(connection, Daily, _clock.AddDays(10), logger, ct)).Outcome);
        Assert.NotEqual(string.Empty, await TextAsync(connection, "SELECT to_regclass('collect.plan_regression_daily_legacy')::text", ct));
        var dropped = await QueryStoreIntervalPartitions.DropExpiredAsync(connection, Daily, _clock.AddDays(40), logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, dropped.Outcome);
        Assert.Equal(string.Empty, await TextAsync(connection, "SELECT to_regclass('collect.plan_regression_daily_legacy')::text", ct));
        Assert.Equal("0", await TextAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily", ct));

        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, (_, _) => Task.CompletedTask);
    }

    [Fact]
    public async Task TheTuningPass_RunsOnAPlainTableAndOnThePartitionedParent_AndTheParametersSitOnThePartitions()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await MakePlainAndSeedAsync(connection, ct);

        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, hourly: true, ct);
        Assert.Contains("autovacuum_vacuum_threshold=10000", await TextAsync(connection, "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily')", ct), StringComparison.Ordinal);

        await ExecAsync(connection, PlanRegressionDailyPartitions.MigrationSql, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        await QueryStoreIntervalPartitions.RunPromotionAsync(connection, Daily, _clock, logger, NoDelay, NoDelay, ct);
        await QueryStoreIntervalPartitions.CreateAheadAsync(connection, Daily, _clock.AddDays(3), logger, ct);
        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, hourly: true, ct);

        var partitions = await QueryStoreIntervalPartitions.ReadPartitionsAsync(connection, Daily, ct);
        Assert.NotEmpty(partitions);
        foreach (var partition in partitions)
        {
            Assert.Contains("autovacuum_vacuum_threshold=10000", await TextAsync(connection, $"SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = to_regclass('{partition.Name}')", ct), StringComparison.Ordinal);
        }

        /* Every partition above already carries the setting, so that loop passes even when the pass skips the partitions. Clear one and run the pass
           again: only a statement that names the partitions (a plain ALTER on the parent is refused by PostgreSQL) puts the setting back. */
        await ExecAsync(connection, "ALTER TABLE collect.plan_regression_daily_legacy RESET (autovacuum_vacuum_threshold)", ct);
        Assert.DoesNotContain("autovacuum_vacuum_threshold", await TextAsync(connection, "SELECT coalesce(array_to_string(reloptions, ','), '') FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily_legacy')", ct), StringComparison.Ordinal);
        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, hourly: true, ct);
        Assert.Contains("autovacuum_vacuum_threshold=10000", await TextAsync(connection, "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily_legacy')", ct), StringComparison.Ordinal);

        Assert.Equal(string.Empty, await TextAsync(connection, "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily')", ct));
        Assert.Contains("autovacuum_vacuum_threshold=1000", await TextAsync(connection, "SELECT array_to_string(reloptions, ',') FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily_built')", ct), StringComparison.Ordinal);
        Assert.True(partitions.Count >= 3);
        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, (_, _) => Task.CompletedTask);
    }

    [Fact]
    public async Task TheNewestLegacyDay_IsTheLegacyTablesOwn_EvenForAServerWithNoBuiltRow()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        await MakePlainAndSeedAsync(connection, ct);

        /* Server 1 has a built row (the seed). Servers 2 and 3 have rows and none: the second holds the newest day of the table, above every built server's, with a
           third server whose id sorts after it, so the walk over the distinct server ids has to go past it. A newest day taken from the built table alone stops at day 3 of server 1. */
        await ExecAsync(
            connection,
            $@"INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs)
               VALUES (2, DATE '{D(Today.AddDays(9))}', 'db', 777, 777, 'PRIMARY', 'm', 1),
                      (2, DATE '{D(Today.AddDays(-4))}', 'db', 778, 778, 'PRIMARY', 'm', 1),
                      (3, DATE '{D(Today.AddDays(6))}', 'db', 779, 779, 'PRIMARY', 'n', 1);",
            ct);
        Assert.Equal("1", await TextAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily_built", ct));
        var before = await RowsHashAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        await ExecAsync(connection, PlanRegressionDailyPartitions.MigrationSql, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ArmAsync(connection, Daily, _clock, logger, NoDelay, ct)).Outcome);
        var armed = await QueryStoreIntervalPartitions.ReadStateAsync(connection, Daily, ct);
        Assert.Equal(Today.AddDays(10), armed.CheckBound);

        /* The VALIDATE would refuse a bound at or below a row, and the re-attach is bounded by the same day. */
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ValidateAsync(connection, Daily, _clock, logger, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.PromoteAsync(connection, Daily, _clock, logger, ct)).Outcome);
        Assert.Equal(Today.AddDays(10), (await QueryStoreIntervalPartitions.ReadStateAsync(connection, Daily, ct)).LegacyUpper);
        Assert.Equal(before, await RowsHashAsync(connection, ct));
        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, (_, _) => Task.CompletedTask);
    }

    /* #11220: autovacuum never analyzes a partitioned parent, so the daily table's group and join estimates need the loop's daily ANALYZE. The test promotes the table
       with the steps that do not analyze, shows the parent has no inherited statistics, then runs the loop (a day later by the clock the analyze step is given). */
    [Fact]
    public async Task TheBackgroundLoop_GivesThePromotedDailyParentInheritedStatistics()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        await ExecAsync(
            connection,
            $@"INSERT INTO collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash, execs)
               SELECT 1, DATE '{D(Today)}' - 1, 'db', q, q, CASE WHEN q % 5 = 0 THEN NULL ELSE 'PRIMARY' END, 'h' || q, q FROM generate_series(1, 200) AS q;",
            ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ArmAsync(connection, Daily, _clock, logger, NoDelay, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ValidateAsync(connection, Daily, _clock, logger, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.PromoteAsync(connection, Daily, _clock, logger, ct)).Outcome);

        const string InheritedStats = "SELECT count(*) FROM pg_stats WHERE schemaname = 'collect' AND tablename = 'plan_regression_daily' AND inherited";
        Assert.Equal("0", await TextAsync(connection, InheritedStats, ct));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var nothing = new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "test");
        await QueryStoreIntervalPartitions.RunDelayedAsync(
            logger,
            TimeSpan.Zero,
            TimeSpan.FromMilliseconds(20),
            QueryStoreIntervalPartitions.All,
            (_, _) => Task.FromResult(nothing),
            async (table, token) =>
            {
                var result = await QueryStoreIntervalPartitions.AnalyzeIfDueAsync(connection, table, _clock.AddDays(2), logger, token);
                if (table == Daily)
                {
                    cts.Cancel();
                }

                return result;
            },
            _ => Task.CompletedTask,
            cts.Token,
            promoteTables: QueryStoreIntervalPartitions.DayPartitioned);

        Assert.True(long.Parse(await TextAsync(connection, InheritedStats, ct), CultureInfo.InvariantCulture) > 0, "the daily parent holds no inherited statistics after the loop's ANALYZE");
        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, (_, _) => Task.CompletedTask);
    }

    [Fact]
    public async Task TheHourlyMaintenancePass_PromotesTheDailyTable_AndMakesItsDaysAhead()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11220 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenAsync(scratch, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        /* The migrated store holds the daily table partitioned with its legacy partition. The background loop arms and validates it, and the hourly pass the service runs then promotes it and makes the days ahead. */
        Assert.Equal("p", await KindAsync(connection, ct));
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ArmAsync(connection, Daily, _clock, logger, NoDelay, ct)).Outcome);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.ValidateAsync(connection, Daily, _clock, logger, ct)).Outcome);
        await QueryStoreIntervalPartitions.RunMaintenancePassAsync(connection, _clock, logger, ct);

        /* The legacy partition keeps the days below S (at least today plus 2), so the days from S through today plus 3 are the ones that get a partition of their own. */
        var state = await QueryStoreIntervalPartitions.ReadStateAsync(connection, Daily, ct);
        Assert.True(state.Promoted);
        Assert.Equal(Today.AddDays(2), state.LegacyUpper);
        foreach (var offset in new[] { 2, 3 })
        {
            Assert.NotEqual(string.Empty, await TextAsync(connection, $"SELECT to_regclass('{Daily.DayPartition(Today.AddDays(offset))}')::text", ct));
        }

        Assert.Equal(string.Empty, await TextAsync(connection, $"SELECT to_regclass('{Daily.DayPartition(Today)}')::text", ct));

        await LiveStoreCleanup.RunAsync(scratch.ConnectionString, true, (_, _) => Task.CompletedTask);
    }
}
