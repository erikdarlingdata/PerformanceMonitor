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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. It shares
   the gap-cache collection because the gate's cadence check reads a process-wide cache. */

/// <summary>
/// #14284: the regressions read names the plan each query ran under last in the recent window (<c>RegressionRow.RecentPlanId</c>): the newest
/// run of any outcome, a tie to the higher plan_id, rows with no plan_id skipped. The raw read and the interval table read must agree.
/// </summary>
[Collection("gap-cache-serial")]
public sealed class QueryStoreRecentPlansMainReadLiveTests
{
    private const int ServerId = 81;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheRead_NamesThePlanOfTheNewestRun_AtTheEndAndAtAnAsOfEnd(bool intervalTable)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        var end = LiveClock.AnchoredEnd();
        await using var connection = await OpenAndSeedAsync(scratch, end, intervalTable, ct);
        await using var dataSource = NpgsqlDataSource.Create(StoreConnectionString(scratch));

        var expected = new Dictionary<string, long?>(StringComparer.Ordinal)
        {
            ["dbA|1"] = 11,     /* the later run has the lower plan_id */
            ["dbA|2"] = 22,     /* a tie on last_execution_time */
            ["dbA|3"] = 31,     /* the newest run has no plan_id */
            ["dbA|4"] = 41,     /* the newest run was aborted, under another plan */
            ["dbA|5"] = 51,     /* only aborted runs in the window */
            ["dbA|6"] = 61,     /* the interval collected again after the as-of end below */
            ["dbB|1"] = 71,     /* the same query_id in another database */
        };
        Assert.Equal(expected, await PlansAsync(dataSource, end.AddHours(-168), end, intervalTable, ct));

        /* Ten hours back, plan 61's interval stood on its first snapshot, which ran before plan 62. */
        expected["dbA|6"] = 62;
        Assert.Equal(expected, await PlansAsync(dataSource, end.AddHours(-178), end.AddHours(-10), intervalTable, ct));
    }

    /// <summary>A batch whose apply to the table failed is pending, so the gate sends the read to raw, which names the plan only raw holds.</summary>
    [Fact]
    public async Task APendingBatch_NamesThePlanOnlyRawHolds()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        var end = LiveClock.AnchoredEnd();
        await using var connection = await OpenAndSeedAsync(scratch, end, intervalTable: true, ct);
        await using var dataSource = NpgsqlDataSource.Create(StoreConnectionString(scratch));

        var pendingAt = end.AddHours(-45);
        await InsertRawAsync(connection, new Snapshot("dbA", 1, 13, 900, "Regular", pendingAt.AddHours(-1), pendingAt, pendingAt), 9_000, ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_interval_wide_pending (server_id, collection_time, database_name, recorded_at, failure) VALUES ($1, $2, 'dbA', $2, 'apply failed')",
            [(NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(pendingAt))], ct);

        Assert.Equal(13L, (await PlansAsync(dataSource, end.AddHours(-168), end, intervalTable: false, ct))["dbA|1"]);
    }

    /// <summary>
    /// #11426: the gate swallows a failed cadence probe. The probe runs under its own savepoint, so the transaction stays usable and the
    /// table read still answers. A second connection holds the probe's table, and the reader's lock timeout makes the probe fail.
    /// </summary>
    [Fact]
    public async Task WhenTheCadenceProbeFailsOnTheServer_TheTableReadStillNamesThePlans()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateScratchAsync(ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "The cadence probe runs only below a raw chunk floor, which a store without TimescaleDB does not have.");
        var end = LiveClock.AnchoredEnd();
        await using var connection = await OpenAndSeedAsync(scratch, end, intervalTable: true, ct);
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(StoreConnectionString(scratch)) { Options = "-c lock_timeout=200" }.ConnectionString);

        /* Raw loses the anchor's chunk, so the baseline starts below raw's floor while the table still holds it. */
        await ExecAsync(connection, "SELECT drop_chunks('query_store_stats'::regclass, older_than => $1)", [(NpgsqlDbType.Timestamp, U(end.AddDays(-11)))], ct);

        await using var holder = new NpgsqlConnection(StoreConnectionString(scratch));
        await holder.OpenAsync(ct);
        await using var held = await holder.BeginTransactionAsync(ct);
        await ExecAsync(holder, "LOCK TABLE config.config_collector_schedules IN ACCESS EXCLUSIVE MODE", [], ct);

        var logger = new CapturingTestLogger();
        using var scope = ReadScope.Open(logger);
        var plans = await PlansAsync(dataSource, end.AddHours(-168), end, intervalTable: true, ct, baselineDays: 13);
        await held.RollbackAsync(ct);

        Assert.Contains("cadence probe failed", logger.Joined, StringComparison.Ordinal);
        Assert.Equal(11L, plans["dbA|1"]);
        Assert.Equal(41L, plans["dbA|4"]);
    }

    private sealed record Snapshot(string Db, long QueryId, long? PlanId, long Interval, string Outcome, DateTime First, DateTime Collected, DateTime Last, long CpuUs = 4_000);

    private static DateTime U(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

    private static string StoreConnectionString(ScratchPostgres scratch) =>
        new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;

    private static async Task<ScratchPostgres> CreateScratchAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live last-plan tests.");
        return await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
    }

    private static async Task<Dictionary<string, long?>> PlansAsync(
        NpgsqlDataSource dataSource, DateTime start, DateTime end, bool intervalTable, CancellationToken ct, int baselineDays = 7)
    {
        var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            dataSource, ServerId, start, end, DatabaseFilter.All, 50, start.AddDays(-baselineDays), null, ct);
        Assert.Equal(intervalTable ? "interval_table" : "raw", read.Source);
        return read.Rows.ToDictionary(r => r.DatabaseName + "|" + r.QueryId, r => r.RecentPlanId, StringComparer.Ordinal);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, (NpgsqlDbType Type, object Value)[] values, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        foreach (var (type, value) in values)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertRawAsync(NpgsqlConnection connection, Snapshot row, long id, CancellationToken ct)
        => await ExecAsync(connection,
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, execution_count, avg_duration_us, avg_cpu_time_us,
                                             first_execution_time, last_execution_time, execution_type_desc, runtime_stats_interval_id, interval_start_time_utc)
              VALUES ($1, $2, $3, 'recent-plans', $4, $5, $6, '0xQ', '0xP', 'SELECT 1', 1000, $7, $7, $8, $9, $10, $11, $8)",
            [
                (NpgsqlDbType.Bigint, 900_000_000L + id), (NpgsqlDbType.Timestamp, U(row.Collected)), (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Text, row.Db),
                (NpgsqlDbType.Bigint, row.QueryId), (NpgsqlDbType.Bigint, row.PlanId is { } plan ? plan : DBNull.Value), (NpgsqlDbType.Bigint, row.CpuUs),
                (NpgsqlDbType.Timestamp, U(row.First)), (NpgsqlDbType.Timestamp, U(row.Last)), (NpgsqlDbType.Text, row.Outcome), (NpgsqlDbType.Bigint, row.Interval),
            ], ct);

    /// <summary>A store with one regressed query per shape. <paramref name="intervalTable"/> claims coverage, so the gate lets the table answer.</summary>
    private static async Task<NpgsqlConnection> OpenAndSeedAsync(ScratchPostgres scratch, DateTime end, bool intervalTable, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(StoreConnectionString(scratch));
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
            if (scratch.TimescaleEnabled)
            {
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
                await ScratchPostgres.StopSchedulerAsync(connection, ct);
            }

            await PgTableTuning.ApplyAsync(connection, null, ct);
            await ExecAsync(connection,
                @"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                  VALUES ($1, 'recent-plans-t', 'recent-plans-t', TRUE, 16, $2, $2)",
                [(NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(end))], ct);

            long interval = 0;
            Snapshot Run(string db, long query, long? plan, double hoursBack, string outcome = "Regular", long cpuUs = 4_000, long? sameInterval = null, double length = 1)
                => new(db, query, plan, sameInterval ?? ++interval, outcome, end.AddHours(-hoursBack - length), end.AddHours(-hoursBack), end.AddHours(-hoursBack), cpuUs);

            /* The anchor: older than the baseline start by more than the purge edge, so the gate's reach test holds. */
            var rows = new List<Snapshot> { Run("dbZ", 1, 900, 24 * 25, cpuUs: 1_000) };
            foreach (var (db, query) in new[] { ("dbA", 1L), ("dbA", 2L), ("dbA", 3L), ("dbA", 4L), ("dbA", 6L), ("dbB", 1L) })
            {
                rows.Add(Run(db, query, 1, 240, cpuUs: 1_000));
            }

            rows.AddRange(
            [
                Run("dbA", 1, 12, 80), Run("dbA", 1, 11, 50),
                Run("dbA", 2, 22, 55), Run("dbA", 2, 21, 55),
                Run("dbA", 3, 31, 60), Run("dbA", 3, null, 20),
                Run("dbA", 4, 42, 60), Run("dbA", 4, 41, 30, "Aborted"),
                Run("dbA", 5, 52, 70, "Aborted"), Run("dbA", 5, 51, 40, "Aborted"),
                Run("dbA", 6, 61, 60, sameInterval: 700), Run("dbA", 6, 62, 30), Run("dbA", 6, 61, 5, sameInterval: 700, length: 56),
                Run("dbB", 1, 71, 90),
            ]);

            long id = 0;
            foreach (var row in rows)
            {
                await InsertRawAsync(connection, row, ++id, ct);
            }

            /* The product's own apply, oldest batch first. */
            foreach (var batch in rows.GroupBy(r => r.Collected).OrderBy(g => g.Key))
            {
                await using var apply = new NpgsqlCommand(QueryStoreIntervalWide.UpsertSql, connection);
                apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = ServerId });
                apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = U(batch.Key) });
                apply.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = batch.Select(r => r.Db).Distinct().ToArray() });
                await apply.ExecuteNonQueryAsync(ct);
            }

            if (intervalTable)
            {
                await ExecAsync(connection,
                    "INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ($1, $2, $3)",
                    [(NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Timestamp, U(end.AddDays(-26))), (NpgsqlDbType.Timestamp, U(end))], ct);
            }

            await ExecAsync(connection, "ANALYZE query_store_stats", [], ct);
            await ExecAsync(connection, "ANALYZE collect.query_store_interval_wide", [], ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }
}
