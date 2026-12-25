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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10239: a daily read over a frozen legacy daily and a successor hourly that has rolled returns every day from exactly one side.
/// A real TimescaleDB store: the legacy rollups are refreshed through their last day and never again, the successor rollups are
/// refreshed over the whole span, and the successor hourly is then rolled by deleting its materialized buckets below the roll
/// depth (what its retention drop does). A 365 day read of the stitched daily relation must hold a row for every day either side
/// holds, each day with the rows of one side, whatever the roll depth, whether the successor hourly's first bucket sat at midnight or
/// mid-day, and whether the legacy ends after or before the successor daily's first day.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]; ScratchPostgres creates and drops its own databases. */
public sealed class DailyStitchRolledHourlyLiveTests(DailyStitchRolledHourlyLiveTests.RefreshedStores stores)
    : IClassFixture<DailyStitchRolledHourlyLiveTests.RefreshedStores>
{
    private const int ServerId = -1023901;
    private const string ServerName = "i10239-daily-stitch-roll";
    private const string Db = "RollDb";

    /// <summary>The successor daily's first day (a Monday). The legacy holds the 60 days before it.</summary>
    private static readonly DateTime S = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private const int LegacyDaysBefore = 60;
    private const int SuccessorDays = 131;

    /* Four rows a day. R0 (00:05) is the day's first hourly bucket, so a rolled hourly's floor lands on midnight. The restart row
       (interval 0) is in the legacy rollups only, so a day read from the legacy shows four groups and 10,500, a whole successor day
       shows three groups and 3,500, and the successor's partial first day (first bucket 13:00) shows one group (R2) and 2,000. */
    private static readonly (string Hash, int Hour, int Minute, long Worker, long Executions, int Interval)[] DayRows =
    {
        ("I10239R0", 0, 5, 500, 5, 3600),
        ("I10239R1", 6, 5, 1000, 10, 3600),
        ("I10239R2", 14, 5, 2000, 20, 3600),
        ("I10239RR", 15, 5, 7000, 1, 0),
    };

    private const long LegacyDayTotal = 10500;
    private const long SuccessorWholeDayTotal = 3500;
    private const long SuccessorPartialDayTotal = 2000;

    [Theory]
    [InlineData(0, 0, 6, 0)]
    [InlineData(0, 120, 6, 1)]
    [InlineData(13, 0, 6, 1)]
    [InlineData(13, 1, 6, 1)]
    [InlineData(13, 40, 6, 1)]
    [InlineData(13, 120, 6, 1)]
    [InlineData(13, 0, -3, 0)]
    [InlineData(13, 120, -3, 0)]
    public async Task A365DayDailyRead_ReturnsEveryDayFromExactlyOneSide(
        int firstBucketHour, int rolledDays, int legacyLastOffset, int boundaryOffset)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10239 daily stitch test.");

        var ct = TestContext.Current.CancellationToken;

        var prepared = await stores.GetAsync(baseConnectionString!, firstBucketHour, legacyLastOffset, ct);
        await using var scratch = await ScratchPostgres.MintAsync(
            baseConnectionString!, prepared.DatabaseName, $"{nameof(DailyStitchRolledHourlyLiveTests)} rolled {rolledDays}", ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var firstDay = S.AddDays(-LegacyDaysBefore);
        var end = S.AddDays(SuccessorDays);
        var legacyLast = S.AddDays(legacyLastOffset);

        /* The successor hourly rolls: its retention drops the buckets older than the roll depth, the successor daily keeps
           the days (it is indefinite). */
        if (rolledDays > 0)
        {
            foreach (var view in SuccessorHourlies)
            {
                await RollAsync(connection, view, S.AddDays(rolledDays), ct);
            }
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        Assert.True(rollups.QueryGrainIntervalDaily);
        Assert.True(rollups.DbGrainIntervalDaily);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);

        var windowStart = end.AddDays(-365);
        var expectedBoundary = S.AddDays(boundaryOffset);

        Assert.Equal(legacyLast, coverage.LastBucketOf(TimescaleSupport.QueryStatsDailyView));
        Assert.Equal(legacyLast, coverage.LastBucketOf(TimescaleSupport.QueryStatsDbDailyView));

        foreach (var legacyDaily in new[] { TimescaleSupport.QueryStatsDailyView, TimescaleSupport.QueryStatsDbDailyView })
        {
            Assert.Equal(expectedBoundary, coverage.StitchFloor(legacyDaily, RollupCoverage.StitchTier.Daily, windowStart));
            Assert.Contains(
                string.Create(CultureInfo.InvariantCulture, $"bucket < TIMESTAMP '{expectedBoundary:yyyy-MM-dd HH:mm:ss.ffffff}'"),
                coverage.StitchedRelationSql(legacyDaily, "f", windowStart, RollupCoverage.StitchTier.Daily),
                StringComparison.Ordinal);
        }

        var partialFirstDay = firstBucketHour != 0;
        var expectedTotalUs = 0L;
        for (var day = firstDay; day < end; day = day.AddDays(1))
        {
            var legacyHolds = day <= legacyLast;
            var successorHolds = day >= S;
            var fromLegacy = day < expectedBoundary;
            var holds = fromLegacy ? legacyHolds : successorHolds;
            if (holds)
            {
                expectedTotalUs += fromLegacy ? LegacyDayTotal : (day == S && partialFirstDay ? SuccessorPartialDayTotal : SuccessorWholeDayTotal);
            }
        }

        foreach (var (legacyDaily, groupsLegacy, groupsWhole, groupsPartial) in new[]
                 {
                     (TimescaleSupport.QueryStatsDailyView, 4, 3, 1),
                     (TimescaleSupport.QueryStatsDbDailyView, 1, 1, 1),
                 })
        {
            var relation = coverage.StitchedRelationSql(legacyDaily, "f", windowStart, RollupCoverage.StitchTier.Daily);
            var rows = await ReadDaysAsync(connection, relation, windowStart, end, ct);

            for (var day = windowStart; day < end; day = day.AddDays(1))
            {
                var legacyHolds = day >= firstDay && day <= legacyLast;
                var successorHolds = day >= S;
                var fromLegacy = day < expectedBoundary;
                rows.TryGetValue(day, out var actual);

                if (!legacyHolds && !successorHolds)
                {
                    Assert.True(actual == default, $"{legacyDaily} {day:yyyy-MM-dd}: no side holds the day, got {actual}");
                    continue;
                }

                Assert.True(actual != default, $"{legacyDaily} {day:yyyy-MM-dd}: a side holds this day and the read came back empty");
                var expected = fromLegacy
                    ? (groupsLegacy, LegacyDayTotal)
                    : day == S && partialFirstDay ? (groupsPartial, SuccessorPartialDayTotal) : (groupsWhole, SuccessorWholeDayTotal);
                Assert.True(
                    actual == expected,
                    $"{legacyDaily} {day:yyyy-MM-dd}: expected {expected} from the {(fromLegacy ? "legacy" : "successor")}, got {actual}");
            }
        }

        /* FinOps' database resource read over the daily tier: the window total is the sum of every day's one side. */
        var finOpsSql = ViewerDataService.DatabaseResourceUsageSqlFor(RetentionTier.Daily, coverage, firstDay);
        await using (var finOps = new NpgsqlCommand(finOpsSql, connection))
        {
            finOps.Parameters.AddWithValue(ServerId);
            finOps.Parameters.AddWithValue(firstDay);
            await using var reader = await finOps.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct), "FinOps database-resource read returned no row for the seeded database");
            Assert.Equal(Db, reader.GetString(0));
            Assert.Equal(expectedTotalUs / 1000.0, Convert.ToDouble(reader.GetValue(1), CultureInfo.InvariantCulture), 3);
            Assert.False(await reader.ReadAsync(ct), "only one database was seeded");
        }
    }

    private static readonly string[] SuccessorHourlies = { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView };

    /// <summary>One refreshed store per first bucket hour and legacy last day, which no test opens. Each case rolls a clone of its own:
    /// the product caches the rollup floors per database, so two roll depths in one database would read the first one's floors.</summary>
    public sealed class RefreshedStores : IAsyncDisposable
    {
        private readonly Dictionary<(int FirstBucketHour, int LegacyLastOffset), ScratchPostgres> _stores = new();

        internal async Task<ScratchPostgres> GetAsync(string baseConnectionString, int firstBucketHour, int legacyLastOffset, CancellationToken ct)
        {
            if (_stores.TryGetValue((firstBucketHour, legacyLastOffset), out var ready))
            {
                return ready;
            }

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
            try
            {
                await PrepareAsync(scratch, firstBucketHour, legacyLastOffset, ct);

                /* A clone needs a source with no session in it, and the launcher starts a scheduler in every open database. */
                await using var admin = new NpgsqlConnection(baseConnectionString);
                await admin.OpenAsync(ct);
                await using var close = new NpgsqlCommand($"ALTER DATABASE \"{scratch.DatabaseName}\" WITH ALLOW_CONNECTIONS false", admin);
                await close.ExecuteNonQueryAsync(ct);
            }
            catch
            {
                await scratch.DisposeAsync();
                throw;
            }

            _stores.Add((firstBucketHour, legacyLastOffset), scratch);
            return scratch;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var scratch in _stores.Values)
            {
                await scratch.DisposeAsync();
            }
        }
    }

    private static async Task PrepareAsync(ScratchPostgres scratch, int firstBucketHour, int legacyLastOffset, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10239 daily stitch test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var firstDay = S.AddDays(-LegacyDaysBefore);
        var end = S.AddDays(SuccessorDays);
        var legacyLast = S.AddDays(legacyLastOffset);
        await PlantAsync(connection, firstDay, end, ct);

        /* The frozen legacy: refreshed through its last day, never again. The hourlies come before the dailies built on them. */
        foreach (var view in new[]
                 {
                     TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDbHourlyView,
                     TimescaleSupport.QueryStatsDailyView, TimescaleSupport.QueryStatsDbDailyView,
                 })
        {
            await RefreshAsync(connection, view, firstDay, legacyLast.AddDays(1), ct);
        }

        /* The successors: refreshed over the whole span, the hourlies from their first bucket. */
        foreach (var view in SuccessorHourlies)
        {
            await RefreshAsync(connection, view, S.AddHours(firstBucketHour), end, ct);
        }

        foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStatsDbIntervalDailyView })
        {
            await RefreshAsync(connection, view, S, end, ct);
        }

        /* A clone can get a scheduler of its own, and the retention jobs would drop the seeded days. */
        await using (var unschedule = new NpgsqlCommand(
                         "SELECT count(*) FROM (SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs WHERE job_id >= 1000) AS j", connection))
        {
            await unschedule.ExecuteScalarAsync(ct);
        }

        await ScratchPostgres.StopSchedulerAsync(connection, ct);
    }

    /// <summary>One <c>query_stats</c> row per <see cref="DayRows"/> entry for every day in <paramref name="from"/> to
    /// <paramref name="to"/>, in one statement.</summary>
    private static async Task PlantAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        var ids = new List<long>();
        var times = new List<DateTime>();
        var hashes = new List<string>();
        var workers = new List<long>();
        var executions = new List<long>();
        var intervals = new List<int>();
        for (var day = from; day < to; day = day.AddDays(1))
        {
            foreach (var row in DayRows)
            {
                ids.Add(CollectionIdGenerator.Next());
                times.Add(day.AddHours(row.Hour).AddMinutes(row.Minute));
                hashes.Add(row.Hash);
                workers.Add(row.Worker);
                executions.Add(row.Executions);
                intervals.Add(row.Interval);
            }
        }

        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT t.id, t.at, $1, $2, $3, t.hash, '0x' || t.hash, t.worker, t.worker, t.executions, t.interval_seconds
FROM unnest($4::bigint[], $5::timestamp[], $6::text[], $7::bigint[], $8::bigint[], $9::int[])
     AS t (id, at, hash, worker, executions, interval_seconds)", connection);
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(Db);
        insert.Parameters.Add(new NpgsqlParameter { Value = ids.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        insert.Parameters.Add(new NpgsqlParameter { Value = times.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp });
        insert.Parameters.Add(new NpgsqlParameter { Value = hashes.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        insert.Parameters.Add(new NpgsqlParameter { Value = workers.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        insert.Parameters.Add(new NpgsqlParameter { Value = executions.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        insert.Parameters.Add(new NpgsqlParameter { Value = intervals.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer });
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The retention drop: deletes the buckets of <paramref name="view"/>'s materialization older than
    /// <paramref name="cutoff"/>, so the view's oldest bucket is the first one at or after it.</summary>
    private static async Task RollAsync(NpgsqlConnection connection, string view, DateTime cutoff, CancellationToken ct)
    {
        string table;
        await using (var lookup = new NpgsqlCommand(@"
SELECT materialization_hypertable_schema || '.' || materialization_hypertable_name
FROM timescaledb_information.continuous_aggregates
WHERE view_schema = 'collect' AND view_name = $1", connection))
        {
            lookup.Parameters.AddWithValue(view);
            table = (string)(await lookup.ExecuteScalarAsync(ct))!;
        }

        await using var delete = new NpgsqlCommand($"DELETE FROM {table} WHERE bucket < $1", connection);
        delete.Parameters.AddWithValue(cutoff);
        await delete.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One row per day of the stitched relation: the day's group count and its worker time total.</summary>
    private static async Task<Dictionary<DateTime, (int Groups, long Total)>> ReadDaysAsync(
        NpgsqlConnection connection, string relation, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($@"
SELECT f.bucket, count(*)::int, sum(f.worker_time_sum)::bigint
FROM {relation}
WHERE f.server_id = $1 AND f.bucket >= $2 AND f.bucket < $3
GROUP BY f.bucket", connection);
        read.Parameters.AddWithValue(ServerId);
        read.Parameters.AddWithValue(start);
        read.Parameters.AddWithValue(end);
        var rows = new Dictionary<DateTime, (int, long)>();
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows[reader.GetDateTime(0)] = (reader.GetInt32(1), reader.GetInt64(2));
        }

        return rows;
    }
}
