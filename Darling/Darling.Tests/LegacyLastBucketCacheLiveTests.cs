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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10239: the per-store cache of each legacy daily's newest bucket (<see cref="RollupCoverage.LastBucketOf"/>) is held across
/// coverage probes and measured again only when its identity changes. A real TimescaleDB store, one scratch database per test, so
/// each test owns one floor cache. Every probe goes through <see cref="TimescaleSupport.DetectRollupCoverageAsync(NpgsqlDataSource, RollupAvailability, DateTime, CancellationToken)"/>
/// on one data source, so the cache is the one the product holds, and the probe's clock is the <c>now</c> the call takes.
///
/// <para>The proof that a probe ran no <c>max(bucket)</c> is the statement count of Npgsql's own command log
/// (<see cref="CommandCountingLoggerFactory"/>), taken beside a value that would differ if it had run: a newer bucket planted in
/// the legacy daily's materialization without a refresh, so the aggregate's ceiling does not move. A statement that ran would
/// show in the count and in the value, a statement that did not leaves both at the held answer, and the first probe of each test
/// is asserted to run exactly one such statement, so the counter sees the statement it is counting.</para>
///
/// <para>The cases: the held value is reused, a moved ceiling measures again, a re-created aggregate (a new materialization
/// hypertable at the same ceiling) measures again, and a failed measure is retried only after
/// <see cref="TimescaleSupport.RollupFloorRetryDelay"/> of one failure. The database oid half of the identity is not reachable in
/// a scratch store: the cache key is the host, port and database name, so a new oid under the same key needs the database
/// itself dropped and created again.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]; ScratchPostgres creates and drops its own database. */
public sealed class LegacyLastBucketCacheLiveTests
{
    private const int ServerId = -1023902;
    private const string ServerName = "i10239-last-bucket-cache";
    private const string Db = "CacheDb";

    private const string Legacy = TimescaleSupport.QueryStatsDailyView;

    /// <summary>The successor daily's first day. The legacy holds the 20 days before it and ends six days after it.</summary>
    private static readonly DateTime S = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime FirstDay = S.AddDays(-20);
    private static readonly DateTime LegacyLast = S.AddDays(6);
    private static readonly DateTime End = S.AddDays(30);

    private static readonly (string Hash, int Hour, int Minute, long Worker, long Executions)[] DayRows =
    {
        ("I10239C0", 0, 5, 500, 5),
        ("I10239C1", 14, 5, 2000, 20),
    };

    [Fact]
    public async Task ASecondProbeWithNothingChanged_ReusesTheHeldLastBucketAndRunsNoMaxBucket()
    {
        var ct = TestContext.Current.CancellationToken;
        await WithStoreAsync(async store =>
        {
            var now = DateTime.UtcNow;

            store.Counter.Provider.Reset();
            var first = await ProbeAsync(store, now, ct);
            Assert.Equal(LegacyLast, first.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 1, $"the first probe measures the legacy's last bucket once: {RanText(store)}");
            var ceiling = first.CeilingOf(Legacy);
            Assert.NotNull(ceiling);

            /* A newer bucket in the legacy's materialization, with no refresh: the aggregate's ceiling stays where it was, and
               a max(bucket) run now would answer the newer bucket. */
            await AddLaterBucketAsync(store.Connection, Legacy, 3, ct);
            Assert.Equal(LegacyLast.AddDays(3), await DirectMaxBucketAsync(store.Connection, Legacy, ct));

            store.Counter.Provider.Reset();
            var second = await ProbeAsync(store, now.AddMinutes(1), ct);
            Assert.Equal(ceiling, second.CeilingOf(Legacy));
            Assert.Equal(LegacyLast, second.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 0, $"a second probe with nothing changed runs no max(bucket) for the legacy: {RanText(store)}");

            var third = await ProbeAsync(store, now.AddMinutes(2), ct);
            Assert.Equal(LegacyLast, third.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 0, $"a third probe runs none either: {RanText(store)}");
        }, ct);
    }

    [Fact]
    public async Task ARefreshThatMovesTheCeiling_MeasuresTheLastBucketAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await WithStoreAsync(async store =>
        {
            var now = DateTime.UtcNow;

            var first = await ProbeAsync(store, now, ct);
            Assert.Equal(LegacyLast, first.LastBucketOf(Legacy));
            var ceilingBefore = first.CeilingOf(Legacy);
            Assert.NotNull(ceilingBefore);

            /* The legacy takes one more day through its refresh: its ceiling and its newest bucket both move. */
            await RefreshLegacyAsync(store.Connection, LegacyLast.AddDays(1), LegacyLast.AddDays(2), ct);

            store.Counter.Provider.Reset();
            var second = await ProbeAsync(store, now.AddMinutes(1), ct);
            Assert.True(second.CeilingOf(Legacy) > ceilingBefore, "the refresh moves the legacy's ceiling");
            Assert.Equal(LegacyLast.AddDays(1), second.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 1, $"the moved ceiling measures the last bucket once: {RanText(store)}");

            store.Counter.Provider.Reset();
            var third = await ProbeAsync(store, now.AddMinutes(2), ct);
            Assert.Equal(LegacyLast.AddDays(1), third.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 0, $"the next probe holds the new answer and runs none: {RanText(store)}");
        }, ct);
    }

    [Fact]
    public async Task ARecreatedLegacyDaily_MeasuresTheLastBucketAgainAtTheSameCeiling()
    {
        var ct = TestContext.Current.CancellationToken;
        await WithStoreAsync(async store =>
        {
            var now = DateTime.UtcNow;

            var first = await ProbeAsync(store, now, ct);
            Assert.Equal(LegacyLast, first.LastBucketOf(Legacy));
            var ceiling = first.CeilingOf(Legacy);
            Assert.NotNull(ceiling);
            var tableBefore = await MaterializationTableAsync(store.Connection, Legacy, ct);

            /* The legacy daily dropped and created again over the same window: a new materialization hypertable, the same
               ceiling, and a newest bucket three days later than the first incarnation's. */
            await using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{Legacy}", store.Connection))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            await TimescaleSupport.EnsureContinuousAggregatesAsync(store.Connection, null, ct);
            await RefreshAsync(store.Connection, Legacy, FirstDay, LegacyLast.AddDays(1), ct);
            await AddLaterBucketAsync(store.Connection, Legacy, 3, ct);
            Assert.NotEqual(tableBefore, await MaterializationTableAsync(store.Connection, Legacy, ct));
            store.Availability = await TimescaleSupport.DetectRollupsAsync(store.DataSource, ct);

            store.Counter.Provider.Reset();
            var second = await ProbeAsync(store, now.AddMinutes(1), ct);
            Assert.Equal(ceiling, second.CeilingOf(Legacy));
            Assert.Equal(LegacyLast.AddDays(3), second.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 1, $"a new materialization hypertable measures the last bucket once: {RanText(store)}");
        }, ct);
    }

    [Fact]
    public async Task AFailedMeasure_IsRetriedOnlyAfterTheRetryDelay()
    {
        var ct = TestContext.Current.CancellationToken;
        await WithStoreAsync(async store =>
        {
            var now = DateTime.UtcNow;
            var delay = TimescaleSupport.RollupFloorRetryDelay(1);

            var first = await ProbeAsync(store, now, ct);
            Assert.Equal(LegacyLast, first.LastBucketOf(Legacy));

            /* The legacy takes one more day, so the held answer is out of date, and the legacy's materialization is then locked
               by another session: a max(bucket) of the legacy waits for the data source's lock timeout and fails. Every other
               read of the probe is a catalog read, a raw table read or a read the probe survives failing. */
            await RefreshLegacyAsync(store.Connection, LegacyLast.AddDays(1), LegacyLast.AddDays(2), ct);
            var table = await MaterializationTableAsync(store.Connection, Legacy, ct);
            await using var holder = new NpgsqlConnection(store.ConnectionString);
            await holder.OpenAsync(ct);
            await using var transaction = await holder.BeginTransactionAsync(ct);
            await using (var lockTable = new NpgsqlCommand($"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE", holder, transaction))
            {
                await lockTable.ExecuteNonQueryAsync(ct);
            }

            var failedAt = now.AddMinutes(1);
            store.Counter.Provider.Reset();
            var failed = await ProbeAsync(store, failedAt, ct);
            Assert.Null(failed.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 1, $"the out of date answer is measured, and the measure fails: {RanText(store)}");

            store.Counter.Provider.Reset();
            var early = await ProbeAsync(store, failedAt + delay - TimeSpan.FromSeconds(1), ct);
            Assert.Null(early.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 0, $"a probe before the retry delay has passed runs no statement for the legacy: {RanText(store)}");

            store.Counter.Provider.Reset();
            var due = await ProbeAsync(store, failedAt + delay, ct);
            Assert.Null(due.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 1, $"a probe once the retry delay has passed measures again: {RanText(store)}");

            /* The lock is released: the next retry that is due succeeds and holds its answer. */
            await transaction.RollbackAsync(ct);
            var recoveredAt = failedAt + delay + delay;
            store.Counter.Provider.Reset();
            var recovered = await ProbeAsync(store, recoveredAt, ct);
            Assert.Equal(LegacyLast.AddDays(1), recovered.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 1, $"the due retry measures once: {RanText(store)}");

            store.Counter.Provider.Reset();
            var held = await ProbeAsync(store, recoveredAt.AddSeconds(1), ct);
            Assert.Equal(LegacyLast.AddDays(1), held.LastBucketOf(Legacy));
            Assert.True(MaxBucketRuns(store) == 0, $"the recovered answer is held: {RanText(store)}");
        }, ct);
    }

    private sealed class Store
    {
        public required NpgsqlConnection Connection { get; init; }
        public required string ConnectionString { get; init; }
        public required NpgsqlDataSource DataSource { get; init; }
        public required CommandCountingLoggerFactory Counter { get; init; }
        public required RollupAvailability Availability { get; set; }
    }

    /// <summary>A scratch store with the query family's rollups materialized: the legacy hourly and daily through
    /// <see cref="LegacyLast"/>, the successor hourly and daily over the whole span. The probe's data source counts its commands
    /// and times out a lock wait after a quarter of a second.</summary>
    private static async Task WithStoreAsync(Func<Store, Task> body, CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10239 last bucket cache tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10239 last bucket cache tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var bodySucceeded = false;
        try
        {
            await PlantAsync(connection, FirstDay, End, ct);

            /* The frozen legacy, refreshed through its last day. */
            foreach (var view in new[] { TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView })
            {
                await RefreshAsync(connection, view, FirstDay, LegacyLast.AddDays(1), ct);
            }

            /* The successors, refreshed over the whole span. */
            foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIntervalDailyView })
            {
                await RefreshAsync(connection, view, S, End, ct);
            }

            var counter = new CommandCountingLoggerFactory();
            var counted = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=250" };
            await using var dataSource = new NpgsqlDataSourceBuilder(counted.ConnectionString).UseLoggerFactory(counter).Build();
            var availability = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            Assert.True(availability.QueryGrainIntervalDaily);

            await body(new Store
            {
                Connection = connection,
                ConnectionString = scratch.ConnectionString,
                DataSource = dataSource,
                Counter = counter,
                Availability = availability,
            });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static Task<RollupCoverage> ProbeAsync(Store store, DateTime now, CancellationToken ct)
        => TimescaleSupport.DetectRollupCoverageAsync(store.DataSource, store.Availability, now, ct);

    /// <summary>How many <c>max(bucket)</c> statements of the legacy daily the data source ran since the counter was reset.</summary>
    private static int MaxBucketRuns(Store store)
        => store.Counter.Provider.CountContaining("SELECT max(bucket) FROM collect." + Legacy);

    private static string RanText(Store store)
        => string.Join(" | ", store.Counter.Provider.Commands().Where(c => c.Contains("max(bucket)", StringComparison.OrdinalIgnoreCase)));

    /// <summary>One <c>query_stats</c> row per <see cref="DayRows"/> entry for every day in <paramref name="from"/> to
    /// <paramref name="to"/>, in one statement.</summary>
    private static async Task PlantAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        var ids = new List<long>();
        var times = new List<DateTime>();
        var hashes = new List<string>();
        var workers = new List<long>();
        var executions = new List<long>();
        for (var day = from; day < to; day = day.AddDays(1))
        {
            foreach (var row in DayRows)
            {
                ids.Add(CollectionIdGenerator.Next());
                times.Add(day.AddHours(row.Hour).AddMinutes(row.Minute));
                hashes.Add(row.Hash);
                workers.Add(row.Worker);
                executions.Add(row.Executions);
            }
        }

        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT t.id, t.at, $1, $2, $3, t.hash, '0x' || t.hash, t.worker, t.worker, t.executions, 3600
FROM unnest($4::bigint[], $5::timestamp[], $6::text[], $7::bigint[], $8::bigint[])
     AS t (id, at, hash, worker, executions)", connection);
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(Db);
        insert.Parameters.Add(new NpgsqlParameter { Value = ids.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        insert.Parameters.Add(new NpgsqlParameter { Value = times.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp });
        insert.Parameters.Add(new NpgsqlParameter { Value = hashes.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text });
        insert.Parameters.Add(new NpgsqlParameter { Value = workers.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        insert.Parameters.Add(new NpgsqlParameter { Value = executions.ToArray(), NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Materializes the legacy hourly and then the legacy daily over <paramref name="from"/> to <paramref name="to"/>.</summary>
    private static async Task RefreshLegacyAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, from, to, ct);
        await RefreshAsync(connection, Legacy, from, to, ct);
    }

    private static async Task<string> MaterializationTableAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var lookup = new NpgsqlCommand(@"
SELECT materialization_hypertable_schema || '.' || materialization_hypertable_name
FROM timescaledb_information.continuous_aggregates
WHERE view_schema = 'collect' AND view_name = $1", connection);
        lookup.Parameters.AddWithValue(view);
        return (string)(await lookup.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Copies <paramref name="view"/>'s newest materialized rows into the bucket <paramref name="days"/> days later,
    /// straight into the materialization hypertable: the view's newest bucket moves, and its ceiling (the materialization
    /// watermark a refresh moves) stays.</summary>
    private static async Task AddLaterBucketAsync(NpgsqlConnection connection, string view, int days, CancellationToken ct)
    {
        var table = await MaterializationTableAsync(connection, view, ct);
        var columns = new List<string>();
        await using (var lookup = new NpgsqlCommand(
            "SELECT attname::text FROM pg_attribute WHERE attrelid = $1::text::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", connection))
        {
            lookup.Parameters.AddWithValue(table);
            await using var reader = await lookup.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                columns.Add(reader.GetString(0));
            }
        }

        var names = string.Join(", ", columns.Select(c => "\"" + c + "\""));
        var values = string.Join(", ", columns.Select(c => c == "bucket" ? "\"bucket\" + make_interval(days => $1)" : "\"" + c + "\""));
        await using var insert = new NpgsqlCommand(
            $"INSERT INTO {table} ({names}) SELECT {values} FROM {table} WHERE bucket = (SELECT max(bucket) FROM {table})", connection);
        insert.Parameters.AddWithValue(days);
        Assert.True(await insert.ExecuteNonQueryAsync(ct) > 0, "the newest materialized bucket has rows to copy");
    }

    private static async Task<DateTime> DirectMaxBucketAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand($"SELECT max(bucket) FROM collect.{view}", connection);
        return (DateTime)(await read.ExecuteScalarAsync(ct))!;
    }
}
