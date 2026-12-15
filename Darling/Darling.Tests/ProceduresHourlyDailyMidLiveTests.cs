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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11775: the hourly arm of <c>get_top_procedures_by_cpu</c> reads the whole days of its window from <c>procedure_stats_io_daily</c> and the hourly
/// buckets outside them from <c>procedure_stats_io_hourly</c>, and its rows are the io hourly alone's, for every ranking.
///
/// <para><b>The reference</b> is the same call with the daily mid switched off (<see cref="DarlingDataReader.ProceduresDailyMidOffForTests"/>). The
/// route, the first bucket, the ceiling and the tier of the two reads are compared as well as the rows. <b>The mid is taken</b> is read from
/// <see cref="DarlingDataReader.TopProceduresReadResult.ServedByDailyMid"/>.</para>
///
/// <para><b>The store.</b> Four procedures in three databases (one NULL), a measured row every 20 minutes for ten days from a day boundary (so a row sits
/// exactly on every hour and day boundary), and restart rows (interval 0, large deltas) that no rollup holds. The io hourly is refreshed over all ten
/// days, the io daily over the days each test names, and the raw rows are then deleted so the window can only be answered by a rollup. The background
/// workers are stopped, so no policy run moves a floor or a ceiling.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database (the continuous aggregates must never be inherited), so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ProceduresHourlyDailyMidLiveTests
{
    private const int ServerId = -1177502;
    private const string ServerName = "a11775-procs-daily-mid";
    private const int Top = 10;

    /// <summary>A Monday midnight: every day boundary of the store is this plus whole days.</summary>
    private static readonly DateTime D0 = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly TopRanking[] Rankings = [TopRanking.Cpu, TopRanking.Duration, TopRanking.Reads, TopRanking.Executions];

    private static RollupCoverage Coverage(DateTime? hourlyFloor, DateTime? dailyFloor, DateTime? dailyCeiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (hourlyFloor is DateTime hf) { floors[TimescaleSupport.ProcedureStatsIoHourlyView] = hf; }
        if (dailyFloor is DateTime df) { floors[TimescaleSupport.ProcedureStatsIoDailyView] = df; }
        if (dailyCeiling is DateTime dc) { ceilings[TimescaleSupport.ProcedureStatsIoDailyView] = dc; }
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    /// <summary>The plan, with no store: the days begin at the first midnight at or after the latest of the window's start and the two floors, and end at the
    /// last midnight at or before the earliest of the window's end, the hourly ceiling, the daily ceiling and the daily policy's settled day.</summary>
    [Fact]
    public void ThePlan_TakesWholeDaysInsideEveryBound_AndIsNullWhenAGuardFails()
    {
        var farFuture = D0.AddYears(5);
        var deep = Coverage(D0, D0, D0.AddDays(9));

        var plan = DarlingDataReader.PlanProceduresDailyMid(deep, D0.AddDays(1).AddHours(5).AddMinutes(40), D0.AddDays(8).AddHours(17).AddMinutes(25), D0.AddDays(10), farFuture);
        Assert.Equal(D0.AddDays(2), plan!.From);
        Assert.Equal(D0.AddDays(8), plan.To);

        /* Both ends on a day boundary: the bucket that begins at the start is read, the bucket that begins at the end is not. */
        plan = DarlingDataReader.PlanProceduresDailyMid(deep, D0.AddDays(1), D0.AddDays(8), D0.AddDays(10), farFuture);
        Assert.Equal(D0.AddDays(1), plan!.From);
        Assert.Equal(D0.AddDays(8), plan.To);

        /* The daily ceiling below the end, then the hourly ceiling below both. */
        plan = DarlingDataReader.PlanProceduresDailyMid(deep, D0.AddDays(2), D0.AddDays(9).AddHours(20), D0.AddDays(10), farFuture);
        Assert.Equal(D0.AddDays(9), plan!.To);
        plan = DarlingDataReader.PlanProceduresDailyMid(deep, D0.AddDays(2), D0.AddDays(9).AddHours(20), D0.AddDays(7).AddHours(12), farFuture);
        Assert.Equal(D0.AddDays(7), plan!.To);

        /* A daily floor after the start, and an hourly floor after the start (the io hourly's first bucket is the first the read admits). */
        plan = DarlingDataReader.PlanProceduresDailyMid(Coverage(D0, D0.AddDays(3), D0.AddDays(9)), D0, D0.AddDays(8), D0.AddDays(10), farFuture);
        Assert.Equal(D0.AddDays(3), plan!.From);
        plan = DarlingDataReader.PlanProceduresDailyMid(Coverage(D0.AddDays(2).AddHours(12), D0, D0.AddDays(9)), D0, D0.AddDays(8), D0.AddDays(10), farFuture);
        Assert.Equal(D0.AddDays(3), plan!.From);

        /* A day inside the daily policy's re-read window before now stays on the io hourly. */
        var now = D0.AddDays(8).AddHours(6) + TimescaleSupport.DailyRefreshStartSpanFor(TimescaleSupport.ProcedureStatsIoDailyView);
        plan = DarlingDataReader.PlanProceduresDailyMid(deep, D0.AddDays(1), D0.AddDays(9), D0.AddDays(10), now);
        Assert.Equal(D0.AddDays(8), plan!.To);

        /* No whole day, and each measurement missing. */
        Assert.Null(DarlingDataReader.PlanProceduresDailyMid(deep, D0.AddDays(3).AddHours(5), D0.AddDays(4).AddHours(4), D0.AddDays(10), farFuture));
        Assert.Null(DarlingDataReader.PlanProceduresDailyMid(Coverage(null, D0, D0.AddDays(9)), D0, D0.AddDays(8), D0.AddDays(10), farFuture));
        Assert.Null(DarlingDataReader.PlanProceduresDailyMid(Coverage(D0, null, D0.AddDays(9)), D0, D0.AddDays(8), D0.AddDays(10), farFuture));
        Assert.Null(DarlingDataReader.PlanProceduresDailyMid(Coverage(D0, D0, null), D0, D0.AddDays(8), D0.AddDays(10), farFuture));
        Assert.Null(DarlingDataReader.PlanProceduresDailyMid(RollupCoverage.Unknown, D0, D0.AddDays(8), D0.AddDays(10), farFuture));
    }

    /// <summary>
    /// With the io daily built over nine of the ten days, every ranking returns the io hourly alone's rows at each window below, and the daily mid is
    /// taken wherever a whole day lies inside the read. Windows: ends off the day and off the hour, ends exactly on a day boundary, an end past the io
    /// daily's ceiling (an unbuilt day the io hourly holds), an end on the io hourly's ceiling, and less than a whole day (no mid). Then the io hourly
    /// loses one whole day of buckets (its retention drops them while the io daily keeps the day): the mid read still counts that day and the io
    /// hourly alone does not, which is the io daily supplying the whole days.
    /// </summary>
    [Fact]
    public async Task TheRows_EqualTheIoHourlyAlones_ForEveryRanking_AndTheIoDailySuppliesTheWholeDays()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(0, 9)], ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var cases = new (string Label, DateTime Start, DateTime End, bool Mid)[]
            {
                ("ends off the day and off the hour", D0.AddDays(1).AddHours(5).AddMinutes(40), D0.AddDays(8).AddHours(17).AddMinutes(25), true),
                ("ends on a day boundary", D0.AddDays(1), D0.AddDays(8), true),
                ("end past the io daily's ceiling", D0.AddDays(2).AddHours(6), D0.AddDays(9).AddHours(20).AddMinutes(15), true),
                ("end on the io hourly's ceiling", D0.AddDays(2), D0.AddDays(10), true),
                ("less than a whole day", D0.AddDays(3).AddHours(5), D0.AddDays(4).AddHours(4), false),
            };

            var orders = new HashSet<string>(StringComparer.Ordinal);
            foreach (var (label, start, end, mid) in cases)
            {
                foreach (var ranking in Rankings)
                {
                    var name = $"{label}, {TopRankings.WireName(ranking)}";
                    var actual = await ReadAsync(store, start, end, ranking, dailyMidOff: false, ct);
                    var reference = await ReadAsync(store, start, end, ranking, dailyMidOff: true, ct);

                    Assert.True(reference.Rows.Count >= 4, $"{name}: the window should rank every procedure");
                    Assert.Equal(Shape(reference.Rows), Shape(actual.Rows));
                    Assert.Equal(reference.Tier, actual.Tier);
                    Assert.Equal(reference.IoRoute, actual.IoRoute);
                    Assert.Equal(reference.HourlyFirstBucket, actual.HourlyFirstBucket);
                    Assert.Equal(reference.HourlyCeiling, actual.HourlyCeiling);
                    Assert.False(reference.ServedByDailyMid, $"{name}: the reference reads the io hourly alone");
                    Assert.Equal(mid, actual.ServedByDailyMid);
                    if (mid)
                    {
                        orders.Add(string.Join(",", actual.Rows.Select(r => r.ObjectName)));
                    }
                }
            }

            Assert.True(orders.Count >= 4, "the four rankings should order the procedures differently, or the equality above proves little");

            /* The io hourly loses day 4 while the io daily keeps it. */
            await store.DeleteHourlyBucketsAsync(D0.AddDays(4), D0.AddDays(5), ct);
            var start4 = D0.AddDays(1).AddHours(5);
            var end4 = D0.AddDays(8).AddHours(7);
            var withMid = await ReadAsync(store, start4, end4, TopRanking.Cpu, dailyMidOff: false, ct);
            var hourlyAlone = await ReadAsync(store, start4, end4, TopRanking.Cpu, dailyMidOff: true, ct);
            Assert.True(withMid.ServedByDailyMid);
            Assert.True(
                withMid.Rows.Sum(r => r.TotalCpuUs) > hourlyAlone.Rows.Sum(r => r.TotalCpuUs),
                "the mid read counts the day whose io hourly buckets are gone, the io hourly alone does not");
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// An io daily that starts after the window's start reads the days before its floor from the io hourly. A day the io daily lacks while the io hourly
    /// holds it (a refresh that never ran over it) leaves the read on the io hourly alone, and the rows are the io hourly alone's. A window that stops
    /// short of the hole, or starts after it, takes the mid.
    /// </summary>
    [Fact]
    public async Task AnIoDailyFloorAfterTheStart_TakesTheMidFromItsFloor_AndAHoleDayReadsTheIoHourlyAlone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(3, 5), (6, 9)], ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var cases = new (string Label, DateTime Start, DateTime End, bool Mid)[]
            {
                ("floor after the start, no hole in the days", D0.AddHours(12), D0.AddDays(5).AddHours(8), true),
                ("a hole day inside the days", D0.AddDays(1).AddHours(5).AddMinutes(40), D0.AddDays(8).AddHours(17).AddMinutes(25), false),
                ("the window starts after the hole", D0.AddDays(5).AddHours(12), D0.AddDays(9).AddHours(6), true),
            };

            foreach (var (label, start, end, mid) in cases)
            {
                foreach (var ranking in Rankings)
                {
                    var name = $"{label}, {TopRankings.WireName(ranking)}";
                    var actual = await ReadAsync(store, start, end, ranking, dailyMidOff: false, ct);
                    var reference = await ReadAsync(store, start, end, ranking, dailyMidOff: true, ct);

                    Assert.True(reference.Rows.Count >= 4, $"{name}: the window should rank every procedure");
                    Assert.Equal(Shape(reference.Rows), Shape(actual.Rows));
                    Assert.Equal(reference.HourlyFirstBucket, actual.HourlyFirstBucket);
                    Assert.Equal(reference.HourlyCeiling, actual.HourlyCeiling);
                    Assert.Equal(mid, actual.ServedByDailyMid);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// #11808: an io hourly with a floor and no ceiling (its watermark reads as nothing materialized, and the ceiling cached beside its floor is unknown)
    /// still plans a daily mid, because <see cref="DarlingDataReader.PlanProceduresDailyMid"/> needs the io hourly's floor and not its ceiling. The read
    /// then binds no ceiling parameter, so the daily mid's From and To sit one ordinal earlier than they do with a ceiling, and the rows must still equal
    /// the io hourly alone's. Every other case in this class has a ceiling, so only the later ordinals ran in a test.
    /// </summary>
    [Fact]
    public async Task AnIoHourlyWithAFloorAndNoCeiling_StillTakesTheMid_AndTheRowsEqualTheIoHourlyAlones()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(0, 9)], ct);
        if (store is null)
        {
            return;
        }

        await using var hookSource = NpgsqlDataSource.Create(store.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await store.ForgetIoHourlyWatermarkAsync(ct);
            TimescaleSupport.UseRollupFloorCeilingHook(hookSource, (view, _) =>
                string.Equals(view, TimescaleSupport.ProcedureStatsIoHourlyView, StringComparison.Ordinal)
                    ? Task.FromException(new InvalidOperationException("the io hourly's ceiling is not readable in this test"))
                    : Task.CompletedTask);

            /* The premise: a floor, no ceiling, and the io daily whole. */
            await using (var probeSource = NpgsqlDataSource.Create(store.ConnectionString))
            {
                var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(probeSource, ct);
                Assert.NotNull(coverage.FloorOf(TimescaleSupport.ProcedureStatsIoHourlyView));
                Assert.Null(coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoHourlyView));
                Assert.NotNull(coverage.FloorOf(TimescaleSupport.ProcedureStatsIoDailyView));
                Assert.NotNull(coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoDailyView));
            }

            var cases = new (string Label, DateTime Start, DateTime End)[]
            {
                ("ends off the day and off the hour", D0.AddDays(1).AddHours(5).AddMinutes(40), D0.AddDays(8).AddHours(17).AddMinutes(25)),
                ("ends on a day boundary", D0.AddDays(1), D0.AddDays(8)),
            };

            foreach (var (label, start, end) in cases)
            {
                foreach (var ranking in Rankings)
                {
                    var name = $"{label}, {TopRankings.WireName(ranking)}";
                    var actual = await ReadAsync(store, start, end, ranking, dailyMidOff: false, ct);
                    var reference = await ReadAsync(store, start, end, ranking, dailyMidOff: true, ct);

                    Assert.True(reference.Rows.Count >= 4, $"{name}: the window should rank every procedure");
                    Assert.Null(actual.HourlyCeiling);
                    Assert.Null(reference.HourlyCeiling);
                    Assert.False(reference.ServedByDailyMid, $"{name}: the reference reads the io hourly alone");
                    Assert.True(actual.ServedByDailyMid, $"{name}: the mid is planned from the io hourly's floor");
                    Assert.Equal(Shape(reference.Rows), Shape(actual.Rows));
                    Assert.Equal(reference.HourlyFirstBucket, actual.HourlyFirstBucket);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            TimescaleSupport.UseRollupFloorCeilingHook(hookSource, null);
            await store.CleanupAsync(bodySucceeded);
        }
    }

    private static (string Database, string Schema, string Name, long Executions, long CpuUs, long ElapsedUs, long LogicalReads, long PhysicalReads, long LogicalWrites)[] Shape(
        IEnumerable<DarlingDataReader.TopProcedureRow> rows) =>
        rows.Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs, r.TotalLogicalReads, r.TotalPhysicalReads, r.TotalLogicalWrites)).ToArray();

    /// <summary>One routed read through a fresh data source (coverage is cached per data source), with the daily mid on or off.</summary>
    private static async Task<DarlingDataReader.TopProceduresReadResult> ReadAsync(
        SeededStore store, DateTime start, DateTime end, TopRanking ranking, bool dailyMidOff, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(store.ConnectionString);
        DarlingDataReader.ProceduresDailyMidOffForTests.Value = dailyMidOff;
        try
        {
            return await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(
                source, ServerId, start, end, Top, databaseName: null, ranking: ranking, cancellationToken: ct);
        }
        finally
        {
            DarlingDataReader.ProceduresDailyMidOffForTests.Value = false;
        }
    }

    /// <summary>A scratch store with the procedures seeded, the io hourly refreshed over all ten days and the io daily over <c>dailyRanges</c> (whole days from <c>D0</c>).</summary>
    private sealed class SeededStore : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;
        private long _batch;

        private SeededStore(ScratchPostgres scratch, NpgsqlConnection connection)
        {
            _scratch = scratch;
            Connection = connection;
        }

        public NpgsqlConnection Connection { get; }

        public string ConnectionString => _scratch.ConnectionString;

        private async Task ProceduresAsync(string? database, string schema, string name, long cpu, long elapsed, long executions, long reads, int interval, CancellationToken ct)
        {
            _batch++;
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                                                       delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_physical_reads,
                                                       delta_logical_writes, sample_interval_seconds)
                  SELECT $1 + g, $2 + g * INTERVAL '20 minutes', $3, $4, NULLIF($5, ''), $6, $7, '0xS',
                         $8 + (g % 11) * 37, $9 + (g % 7) * 29, $10 + g % 3, $11 + g % 13, g % 5, g % 3, $12
                  FROM generate_series(0, $13) AS g",
                CollectionIdGenerator.Next() + (_batch * 1_000_000L), D0, ServerId, ServerName, database ?? "", schema, name,
                cpu, elapsed, executions, reads, interval, 10 * 72 - 1);
        }

        public static async Task<SeededStore?> CreateAsync((int FromDay, int ToDay)[] dailyRanges, CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live top procedures daily mid tests.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            var created = false;
            try
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
                    "The io rollups are TimescaleDB continuous aggregates.");
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

                await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
                {
                    await stop.ExecuteNonQueryAsync(ct);
                }

                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
                await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

                var store = new SeededStore(scratch, connection);

                /* Cpu, duration, executions and reads each rank the four procedures in a different order. */
                await store.ProceduresAsync("SalesDb", "dbo", "usp_Alpha", 3_000, 500, 2, 10, 300, ct);
                await store.ProceduresAsync("SalesDb", "dbo", "usp_Beta", 1_000, 2_500, 3, 400, 300, ct);
                await store.ProceduresAsync("ReportDb", "ops", "usp_Gamma", 2_000, 1_500, 9, 50, 300, ct);
                await store.ProceduresAsync(null, "dbo", "usp_Null", 800, 800, 1, 900, 300, ct);

                /* Restart rows (interval 0) carry large deltas that neither rollup holds. */
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
                                                           delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, sample_interval_seconds)
                      SELECT CollectionId, T, $1, $2, 'SalesDb', 'dbo', 'usp_Alpha', '0xS', 9000000, 9000000, 9, 9000000, 0
                      FROM (VALUES ($3::bigint, $4::timestamp), ($5::bigint, $6::timestamp)) AS v(CollectionId, T)",
                    ServerId, ServerName, CollectionIdGenerator.Next() + 900_000_000L, D0.AddDays(3).AddHours(12), CollectionIdGenerator.Next() + 900_000_001L, D0.AddDays(6));

                await Refresh(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, 0, 10, ct);
                await Refresh(connection, TimescaleSupport.ProcedureStatsIoHourlyView, 0, 10, ct);
                foreach (var (fromDay, toDay) in dailyRanges)
                {
                    await Refresh(connection, TimescaleSupport.ProcedureStatsIoDailyView, fromDay, toDay, ct);
                }

                /* The raw rows go, so no window can be answered from raw and every read is the rollups'. */
                await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collect.procedure_stats WHERE server_id = $1", ServerId);

                created = true;
                return store;
            }
            finally
            {
                if (!created)
                {
                    await connection.DisposeAsync();
                    await scratch.DisposeAsync();
                }
            }
        }

        private static async Task Refresh(NpgsqlConnection connection, string view, int fromDay, int toDay, CancellationToken ct)
        {
            await using var command = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            command.Parameters.AddWithValue(D0.AddDays(fromDay));
            command.Parameters.AddWithValue(D0.AddDays(toDay));
            await command.ExecuteNonQueryAsync(ct);
        }

        /// <summary>Sets the io hourly's watermark back to before 2000, which the store's watermark reads (<see cref="RollupMaterializationWatermark.WatermarkSql"/>) as nothing materialized,
        /// while the buckets and so the floor stay.</summary>
        public async Task ForgetIoHourlyWatermarkAsync(CancellationToken ct)
        {
            await DarlingMcpTestData.ExecAsync(Connection, ct,
                @"UPDATE _timescaledb_catalog.continuous_aggs_watermark
                  SET watermark = -86400000000
                  WHERE mat_hypertable_id = (SELECT mat_hypertable_id FROM _timescaledb_catalog.continuous_agg
                                             WHERE user_view_schema = 'collect' AND user_view_name = $1)",
                TimescaleSupport.ProcedureStatsIoHourlyView);
        }

        /// <summary>Deletes the io hourly's materialized buckets in <c>[from, to)</c>, the way its retention drops old chunks while the io daily keeps their days.</summary>
        public async Task DeleteHourlyBucketsAsync(DateTime from, DateTime to, CancellationToken ct)
        {
            await using var find = new NpgsqlCommand(
                "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) FROM timescaledb_information.continuous_aggregates "
                + $"WHERE view_schema = 'collect' AND view_name = '{TimescaleSupport.ProcedureStatsIoHourlyView}'", Connection);
            var hypertable = (string)(await find.ExecuteScalarAsync(ct))!;
            await DarlingMcpTestData.ExecAsync(Connection, ct, $"DELETE FROM {hypertable} WHERE bucket >= $1 AND bucket < $2", from, to);
        }

        public Task CleanupAsync(bool bodySucceeded) =>
            LiveStoreCleanup.RunAsync(ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
            });

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
