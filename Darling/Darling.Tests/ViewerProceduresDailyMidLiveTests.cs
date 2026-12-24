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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11807: the Viewer's hourly Top Procedures grid (the 7 day window) reads the whole settled days of its window from <c>procedure_stats_io_daily</c>
/// and the hourly buckets outside them from <c>procedure_stats_io_hourly</c>, and its rows are the io hourly alone's, in every column the grid shows.
///
/// <para><b>The reference</b> is the same call with the daily mid switched off (<see cref="ProceduresIoDailyMid.OffForTests"/>). The tier, the route, the
/// first bucket and the edges note (which names the ceiling and the floor) of the two reads are compared as well as the rows. <b>The mid is taken</b>
/// is read from <see cref="ViewerRoutedRead{TRow}.ServedByDailyMid"/>. <b>The grid's sorts</b> re-order the page's rows client side over the columns
/// the statement sums, so each sort's order over the mid's rows is compared with its order over the reference's.</para>
///
/// <para><b>The store.</b> Four procedures in three databases (one NULL), a measured row every 20 minutes for ten days from a day boundary (so a row sits
/// exactly on every hour and day boundary), and restart rows (interval 0, large deltas) that no rollup holds. The io hourly is refreshed over all ten
/// days (or from a later day), the io daily over the days a test names, and the raw rows are then deleted so the window can only be answered by a
/// rollup. The background workers are stopped, so no policy run moves a floor or a ceiling.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database (the continuous aggregates must never be inherited), so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class ViewerProceduresDailyMidLiveTests
{
    private const int ServerId = -1180701;
    private const string ServerName = "a11807-viewer-procs-daily-mid";

    /// <summary>A Monday midnight: every day boundary of the store is this plus whole days.</summary>
    private static readonly DateTime D0 = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>Every sort the grid offers: a column header re-orders the page's rows by one of these, so each reads only what the statement sums.</summary>
    private static readonly (string Name, Func<ViewerProcedureStatsRow, double> Key)[] Sorts =
    [
        ("Total CPU", r => r.TotalCpuUs),
        ("Total duration", r => r.TotalElapsedUs),
        ("Avg CPU", r => (double)r.TotalCpuUs / Math.Max(1L, r.TotalExecutions)),
        ("Avg duration", r => (double)r.TotalElapsedUs / Math.Max(1L, r.TotalExecutions)),
        ("Executions", r => r.TotalExecutions),
        ("Logical reads", r => r.TotalLogicalReads ?? -1),
        ("Physical reads", r => r.TotalPhysicalReads ?? -1),
        ("Logical writes", r => r.TotalLogicalWrites ?? -1),
    ];

    /// <summary>
    /// With the io daily built over nine of the ten days, the grid returns the io hourly alone's rows at each window below, and the daily mid is taken
    /// wherever a whole day lies inside the read. Windows: seven days with both ends off the day and off the hour, ends exactly on a day boundary, an end
    /// past the io daily's ceiling (an unbuilt day the io hourly holds), an end past the io hourly's ceiling (the note names it), and less than a whole
    /// day (no mid).
    /// </summary>
    [Fact]
    public async Task TheSevenDayGrid_EqualsTheIoHourlyAlones_ForEveryColumnAndSort_AndTheMidIsTakenWhereAWholeDayLies()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(0, 9)], ioHourlyFromDay: 0, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var sevenDaysEnd = D0.AddDays(8).AddHours(17).AddMinutes(25);
            var cases = new (string Label, DateTime Start, DateTime End, bool Mid)[]
            {
                ("seven days, ends off the day and off the hour", sevenDaysEnd.AddDays(-7), sevenDaysEnd, true),
                ("ends on a day boundary", D0.AddDays(1), D0.AddDays(8), true),
                ("end past the io daily's ceiling", D0.AddDays(2).AddHours(6), D0.AddDays(9).AddHours(20).AddMinutes(15), true),
                ("end past the io hourly's ceiling", D0.AddDays(2), D0.AddDays(11), true),
                ("less than a whole day", D0.AddDays(3).AddHours(5), D0.AddDays(4).AddHours(4), false),
            };

            var ceilingText = "materialized only to " + DateTime.SpecifyKind(D0.AddDays(10), DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);
            var orders = new HashSet<string>(StringComparer.Ordinal);
            foreach (var (label, start, end, mid) in cases)
            {
                var actual = await ReadAsync(store, start, end, dailyMidOff: false, ct);
                var reference = await ReadAsync(store, start, end, dailyMidOff: true, ct);

                Assert.True(reference.Rows.Count >= 4, $"{label}: the window should rank every procedure");
                AssertSameRead(label, reference, actual);
                Assert.False(reference.ServedByDailyMid, $"{label}: the reference reads the io hourly alone");
                Assert.Equal(mid, actual.ServedByDailyMid);
                AssertSameSorts(label, reference, actual, orders);
                if (label.StartsWith("end past the io hourly's ceiling", StringComparison.Ordinal))
                {
                    Assert.Contains(ceilingText, actual.HourlyEdgesNote, StringComparison.Ordinal);
                }
            }

            Assert.True(orders.Count >= 4, "the sorts should order the procedures differently, or the equality above proves little");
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
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(3, 5), (6, 9)], ioHourlyFromDay: 0, ct);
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

            var orders = new HashSet<string>(StringComparer.Ordinal);
            foreach (var (label, start, end, mid) in cases)
            {
                var actual = await ReadAsync(store, start, end, dailyMidOff: false, ct);
                var reference = await ReadAsync(store, start, end, dailyMidOff: true, ct);

                Assert.True(reference.Rows.Count >= 4, $"{label}: the window should rank every procedure");
                AssertSameRead(label, reference, actual);
                Assert.Equal(mid, actual.ServedByDailyMid);
                AssertSameSorts(label, reference, actual, orders);
            }

            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The io daily supplies the whole days of the window, and no seam is needed to see it: the io hourly loses one whole settled day of buckets after the
    /// io daily was built (its retention drops them while the io daily keeps the day), and the grid still returns the rows it returned before the loss.
    /// The io hourly alone no longer counts that day, which the reference read shows.
    /// </summary>
    [Fact]
    public async Task TheIoDailySuppliesAWholeDay_TheIoHourlyNoLongerHolds()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(0, 9)], ioHourlyFromDay: 0, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var start = D0.AddDays(1).AddHours(5);
            var end = D0.AddDays(8).AddHours(7);
            var before = await ReadAsync(store, start, end, dailyMidOff: false, ct);
            Assert.True(before.Rows.Count >= 4);

            await store.DeleteHourlyBucketsAsync(D0.AddDays(4), D0.AddDays(5), ct);

            var after = await ReadAsync(store, start, end, dailyMidOff: false, ct);
            Assert.Equal(Shape(before.Rows), Shape(after.Rows));
            Assert.Equal(before.HourlyFirstBucket, after.HourlyFirstBucket);
            Assert.Equal(before.HourlyEdgesNote, after.HourlyEdgesNote);

            var hourlyAlone = await ReadAsync(store, start, end, dailyMidOff: true, ct);
            Assert.True(
                hourlyAlone.Rows.Sum(r => r.TotalCpuUs) < before.Rows.Sum(r => r.TotalCpuUs),
                "the io hourly alone no longer counts the day whose buckets are gone");
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// An io hourly that starts after the window's start is not read alone: the read names another relation below its floor, and the daily mid, which
    /// would take the days from the io daily and leave the early hours to an io hourly that does not hold them, is not taken. A window that starts at or
    /// after the io hourly's floor reads it alone and takes the mid.
    /// </summary>
    [Fact]
    public async Task AnIoHourlyFloorAfterTheStart_ReadsAsBefore_AndAWindowInsideItsFloorTakesTheMid()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(dailyRanges: [(0, 9)], ioHourlyFromDay: 3, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var cases = new (string Label, DateTime Start, DateTime End, bool Mid)[]
            {
                ("starts before the io hourly's floor", D0.AddDays(1).AddHours(5), D0.AddDays(8).AddHours(7), false),
                ("starts after the io hourly's floor", D0.AddDays(3).AddHours(5), D0.AddDays(8).AddHours(7), true),
            };

            var orders = new HashSet<string>(StringComparer.Ordinal);
            foreach (var (label, start, end, mid) in cases)
            {
                var actual = await ReadAsync(store, start, end, dailyMidOff: false, ct);
                var reference = await ReadAsync(store, start, end, dailyMidOff: true, ct);

                Assert.True(reference.Rows.Count >= 4, $"{label}: the window should rank every procedure");
                AssertSameRead(label, reference, actual);
                Assert.Equal(mid, actual.ServedByDailyMid);
                AssertSameSorts(label, reference, actual, orders);
            }

            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    private static void AssertSameRead(
        string label, ViewerRoutedRead<ViewerProcedureStatsRow> reference, ViewerRoutedRead<ViewerProcedureStatsRow> actual)
    {
        Assert.Equal(Shape(reference.Rows), Shape(actual.Rows));
        Assert.Equal("hourly", reference.Tier);
        Assert.Equal(reference.Tier, actual.Tier);
        Assert.Equal(reference.IoRoute, actual.IoRoute);
        Assert.Equal(reference.HourlyFirstBucket, actual.HourlyFirstBucket);
        Assert.Equal(reference.HourlyEdgesNote, actual.HourlyEdgesNote);
        Assert.True(reference.HourlyFirstBucket is not null, $"{label}: the window should hold buckets");
    }

    private static void AssertSameSorts(
        string label, ViewerRoutedRead<ViewerProcedureStatsRow> reference, ViewerRoutedRead<ViewerProcedureStatsRow> actual, HashSet<string> orders)
    {
        foreach (var (name, key) in Sorts)
        {
            var expected = Order(reference.Rows, key);
            Assert.True(string.Equals(expected, Order(actual.Rows, key), StringComparison.Ordinal), $"{label}: the {name} sort orders the rows differently");
            orders.Add(expected);
        }
    }

    private static string Order(IEnumerable<ViewerProcedureStatsRow> rows, Func<ViewerProcedureStatsRow, double> key) =>
        string.Join(",", rows.OrderByDescending(key).ThenBy(r => r.ObjectName, StringComparer.Ordinal).Select(r => r.ObjectName));

    private static (string Database, string Schema, string Name, long Executions, long CpuUs, long ElapsedUs, long? LogicalReads, long? PhysicalReads, long? LogicalWrites)[] Shape(
        IEnumerable<ViewerProcedureStatsRow> rows) =>
        rows.Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs, r.TotalLogicalReads, r.TotalPhysicalReads, r.TotalLogicalWrites)).ToArray();

    /// <summary>One routed read through a fresh Viewer data service (coverage is cached per service), with the daily mid on or off.</summary>
    private static async Task<ViewerRoutedRead<ViewerProcedureStatsRow>> ReadAsync(
        SeededStore store, DateTime start, DateTime end, bool dailyMidOff, CancellationToken ct)
    {
        await using var viewer = new ViewerDataService(store.ConnectionString);
        ProceduresIoDailyMid.OffForTests.Value = dailyMidOff;
        try
        {
            return await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, cancellationToken: ct);
        }
        finally
        {
            ProceduresIoDailyMid.OffForTests.Value = false;
        }
    }

    /// <summary>A scratch store with the procedures seeded, the io hourly refreshed from <c>ioHourlyFromDay</c> to day ten and the io daily over <c>dailyRanges</c> (whole days from <c>D0</c>).</summary>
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

        public static async Task<SeededStore?> CreateAsync((int FromDay, int ToDay)[] dailyRanges, int ioHourlyFromDay, CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Viewer top procedures daily mid tests.");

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
                await Refresh(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ioHourlyFromDay, 10, ct);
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
