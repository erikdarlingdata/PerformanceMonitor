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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10434: the Top Queries slicer, for a window the raw tier answers (a one-day pick), reads its whole hours from the io hourly rollup once
/// the window holds <c>RankedFromRollupMinWholeHours</c> of them, and raw rows only for the partial hours at its
/// edges. The oracle is the raw statement over the same window (<see cref="ViewerDataService.QueryStatsSlicerSql"/>): every bucket must equal
/// it, for a window that starts and ends on the hour (with a row stamped on each bound), one whose bounds are inside an hour, one of exactly
/// the minimum whole hours, and a database filter. The seed has restart rows in an edge and in a whole hour, which neither read counts, and
/// rows with no hash. A raw row changed after the rollup's refresh proves the route: the routed strips then differ from raw in that hour
/// only, and a window of fewer whole hours, which stays on raw, still equals raw.
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database, so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class QueryStatsSlicerRawTierRouteLiveTests
{
    private const int ServerId = -104341;
    private const string ServerName = "query-slicer-raw-tier";

    private static readonly DateTime Hour = FloorToHour(DateTime.UtcNow);

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    private static (DateTime Start, DateTime End) OnTheHour => (Hour.AddHours(-27), Hour.AddHours(-3));

    private static (DateTime Start, DateTime End) PartHours => (Hour.AddHours(-27).AddMinutes(17), Hour.AddHours(-3).AddMinutes(33));

    /// <summary>Whole hours from Hour-9 to Hour-3: exactly the minimum, so the rollup serves it.</summary>
    private static (DateTime Start, DateTime End) MinimumWholeHours => (Hour.AddHours(-10).AddMinutes(30), Hour.AddHours(-3).AddMinutes(30));

    /// <summary>Whole hours from Hour-8 to Hour-3: one under the minimum, so the strip reads raw (at the hour's width, the window is over two hours).</summary>
    private static (DateTime Start, DateTime End) TooFewWholeHours => (Hour.AddHours(-9).AddMinutes(30), Hour.AddHours(-3).AddMinutes(30));

    [Fact]
    public Task Slicer_ForARawTierWindow_ReadsTheWholeHoursFromTheRollup_AndEveryBucketEqualsTheRawRead() =>
        WithStoreAsync(async (scratch, connection, ct) =>
        {
            await SeedAsync(connection, ct);
            await RefreshAsync(connection, ct);

            /* The windows are what their names say: the whole hours of the on-the-hour window begin an hour after its start. */
            var onTheHourWhole = ViewerDataService.ProcSlicerWholeHours(OnTheHour.Start, OnTheHour.End, Hour)!.Value;
            Assert.Equal(Hour.AddHours(-26), onTheHourWhole.Start);
            Assert.Equal(Hour.AddHours(-3), onTheHourWhole.End);
            var minimum = ViewerDataService.ProcSlicerWholeHours(MinimumWholeHours.Start, MinimumWholeHours.End, Hour)!.Value;
            Assert.Equal((double)ViewerDataService.RankedFromRollupMinWholeHours, (minimum.End - minimum.Start).TotalHours);
            var tooFew = ViewerDataService.ProcSlicerWholeHours(TooFewWholeHours.Start, TooFewWholeHours.End, Hour)!.Value;
            Assert.Equal(ViewerDataService.RankedFromRollupMinWholeHours - 1.0, (tooFew.End - tooFew.Start).TotalHours);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var (_, tier) = await viewer.GetTopQueriesByCpuTierAsync(ServerId, OnTheHour.Start, OnTheHour.End, cancellationToken: ct);
            Assert.Equal("raw", tier);

            var windows = new[] { OnTheHour, PartHours, MinimumWholeHours, TooFewWholeHours };
            var before = new Dictionary<(DateTime, DateTime), List<Bucket>>();
            foreach (var window in windows)
            {
                var raw = Buckets(await RawAsync(viewer, window.Start, window.End, null, ct));
                Assert.True(raw.Count >= 6, $"{window}: the raw read drew {raw.Count} buckets");
                Assert.Equal(raw, Buckets(await viewer.GetQueryStatsSlicerDataAsync(ServerId, window.Start, window.End, cancellationToken: ct)));
                before[window] = raw;
            }

            var dbA = Buckets(await RawAsync(viewer, PartHours.Start, PartHours.End, ["DbA"], ct));
            Assert.NotEmpty(dbA);
            Assert.NotEqual(before[PartHours], dbA);
            Assert.Equal(dbA, Buckets(await viewer.GetQueryStatsSlicerDataAsync(ServerId, PartHours.Start, PartHours.End, ["DbA"], ct)));

            /* The raw read leaves out the row stamped on the start, and the first bucket of the on-the-hour window holds the hour after it. */
            Assert.Equal(OnTheHour.Start, before[OnTheHour][0].Time);
            Assert.Equal(OnTheHour.End, before[OnTheHour][^1].Time);

            /* A raw row of a whole hour changed after the refresh: the rollup still holds the row as it was. */
            var changedHour = Hour.AddHours(-6);
            await using (var bump = new NpgsqlCommand($"""
                UPDATE collect.query_stats SET delta_worker_time = delta_worker_time + 9000000
                WHERE collection_id = (SELECT collection_id FROM collect.query_stats
                                       WHERE server_id = {ServerId} AND collection_time > $1 AND collection_time < $2 AND sample_interval_seconds = 300
                                       ORDER BY collection_time, collection_id LIMIT 1)
                """, connection))
            {
                bump.Parameters.AddWithValue(NpgsqlDbType.Timestamp, changedHour);
                bump.Parameters.AddWithValue(NpgsqlDbType.Timestamp, changedHour.AddHours(1));
                Assert.Equal(1, await bump.ExecuteNonQueryAsync(ct));
            }

            foreach (var window in new[] { OnTheHour, PartHours, MinimumWholeHours })
            {
                var raw = Buckets(await RawAsync(viewer, window.Start, window.End, null, ct));
                var routed = Buckets(await viewer.GetQueryStatsSlicerDataAsync(ServerId, window.Start, window.End, cancellationToken: ct));
                Assert.Equal(raw.Count, routed.Count);
                Assert.Equal(new[] { changedHour }, raw.Zip(routed).Where(p => p.First != p.Second).Select(p => p.First.Time).ToArray());
                Assert.Equal(before[window], routed);
            }

            var tooFewRaw = Buckets(await RawAsync(viewer, TooFewWholeHours.Start, TooFewWholeHours.End, null, ct));
            Assert.NotEqual(before[TooFewWholeHours], tooFewRaw);
            Assert.Equal(tooFewRaw, Buckets(await viewer.GetQueryStatsSlicerDataAsync(ServerId, TooFewWholeHours.Start, TooFewWholeHours.End, cancellationToken: ct)));
        });

    private sealed record Bucket(DateTime Time, long Count, double Cpu, double Elapsed, double Reads, double Writes, double Physical);

    private static List<Bucket> Buckets(List<TimeSliceBucket> buckets) =>
        [.. buckets.Select(b => new Bucket(b.BucketTime, b.SessionCount, b.TotalCpu, b.TotalElapsed, b.TotalReads, b.TotalWrites, b.TotalPhysicalReads))];

    /// <summary>The raw statement the slicer runs when the rollup does not serve the window, over this window.</summary>
    private static Task<List<TimeSliceBucket>> RawAsync(ViewerDataService viewer, DateTime start, DateTime end, IReadOnlyList<string>? databases, CancellationToken ct) =>
        viewer.ReadQueryStatsSlicerAsync(ViewerDataService.QueryStatsSlicerSql, ServerId, start, end, databases, ct);

    /// <summary>
    /// Six statements over two databases, one with no hash, sampled every five minutes from 30 hours back to the hour before the
    /// current one, most hours holding most of them; the grid puts a row on every hour boundary, so on each bound of the on-the-hour
    /// window. Beside them, restart rows (a zero interval, deltas above zero): in the start edge, in a whole hour and in the end edge.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using (var seed = new NpgsqlCommand($"""
            INSERT INTO collect.query_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time,
                 delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
            SELECT {ServerId}::bigint * 1000000 + row_number() OVER (ORDER BY t, k), t, {ServerId}, '{ServerName}',
                   CASE WHEN k < 3 THEN 'DbA' ELSE 'DbB' END, CASE WHEN k = 5 THEN NULL ELSE '0xRT' || k END, 1 + k,
                   100 * (k + 1) + extract(minute FROM t)::int, 90 * (k + 1) + extract(hour FROM t)::int, 1000 + 17 * k + extract(minute FROM t)::int,
                   k % 3 + extract(minute FROM t)::int % 4, CASE WHEN (k + extract(minute FROM t)::int) % 11 = 0 THEN NULL ELSE k + 1 END, 300
            FROM generate_series($1::timestamp, $2::timestamp, interval '5 minutes') AS t, generate_series(0, 5) AS k
            WHERE (k + extract(hour FROM t)::int) % 4 <> 0 OR k = 0
            """, connection))
        {
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-30));
            seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-1).AddMinutes(-5));
            Assert.True(await seed.ExecuteNonQueryAsync(ct) > 1000);
        }

        await using var restarts = new NpgsqlCommand($"""
            INSERT INTO collect.query_stats
                (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time,
                 delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, sample_interval_seconds)
            SELECT {ServerId}::bigint * 1000000 + 900000 + i, t, {ServerId}, '{ServerName}', 'DbA', '0xRESTART', 5, 70000000, 70000000, 70000000, 7000, 7000, 0
            FROM unnest(ARRAY[$1::timestamp, $2::timestamp, $3::timestamp]) WITH ORDINALITY AS r(t, i)
            """, connection);
        restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-27).AddMinutes(40));
        restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-15).AddMinutes(20));
        restarts.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-3).AddMinutes(10));
        Assert.Equal(3, await restarts.ExecuteNonQueryAsync(ct));
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour.AddHours(-32));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, Hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task WithStoreAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live raw-tier query slicer test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live raw-tier query slicer test needs TimescaleDB.");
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
            await body(scratch, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt)));
            });
        }
    }
}
