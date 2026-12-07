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
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using DarlingWorker = PerformanceMonitor.Darling.Service.DarlingWorker;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10634: an off-grid aggregate's chunks are as wide as the service sets only when the ensure sweep's width step ran. The startup daily backfill,
/// the collection-health warmup and the materialization-hole repair each write the aggregate's chunks on a schedule of their own, so each sets
/// the width before its first write, and a width that cannot be set skips that write (with a Warning naming the view and the issue) so no chunk is
/// made at TimescaleDB's default width. The next start retries the backfill and the warmup, and the next repair retries the hole repair.
///
/// <para>The width step failing is staged as the <c>--backfill-rollups</c> test in <see cref="CpuHourlyRollupLiveTests"/> stages it: the store is
/// left at a width the sweep would change, another connection holds a row lock on the materialization's time dimension (which excludes
/// <c>set_chunk_time_interval</c> but not a read), and the path's connection gives up on a lock after half a second. With the width already set the
/// path calls nothing that takes the lock, so the same lock does not stop it.</para>
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/> and
/// drops it whole.</para>
/// </summary>
public sealed class OffGridWidthFirstWriteLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10634 tests.";

    private const int WaitServerId = 10634;
    private const int CpuServerId = 10635;

    /// <summary>A width the ensure sweep would change for every view here.</summary>
    private const int TamperedDays = 5;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheStartupDailyBackfill_SetsTheWidthFirst_AndWithoutItWritesNoChunk(bool widthAlreadySet)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildStoreAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? product = null;
        try
        {
            var view = TimescaleSupport.WaitStatsDailyView;
            var expected = (long)TimescaleSupport.OffGridMaterializationChunkIntervalSpanFor(view).TotalSeconds;
            var now = LiveClock.Now();
            await SeedWaitStatsAsync(connection, now, ct);
            Assert.Equal(0L, await ChunkCountAsync(connection, view, ct));

            if (!widthAlreadySet)
            {
                await SetWidthAsync(connection, view, TamperedDays, ct);
            }

            Assert.Equal(widthAlreadySet ? expected : TamperedDays * 86400L, await WidthSecondsAsync(connection, view, ct));

            holder = await HoldDimensionLockAsync(scratch, connection, view, ct);
            product = await OpenWithLockTimeoutAsync(scratch, ct);
            var log = new CapturingTestLogger();
            var ran = await TimescaleSupport.BackfillWaitStatsDailyAsync(product, log, now, ct);

            if (widthAlreadySet)
            {
                Assert.True(ran, $"the width is set, so the backfill writes as before. {log.Joined}");
                Assert.True(await ChunkCountAsync(connection, view, ct) > 0, "the backfill made the rollup's chunks");
                Assert.Equal(expected, await WidthSecondsAsync(connection, view, ct));
                Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));
            }
            else
            {
                Assert.False(ran, $"a width that cannot be set skips the backfill. {log.Joined}");
                Assert.Equal(0L, await ChunkCountAsync(connection, view, ct));
                Assert.Equal(TamperedDays * 86400L, await WidthSecondsAsync(connection, view, ct));
                AssertWarned(log, view);

                /* The next start retries: with the lock gone it sets the width and then writes. */
                await holder.DisposeAsync();
                holder = null;
                Assert.True(await TimescaleSupport.BackfillWaitStatsDailyAsync(product, log, now, ct), $"the retry backfills. {log.Joined}");
                Assert.Equal(expected, await WidthSecondsAsync(connection, view, ct));
                Assert.True(await ChunkCountAsync(connection, view, ct) > 0, "the retry made the rollup's chunks");
            }

            /* The view held no chunk before the call, so every chunk now is one this test's writes made: each spans the service's width. */
            await AssertEveryChunkSpansAsync(connection, view, expected, ct);

            bodySucceeded = true;
        }
        finally
        {
            await DisposeAllAsync(holder, product);
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheCollectionHealthWarmup_SetsTheWidthFirst_AndWithoutItWritesNoChunk(bool widthAlreadySet)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildStoreAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? product = null;
        try
        {
            var view = TimescaleSupport.CollectionHealthHourlyView;
            var expected = (long)TimescaleSupport.OffGridMaterializationChunkIntervalSpanFor(view).TotalSeconds;
            var now = LiveClock.Now();
            await SeedCollectionLogAsync(connection, now, ct);
            Assert.Equal(0L, await ChunkCountAsync(connection, view, ct));

            if (!widthAlreadySet)
            {
                await SetWidthAsync(connection, view, TamperedDays, ct);
            }

            Assert.Equal(widthAlreadySet ? expected : TamperedDays * 86400L, await WidthSecondsAsync(connection, view, ct));

            holder = await HoldDimensionLockAsync(scratch, connection, view, ct);
            product = await OpenWithLockTimeoutAsync(scratch, ct);
            var log = new CapturingTestLogger();
            var ran = await TimescaleSupport.WarmCollectionHealthHourlyAsync(product, log, now, ct);

            if (widthAlreadySet)
            {
                Assert.True(ran, $"the width is set, so the warmup refreshes as before. {log.Joined}");
                Assert.True(await ChunkCountAsync(connection, view, ct) > 0, "the warmup made the rollup's chunks");
                Assert.Equal(expected, await WidthSecondsAsync(connection, view, ct));
                Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));
            }
            else
            {
                Assert.False(ran, $"a width that cannot be set skips the warmup. {log.Joined}");
                Assert.Equal(0L, await ChunkCountAsync(connection, view, ct));
                Assert.Equal(TamperedDays * 86400L, await WidthSecondsAsync(connection, view, ct));
                AssertWarned(log, view);

                await holder.DisposeAsync();
                holder = null;
                Assert.True(await TimescaleSupport.WarmCollectionHealthHourlyAsync(product, log, now, ct), $"the retry refreshes. {log.Joined}");
                Assert.Equal(expected, await WidthSecondsAsync(connection, view, ct));
                Assert.True(await ChunkCountAsync(connection, view, ct) > 0, "the retry made the rollup's chunks");
            }

            /* The view held no chunk before the call, so every chunk now is one this test's writes made: each spans the service's width. */
            await AssertEveryChunkSpansAsync(connection, view, expected, ct);

            bodySucceeded = true;
        }
        finally
        {
            await DisposeAllAsync(holder, product);
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The hole repair on the SQL Server CPU rollup: raw holds the pre-outage tail (hours 3 and 4) that the aggregate never took, the shape the
    /// repair's own live test stages. With the width unsettable the pass repairs nothing for the rollup, counts it as a failure (#10663) so the
    /// repair epoch is not stamped and the Periodic pass relaunches the repair, and the relaunch after the lock is gone closes the hole. With the
    /// width set it closes the hole at once. The gap sits inside the rollup's existing chunk, so the case shows the repair writes nothing (the
    /// holes stay and the width is unchanged), not that no chunk is made: a chunk count cannot tell the two apart here. A gap in a range with no
    /// chunk yet would need a materialized bucket in another 30-day chunk range on each side of it inside the scan's 35-day horizon, which the
    /// date decides.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheHoleRepair_SetsTheWidthFirst_AndWithoutItRepairsNothing(bool widthAlreadySet)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildStoreAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? product = null;
        try
        {
            var view = CpuHourlyRollup.SqlServerView;
            var expected = (long)TimescaleSupport.OffGridMaterializationChunkIntervalSpanFor(view).TotalSeconds;
            var utcNow = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc);
            var h0 = utcNow.Date.AddDays(-1);
            DateTime H(int n) => h0.AddHours(n);

            await SeedCpuAsync(connection, new[] { 0, 1, 2 }, H, ct);
            await RefreshAsync(connection, view, H(0), H(3), ct);
            await SeedCpuAsync(connection, new[] { 3, 4 }, H, ct);
            await SeedCpuAsync(connection, new[] { 9, 10 }, H, ct);
            await RefreshAsync(connection, view, H(9), H(11), ct);
            Assert.Equal(new[] { H(0), H(1), H(2), H(9), H(10) }, await MaterializedBucketsAsync(connection, view, ct));

            if (!widthAlreadySet)
            {
                await SetWidthAsync(connection, view, TamperedDays, ct);
            }

            Assert.Equal(widthAlreadySet ? expected : TamperedDays * 86400L, await WidthSecondsAsync(connection, view, ct));

            holder = await HoldDimensionLockAsync(scratch, connection, view, ct);
            product = await OpenWithLockTimeoutAsync(scratch, ct);
            var log = new CapturingTestLogger();
            var summary = await TimescaleSupport.RepairMaterializationHolesAsync(product, log, utcNow, ct);

            if (widthAlreadySet)
            {
                Assert.True(summary.HolesRepaired == 1 && summary.HolesRemaining == 0, $"the width is set, so the hole closes as before. {log.Joined}");
                Assert.Equal(new[] { H(0), H(1), H(2), H(3), H(4), H(9), H(10) }, await MaterializedBucketsAsync(connection, view, ct));
                Assert.Equal(expected, await WidthSecondsAsync(connection, view, ct));
                Assert.DoesNotContain("#10634", log.Joined, StringComparison.Ordinal);
                Assert.True(DarlingWorker.RepairEpochStampAllowed(summary), $"a clean pass stamps the repair epoch. Failures {summary.Failures}. {log.Joined}");
            }
            else
            {
                Assert.Equal(0, summary.HolesRepaired);
                Assert.Equal(new[] { H(0), H(1), H(2), H(9), H(10) }, await MaterializedBucketsAsync(connection, view, ct));
                Assert.Equal(TamperedDays * 86400L, await WidthSecondsAsync(connection, view, ct));
                AssertWarned(log, view);

                /* #10663: the rollup's hole stands, so the pass is not clean. A stamped epoch would stop the Periodic pass from relaunching the
                   repair, and the hole would wait for the next start. */
                Assert.True(summary.Failures == 1, $"the rollup whose width cannot be set counts as a failure. Failures {summary.Failures}, skipped {summary.AggregatesSkipped}. {log.Joined}");
                Assert.False(DarlingWorker.RepairEpochStampAllowed(summary), $"a pass that left a hole for its width must not stamp the repair epoch. {log.Joined}");

                /* The Periodic relaunch, with the lock gone: it sets the width, closes the hole and may stamp. */
                await holder.DisposeAsync();
                holder = null;
                summary = await TimescaleSupport.RepairMaterializationHolesAsync(product, log, utcNow, ct);
                Assert.True(summary.HolesRepaired == 1 && summary.HolesRemaining == 0, $"the relaunch closes the hole. {log.Joined}");
                Assert.Equal(new[] { H(0), H(1), H(2), H(3), H(4), H(9), H(10) }, await MaterializedBucketsAsync(connection, view, ct));
                Assert.Equal(expected, await WidthSecondsAsync(connection, view, ct));
                Assert.True(DarlingWorker.RepairEpochStampAllowed(summary), $"the relaunch that closed the hole stamps the repair epoch. Failures {summary.Failures}. {log.Joined}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await DisposeAllAsync(holder, product);
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static void AssertWarned(CapturingTestLogger log, string view)
    {
        Assert.True(
            log.Lines.Any(line => line.StartsWith("Warning:", StringComparison.Ordinal)
                && line.Contains("#10634", StringComparison.Ordinal)
                && line.Contains(view, StringComparison.Ordinal)),
            $"a Warning must name {view} and #10634. {log.Joined}");
    }

    private static async Task DisposeAllAsync(NpgsqlConnection? holder, NpgsqlConnection? product)
    {
        /* Closing the holder rolls its transaction back and frees the lock before the scratch store is dropped. */
        if (holder is not null)
        {
            await holder.DisposeAsync();
        }

        if (product is not null)
        {
            await product.DisposeAsync();
        }
    }

    /// <summary>
    /// A store as the service leaves it after its sweeps: hypertables, the collection-log hypertable and every aggregate with its width set.
    /// A skip or a throw in the setup closes the connection here, because the caller has none to close yet.
    /// </summary>
    private static async Task<NpgsqlConnection> BuildStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #10634 tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static async Task<NpgsqlConnection> OpenWithLockTimeoutAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=500" }.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// A transaction on its own connection that holds a row lock on the view's materialization time dimension. set_chunk_time_interval updates that
    /// row, so it waits, while reads of the rollup answer as before.
    /// </summary>
    private static async Task<NpgsqlConnection> HoldDimensionLockAsync(ScratchPostgres scratch, NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materializationId = await ScalarAsync<int>(connection, $@"
SELECT mat_hypertable_id FROM _timescaledb_catalog.continuous_agg
WHERE user_view_schema = 'collect' AND user_view_name = '{view}'", ct);
        var holder = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await holder.OpenAsync(ct);
            await holder.BeginTransactionAsync(ct);
            await ExecuteAsync(holder, $"SELECT 1 FROM _timescaledb_catalog.dimension WHERE hypertable_id = {materializationId} FOR UPDATE", ct);
            return holder;
        }
        catch
        {
            await holder.DisposeAsync();
            throw;
        }
    }

    private static async Task SetWidthAsync(NpgsqlConnection connection, string view, int days, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        await ExecuteAsync(
            connection, $"SELECT set_chunk_time_interval('{materialization.Value.Schema}.{materialization.Value.Name}'::regclass, INTERVAL '{days} days')", ct);
    }

    private static Task<long> WidthSecondsAsync(NpgsqlConnection connection, string view, CancellationToken ct) => ScalarAsync<long>(connection, $@"
SELECT EXTRACT(EPOCH FROM d.time_interval)::bigint
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.dimensions AS d
  ON  d.hypertable_schema = ca.materialization_hypertable_schema
  AND d.hypertable_name = ca.materialization_hypertable_name
  AND d.dimension_type = 'Time'
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'", ct);

    private static Task<long> ChunkCountAsync(NpgsqlConnection connection, string view, CancellationToken ct) => ScalarAsync<long>(connection, $@"
SELECT count(*)
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON  c.hypertable_schema = ca.materialization_hypertable_schema
  AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'", ct);

    /// <summary>
    /// Every chunk of the view's materialization, read from the chunk catalog, spans <paramref name="expectedSeconds"/>. A chunk made at
    /// TimescaleDB's default width before a later width change keeps its own span, so this fails where a configured width and a chunk count pass.
    /// </summary>
    private static async Task AssertEveryChunkSpansAsync(NpgsqlConnection connection, string view, long expectedSeconds, CancellationToken ct)
    {
        var spans = new List<long>();
        await using var read = new NpgsqlCommand($@"
SELECT EXTRACT(EPOCH FROM c.range_end - c.range_start)::bigint
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON  c.hypertable_schema = ca.materialization_hypertable_schema
  AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'
ORDER BY c.range_start", connection);
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                spans.Add(reader.GetInt64(0));
            }
        }

        Assert.NotEmpty(spans);
        Assert.True(
            spans.All(span => span == expectedSeconds),
            $"every chunk of {view} must span {expectedSeconds} s; the spans are {string.Join(", ", spans)}");
    }

    /// <summary>Raw wait rows on each of the three days before today, so the daily rollup has closed days to backfill.</summary>
    private static async Task SeedWaitStatsAsync(NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT 1063400000 + row_number() OVER (), t, $2, 'width-first-write-server', 'WRITELOG', 5, 40, 60
FROM generate_series(date_trunc('day', $1::timestamp) - interval '3 days' + interval '12 hours', date_trunc('day', $1::timestamp) - interval '1 day' + interval '12 hours', interval '1 day') AS t",
            connection) { CommandTimeout = 300 };
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, now);
        seed.Parameters.AddWithValue(WaitServerId);
        await seed.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One run an hour for five days, ending three hours before now, inside the warmup's eight day window.</summary>
    private static async Task SeedCollectionLogAsync(NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
SELECT 1063500000 + row_number() OVER (), $2, 'width-first-write-server', 'wait_stats', t, 1, 'SUCCESS', 5, NULL
FROM generate_series($1::timestamp - interval '5 days', $1::timestamp - interval '3 hours', interval '1 hour') AS t",
            connection) { CommandTimeout = 300 };
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, now);
        seed.Parameters.AddWithValue(WaitServerId);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedCpuAsync(NpgsqlConnection connection, int[] hours, Func<int, DateTime> hour, CancellationToken ct)
    {
        var id = await ScalarAsync<long>(connection, "SELECT COALESCE(max(collection_id), 0)::bigint FROM collect.cpu_utilization_stats", ct);
        foreach (var n in hours)
        {
            var sample = hour(n);
            await using var command = new NpgsqlCommand(
                "INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization) " +
                "VALUES ($1, $2, $3, 'width-first-write-cpu', $4, $4, 20, 3)", connection);
            command.Parameters.AddWithValue(++id);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(sample.AddSeconds(5), DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(CpuServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(sample, DateTimeKind.Unspecified));
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task<DateTime[]> MaterializedBucketsAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var buckets = new List<DateTime>();
        await using var read = new NpgsqlCommand($"SELECT DISTINCT bucket FROM collect.{view} WHERE server_id = $1 ORDER BY bucket", connection);
        read.Parameters.AddWithValue(CpuServerId);
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            buckets.Add(reader.GetDateTime(0));
        }

        return buckets.ToArray();
    }

    private static Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
        => ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', '{from:yyyy-MM-dd HH:mm:ss}', '{to:yyyy-MM-dd HH:mm:ss}')", ct);

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        var value = await command.ExecuteScalarAsync(ct);
        return (T)Convert.ChangeType(value!, typeof(T), System.Globalization.CultureInfo.InvariantCulture);
    }
}
