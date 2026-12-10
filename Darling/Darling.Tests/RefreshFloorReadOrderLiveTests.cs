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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10830: the refresh floor reads the interval hourly's droppable chunks BEFORE its oldest bucket. The source's retention job takes no
/// lock the floor reads hold, so it can drop a chunk between the two reads. With the oldest bucket read first and the chunk catalog
/// after, a drop in between left the oldest bucket inside the dropped chunk and the catalog no longer listing it, so the floor stayed on
/// days whose source rows were gone and a forced refresh from it emptied the retained daily rows. The test seam runs between the two
/// reads and drops every chunk the floor's own rule counts as droppable.
///
/// <para><b>#1776 own-store</b>: deliberately NOT <c>[Collection("live-postgres")]</c>. Goes through
/// <see cref="ScratchPostgres.CreateAsync"/> and never touches the shared database's tables.</para>
/// </summary>
public sealed class RefreshFloorReadOrderLiveTests
{
    private const string Raw = "query_store_stats";

    private const string IntervalHourly = TimescaleSupport.QueryStoreStatsIntervalHourlyView;

    private const int SetupTimeoutSeconds = 120;

    private const int RawDays = 30;

    private const int MaxPasses = 120;

    private static readonly TimeSpan Budget = TimeSpan.FromHours(1);

    private static Task<(long FreeBytes, string? Error)> Plenty(CancellationToken _) => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null));

    [Fact]
    public async Task TheQueryStoreCorrectedDailyFloor_WhenRetentionDropsTheOldestChunkBetweenTheReads_IsPastTheDroppedDays()
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var oldestRaw = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;
            var floor = oldestRaw.Date.AddDays(1);
            await WriteMarkerAsync(connection, new QueryStoreDailyCopyMarker(floor, floor, floor, QueryStoreDailyCopyMarker.Done));

            var (cutoff, droppableEnd) = await AssertDroppableChunksPastTheOldestBucketAsync(connection, now);
            var pastDropped = droppableEnd == droppableEnd.Date ? droppableEnd : droppableEnd.Date.AddDays(1);

            var before = await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(connection, oldestRaw.Date, default, utcNow: now);
            Assert.True(before >= pastDropped && before < DateTime.MaxValue, $"with no drop between the reads the floor {before:O} must be past {pastDropped:O} and be a day, not the no-source-row answer");

            var after = await TimescaleSupport.ReadQueryStoreDailyRefreshFloorAsync(
                connection, oldestRaw.Date, default, utcNow: now, betweenChunkAndBucketReads: () => DropDroppableChunksAsync(connection, cutoff));
            Assert.Equal(0L, await ScalarAsync(connection, EligibleChunkCountSql(await Materialization(connection), cutoff)));
            Assert.True(after >= pastDropped && after < DateTime.MaxValue, $"a chunk dropped between the reads must leave the floor {after:O} past {pastDropped:O} and be a day, not the no-source-row answer");
        });
    }

    [Theory]
    [InlineData(TimescaleSupport.QueryStoreStatsIntervalDailyView)]
    [InlineData(TimescaleSupport.QueryStoreStatsCorrectedHourlyView)]
    public async Task TheIntervalDailyFloor_WhenRetentionDropsTheOldestChunkBetweenTheReads_IsPastTheDroppedDays(string view)
    {
        await RunAsync(async connection =>
        {
            var now = await FillEveryRollupAsync(connection);
            var oldestRaw = (DateTime)(await ScalarAsync(connection, $"SELECT min(collection_time) FROM collect.{Raw}"))!;

            var (cutoff, droppableEnd) = await AssertDroppableChunksPastTheOldestBucketAsync(connection, now);
            var pastDropped = droppableEnd == droppableEnd.Date ? droppableEnd : droppableEnd.Date.AddDays(1);
            var from = oldestRaw.Date.AddDays(-1);

            var before = await TimescaleSupport.ReadIntervalDailyRefreshFloorAsync(connection, view, from, default, utcNow: now);
            Assert.True(before >= pastDropped && before < DateTime.MaxValue, $"with no drop between the reads the floor {before:O} must be past {pastDropped:O} and be a day, not the no-source-row answer");

            var after = await TimescaleSupport.ReadIntervalDailyRefreshFloorAsync(
                connection, view, from, default, utcNow: now, betweenChunkAndBucketReads: () => DropDroppableChunksAsync(connection, cutoff));
            Assert.Equal(0L, await ScalarAsync(connection, EligibleChunkCountSql(await Materialization(connection), cutoff)));
            Assert.True(after >= pastDropped && after < DateTime.MaxValue, $"a chunk dropped between the reads must leave the floor {after:O} past {pastDropped:O} and be a day, not the no-source-row answer");
        });
    }

    private static Task<string> Materialization(NpgsqlConnection connection)
        => LegacyQueryStoreHourlyFreezeTests.MaterializationAsync(connection, IntervalHourly, default);

    private static string Stamp(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static string EligibleChunkCountSql(string materialization, DateTime cutoff) => $@"
SELECT count(*) FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = '{materialization}' AND c.range_end::timestamp <= '{Stamp(cutoff)}'::timestamp";

    /// <summary>The cutoff the floor's rule uses for <paramref name="now"/>, and the newest range end among the interval hourly's chunks
    /// at or below it. Asserts the data the test needs: more than a day sits between the oldest bucket and that chunk end, so a floor
    /// left on the oldest bucket is told apart from one raised past the chunk.</summary>
    private static async Task<(DateTime Cutoff, DateTime DroppableEnd)> AssertDroppableChunksPastTheOldestBucketAsync(NpgsqlConnection connection, DateTime now)
    {
        var cutoff = now - TimescaleSupport.IntervalRetentionSpan + TimescaleSupport.RetentionEligibleMargin;
        var materialization = await Materialization(connection);
        var end = (DateTime)(await ScalarAsync(connection, $@"
SELECT max(c.range_end::timestamp) FROM timescaledb_information.chunks AS c
WHERE format('%I.%I', c.hypertable_schema, c.hypertable_name) = '{materialization}' AND c.range_end::timestamp <= '{Stamp(cutoff)}'::timestamp"))!;
        var oldest = (DateTime)(await ScalarAsync(connection, $"SELECT min(bucket) FROM {materialization}"))!;
        Assert.True(end.Date > oldest.Date.AddDays(1), $"the droppable chunk ends {end:O} and must sit more than a day past the oldest bucket {oldest:O}");
        return (cutoff, end);
    }

    /// <summary>The retention job's drop, run by hand: every chunk of the interval hourly the floor's rule counts as droppable.</summary>
    private static Task DropDroppableChunksAsync(NpgsqlConnection connection, DateTime cutoff)
        => ExecuteAsync(connection, $"SELECT drop_chunks('collect.{IntervalHourly}', older_than => '{Stamp(cutoff)}'::timestamp)");

    private static async Task<DateTime> FillEveryRollupAsync(NpgsqlConnection connection, int rawDays = RawDays)
    {
        var now = LiveClock.AnchoredEndNotAfterNow();
        await using (var seed = new NpgsqlCommand($@"
INSERT INTO collect.{Raw}
    (collection_id, collection_time, server_id, server_name, database_name, module_name, query_hash,
     query_id, plan_id, execution_type_desc, replica_role,
     runtime_stats_interval_id, interval_start_time_utc, first_execution_time,
     execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us)
SELECT
    n, $1::timestamp - (n * INTERVAL '12 hours'), 1, 'SQL01', 'RefillDb', 'dbo.RefillProc', '0xABCD',
    7, 9, 'Regular', 'PRIMARY',
    100000 - n, $1::timestamp - (n * INTERVAL '12 hours'), $1::timestamp - (n * INTERVAL '12 hours'),
    10, 1000, 500, 900, 400
FROM generate_series(1, $2) AS n", connection) { CommandTimeout = SetupTimeoutSeconds })
        {
            seed.Parameters.AddWithValue(DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
            seed.Parameters.AddWithValue(rawDays * 2);
            await seed.ExecuteNonQueryAsync();
        }

        var chain = Chain();
        foreach (var view in RollupBackfill.Targets.Select(t => t.View).Where(chain.Contains).Reverse())
        {
            await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{view} CASCADE");
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
        for (var pass = 1; pass <= MaxPasses; pass++)
        {
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass, Plenty, Budget, default);
            Assert.Equal(0, summary.Failures);
            if (summary.MarkersLeft == 0)
            {
                return now;
            }
        }

        Assert.Fail("the first fill still had markers after every pass");
        return now;
    }

    private static HashSet<string> Chain()
    {
        var chain = new HashSet<string>(StringComparer.Ordinal) { TimescaleSupport.QueryStoreStatsIntervalHourlyView };
        foreach (var target in RollupBackfill.Targets)
        {
            var source = target.Source;
            for (var hop = 0; hop < TimescaleSupport.RollupViews.Length; hop++)
            {
                if (chain.Contains(source))
                {
                    chain.Add(target.View);
                    break;
                }

                var current = source;
                var parent = Array.FindIndex(TimescaleSupport.RollupViews, r => string.Equals(r.View, current, StringComparison.Ordinal));
                if (parent < 0)
                {
                    break;
                }

                source = TimescaleSupport.RollupViews[parent].Source;
            }
        }

        return chain;
    }

    private static async Task WriteMarkerAsync(NpgsqlConnection connection, QueryStoreDailyCopyMarker marker)
    {
        await using var copy = new NpgsqlCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (0, $1, $2, $3, now() AT TIME ZONE 'UTC') "
            + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value",
            connection);
        copy.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyOwner);
        copy.Parameters.AddWithValue(TimescaleSupport.QueryStoreDailyCopyKey);
        copy.Parameters.AddWithValue(marker.Serialize());
        await copy.ExecuteNonQueryAsync();
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = SetupTimeoutSeconds };
        var value = await command.ExecuteScalarAsync();
        return value is DBNull ? null : value;
    }

    private static async Task RunAsync(Func<NpgsqlConnection, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10830 refresh floor read order tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, default, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync();
            await PgMigrations.MigrateAsync(connection, default);

            var enabled = await TimescaleSupport.TryEnableAsync(connection, null, default);
            Assert.SkipWhen(!enabled, "The live #10830 refresh floor read order tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, default);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, default);
            await TimescaleSupport.EnsureMaterializationChunkIntervalAsync(connection, null, default);
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()");

            await body(connection);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }
}
