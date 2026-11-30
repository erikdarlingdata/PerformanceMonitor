/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10086: 400 days of hourly sweeps on a migrated and tuned store, written the way the service writes them (one sweep at a time, all of its
/// rows together), for the store kind's daily reads.
/// </summary>
internal static class StoreMetricsKindDaysSeed
{
    internal const int SeededDays = 400;

    /// <summary>
    /// The store kind has two names. <c>legacy</c> has rows only in the oldest 60 days, with its estimate flag NULL (rows from before the
    /// column existed). <c>darling</c> has one row an hour: per day the exact row is at hour 3, except every fourth day, where it is the
    /// day's last hour, and every ninth day (counted back from today), which has no exact row, so its point is its newest estimate. Two days in every
    /// fifty have no row at all. Every column varies by hour, so a probe that picks another row of the day returns different values.
    /// The rows are inserted in time order, so each sweep's rows share heap pages, as the hourly sweep's do.
    /// </summary>
    private static readonly string SeedSql = $@"
INSERT INTO collect.store_metrics
    (metric_time, object_name, object_kind, total_bytes, compressed_before_bytes, compressed_after_bytes, chunk_count, row_count,
     enabled_server_count, last_run_duration_ms, schedule_interval_ms, total_runs, total_failures, toast_bytes, toast_live_bytes, size_estimated)
SELECT
    t,
    o.name,
    o.kind,
    1000000::bigint * o.n + (extract(epoch FROM t)::bigint / 3600) * 4096,
    CASE WHEN o.kind = '{StoreSelfMetrics.HypertableObjectKind}' THEN 5000000000 + extract(epoch FROM t)::bigint / 3600 END,
    CASE WHEN o.kind = '{StoreSelfMetrics.HypertableObjectKind}' THEN 500000000 + extract(epoch FROM t)::bigint / 3600 END,
    extract(hour FROM t)::int,
    extract(epoch FROM t)::bigint / 3600,
    CASE WHEN o.kind = '{StoreSelfMetrics.StoreObjectKind}' THEN 3 + (extract(epoch FROM t)::bigint / 86400)::int % 5 END,
    CASE WHEN o.kind = '{StoreSelfMetrics.BackgroundJobObjectKind}' THEN 1500 + extract(hour FROM t)::int END,
    CASE WHEN o.kind = '{StoreSelfMetrics.BackgroundJobObjectKind}' THEN 3600000 END,
    CASE WHEN o.kind = '{StoreSelfMetrics.BackgroundJobObjectKind}' THEN extract(epoch FROM t)::bigint / 3600 END,
    CASE WHEN o.kind = '{StoreSelfMetrics.BackgroundJobObjectKind}' THEN extract(hour FROM t)::int END,
    NULL,
    NULL,
    CASE
        WHEN o.kind = '{StoreSelfMetrics.BackgroundJobObjectKind}' THEN NULL
        WHEN o.name = 'legacy' THEN NULL
        WHEN (date_trunc('day', $1::timestamp)::date - t::date) % 9 = 0 THEN TRUE
        WHEN extract(hour FROM t) = CASE WHEN (date_trunc('day', $1::timestamp)::date - t::date) % 4 = 0 THEN 23 ELSE 3 END THEN FALSE
        ELSE TRUE
    END
FROM generate_series(date_trunc('hour', $1::timestamp) - interval '{SeededDays} days', date_trunc('hour', $1::timestamp), interval '1 hour') AS t
CROSS JOIN
(
    SELECT '{StoreSelfMetrics.StoreObjectKind}' AS kind, 'darling' AS name, 1 AS n
    UNION ALL SELECT '{StoreSelfMetrics.StoreObjectKind}', 'legacy', 2
    UNION ALL SELECT '{StoreSelfMetrics.HypertableObjectKind}', 'ht_' || g, g FROM generate_series(1, 5) AS g
    UNION ALL SELECT '{StoreSelfMetrics.BackgroundJobObjectKind}', 'job_' || g, g FROM generate_series(1, 20) AS g
) AS o
WHERE (date_trunc('day', $1::timestamp)::date - t::date) % 50 NOT IN (10, 11)
AND   (o.name <> 'legacy' OR date_trunc('day', $1::timestamp)::date - t::date > {SeededDays - 60})
ORDER BY t, o.kind, o.name";

    /// <summary>
    /// The store seeded with rows on every hour up to the hour of <paramref name="now"/>, the instant a test then reads against.
    /// Autovacuum is off on the table, so no autovacuum or autoanalyze runs on the seeded rows while a test reads them: a pass
    /// over the heap reads every heap block, and the heap block counters of a test that counts a read's pages include it. The
    /// statistics the planner reads are the seed's own ANALYZE.
    /// </summary>
    internal static async Task<NpgsqlDataSource> SeededStoreAsync(string connectionString, DateTime now, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTableTuning.ApplyAsync(connection, logger: null, ct);

        await using (var quiet = new NpgsqlCommand("ALTER TABLE collect.store_metrics SET (autovacuum_enabled = false)", connection))
        {
            await quiet.ExecuteNonQueryAsync(ct);
        }

        await using var seed = new NpgsqlCommand(SeedSql, connection)
        {
            CommandTimeout = 600,
        };
        seed.Parameters.AddWithValue(now);
        await seed.ExecuteNonQueryAsync(ct);

        await using var analyze = new NpgsqlCommand("ANALYZE collect.store_metrics", connection);
        await analyze.ExecuteNonQueryAsync(ct);
        return NpgsqlDataSource.Create(connectionString);
    }
}

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10086: the store kind's 400 day read touches about a heap page a day and scans the partial index over the rows that are not estimates,
/// where the whole-window kind statements touched a heap page for each hourly row. The counts are the statistics collector's own for the
/// store's heap and for the index, over one call of <see cref="DarlingStoreMetricsReader.GetDailyForKindAsync"/>.
/// </summary>
public sealed class StoreMetricsDailyForKindPagesLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The per-day probes touch a few heap blocks a day for each of the two statements, and the whole-window kind statements touch one for each hourly row (several times the probes' count on the seed). The bar sits between the two.</summary>
    private const long HeapBlockBar = 5000;

    /// <summary>
    /// The statistics collector's counts for the store's heap and for the partial index, and the number of times the heap has been
    /// vacuumed and analyzed by hand and by autovacuum. A vacuum or analyze reports its own count straight into the shared statistics
    /// when it ends, so the maintenance counts are exact at the read, where the block counters wait for a backend to report.
    /// </summary>
    private readonly record struct Reading(long Heap, long? PartialScans, long Vacuums, long Autovacuums, long Analyzes, long Autoanalyzes)
    {
        public string Maintenance =>
            $"vacuum_count {Vacuums:N0}, autovacuum_count {Autovacuums:N0}, analyze_count {Analyzes:N0}, autoanalyze_count {Autoanalyzes:N0}";

        public bool SameMaintenanceAs(Reading other) =>
            Vacuums == other.Vacuums && Autovacuums == other.Autovacuums && Analyzes == other.Analyzes && Autoanalyzes == other.Autoanalyzes;
    }

    private static async Task<Reading> CountersAsync(NpgsqlDataSource dataSource, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(
            "SELECT COALESCE((SELECT heap_blks_hit + heap_blks_read FROM pg_statio_user_tables WHERE schemaname = 'collect' AND relname = 'store_metrics'), 0), "
            + "(SELECT idx_scan FROM pg_stat_user_indexes WHERE schemaname = 'collect' AND indexrelname = 'idx_store_metrics_not_estimated_kind_name_time'), "
            + "COALESCE((SELECT vacuum_count FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname = 'store_metrics'), 0), "
            + "COALESCE((SELECT autovacuum_count FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname = 'store_metrics'), 0), "
            + "COALESCE((SELECT analyze_count FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname = 'store_metrics'), 0), "
            + "COALESCE((SELECT autoanalyze_count FROM pg_stat_user_tables WHERE schemaname = 'collect' AND relname = 'store_metrics'), 0)");
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return new Reading(
            reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5));
    }

    /// <summary>
    /// A backend adds its counts to the shared statistics when it goes idle (at most once a second, and up to ten seconds later) and always
    /// when it exits. Every connection of the test's data source is unpooled, so each closes after its command and the counts are final
    /// once the backend has exited. This polls until the heap figure is past <paramref name="above"/> and the same on two reads in a row.
    /// </summary>
    private static async Task<Reading> SettledAsync(NpgsqlDataSource dataSource, long above, CancellationToken ct)
    {
        Reading last = default;
        var lastHeap = -1L;
        for (var attempt = 0; attempt < 60; attempt++)
        {
            var now = await CountersAsync(dataSource, ct);
            if (now.Heap > above && now.Heap == lastHeap)
            {
                return now;
            }

            last = now;
            lastHeap = now.Heap;
            await Task.Delay(1200, ct);
        }

        return last;
    }

    [Fact]
    public async Task TheStoreKindDailyRead_TouchesFewHeapPages_AndScansThePartialIndex_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 pages test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var unpooled = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Pooling = false }.ConnectionString;
        var now = LiveClock.Now();
        await using var dataSource = await StoreMetricsKindDaysSeed.SeededStoreAsync(unpooled, now, ct);

        var before = await SettledAsync(dataSource, -1, ct);
        var points = await DarlingStoreMetricsReader.GetDailyForKindAsync(
            dataSource, now.AddDays(-StoreMetricsKindDaysSeed.SeededDays), StoreSelfMetrics.StoreObjectKind, ct);
        var after = await SettledAsync(dataSource, before.Heap, ct);

        Assert.True(points.Count > StoreMetricsKindDaysSeed.SeededDays - 40, $"the read returned {points.Count} points");

        /* A vacuum or an analyze reads the whole heap through the same counters, so the delta below means the read's own pages only
           while none ran between the two reads. The seed turns autovacuum off for the table, so a count that moved names a manual one. */
        Assert.True(after.SameMaintenanceAs(before),
            $"collect.store_metrics was vacuumed or analyzed between the two counter reads, and that pass's heap blocks are in the counter delta ({before.Maintenance} before, {after.Maintenance} after)");
        var touched = after.Heap - before.Heap;
        Assert.True(touched > 0 && touched < HeapBlockBar,
            $"the store kind's 400 day read touched {touched:N0} heap blocks of collect.store_metrics (counter {before.Heap:N0} before, {after.Heap:N0} after) with {before.Maintenance} before and {after.Maintenance} after, and the bar is under {HeapBlockBar:N0}");
        Assert.True(after.PartialScans is not null, "idx_store_metrics_not_estimated_kind_name_time does not exist");
        Assert.True(after.PartialScans > before.PartialScans, $"idx_store_metrics_not_estimated_kind_name_time was scanned {after.PartialScans - before.PartialScans} times by the read");
    }
}
