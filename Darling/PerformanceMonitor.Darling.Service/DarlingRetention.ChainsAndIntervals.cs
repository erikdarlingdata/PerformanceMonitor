/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingRetention
{
    /// <summary>
    /// The horizon of the object usage chain tables (#9349): the one resolved for <c>index_object_stats</c>, so the chain never
    /// keeps a day the raw table has dropped.
    /// </summary>
    internal static int ObjectUsageChainRetentionDays(Func<string, int>? retentionDaysFor)
    {
        var source = ObjectUsageChain.SourceCollector;
        var configured = retentionDaysFor?.Invoke(source)
            ?? (CollectorScheduleDefaults.All.TryGetValue(source, out var schedule) ? schedule.RetentionDays : 1);
        return EffectivePurgeRetentionDays(source, configured);
    }

    /// <summary>
    /// Purges <c>collect.object_usage_snapshots</c> and <c>collect.object_usage_deltas</c> at <see cref="ObjectUsageChainRetentionDays"/>
    /// (#9349): <c>drop_chunks</c> on a hypertable, the time-sliced DELETE otherwise or where the drop failed. Closed
    /// <c>collect.object_usage_runs</c> older than the horizon and the oldest raw chunk go in the same call, and so do the open
    /// runs of a pair with no raw row left.
    /// </summary>
    internal static async Task<(int TablesPurged, int RowsDeleted, int ChunksDropped, int TablesFailed)> PurgeObjectUsageChainAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, Func<string, int>? retentionDaysFor, DateTime utcNow, ILogger? logger,
        CancellationToken cancellationToken, RetentionWalPacer? walPacer = null)
    {
        var retentionDays = ObjectUsageChainRetentionDays(retentionDaysFor);
        var tablesPurged = 0;
        var rowsDeleted = 0;
        var chunksDropped = 0;
        var tablesFailed = 0;
        foreach (var bare in ObjectUsageChain.PerSnapshotTables)
        {
            var table = "collect." + bare;
            if (timescaleAvailable)
            {
                var (outcome, dropped) = await DropChunksOneAsync(postgres, table, retentionDays, logger, cancellationToken);
                if (outcome == DropChunksOutcome.Dropped)
                {
                    tablesPurged++;
                    chunksDropped += dropped;
                    continue;
                }

                if (outcome == DropChunksOutcome.GaveWay)
                {
                    continue;
                }

                /* drop_chunks failed (warned): the table is most likely still plain, so the DELETE below keeps its horizon. */
            }

            var deleted = await PurgeOneAsync(
                postgres, table, TimeSlicedDeleteSql(table, ObjectUsageChain.TimeColumn),
                utcNow.AddDays(-retentionDays), logger, cancellationToken, pacer: walPacer);
            if (deleted is null)
            {
                tablesFailed++;
            }
            else
            {
                tablesPurged++;
                rowsDeleted += deleted.Value;
            }
        }

        /* The runs table is plain: a run is not a per-snapshot row, so it has no chunk to drop. A closed run (last_time set) goes once its last
           snapshot is older than the horizon AND older than the oldest raw chunk still stored. The second bound is load-bearing: drop_chunks keeps
           a raw chunk until ALL of its range is past the horizon, so a chunk that straddles the horizon keeps raw rows past it, and the full fold
           still reads them. How far past depends on that chunk's own width, and a table narrowed from 24 h to 6 h keeps its older 24 h chunks, so
           no single interval gives the bound. The oldest surviving range_start does, whatever the interval history and whether or not the raw drop
           ran earlier in this pass: a closed run that ended before every surviving raw row covers none of them. A run purged earlier would leave
           those rows with no run, an answer with no fallback. The statement is sliced on last_time. */
        var horizon = utcNow.AddDays(-retentionDays);
        var oldestRawChunkStart = await ReadOldestRawChunkStartAsync(postgres, timescaleAvailable, logger, cancellationToken);
        var runsCutoff = oldestRawChunkStart is DateTime chunkStart ? (chunkStart < horizon ? chunkStart : horizon) : horizon - RunsFallbackMargin;
        var runsDeleted = await PurgeOneAsync(
            postgres, ObjectUsageChain.RunsTable, TimeSlicedDeleteSql(ObjectUsageChain.RunsTable, "last_time", "last_time IS NOT NULL"),
            runsCutoff, logger, cancellationToken, pacer: walPacer);
        if (runsDeleted is null)
        {
            tablesFailed++;
        }
        else
        {
            tablesPurged++;
            rowsDeleted += runsDeleted.Value;
        }

        /* A run still open (last_time NULL) means the index is present through the pair's newest snapshot, so it stays while the pair has
           raw rows. A pair collected no longer has none left once its raw chunks are dropped, and nothing closes its runs: they go here. */
        var deadPairRunsDeleted = await PurgeOneAsync(
            postgres, ObjectUsageChain.RunsTable, OpenRunsOfDeadPairsDeleteSql,
            utcNow.AddDays(-retentionDays), logger, cancellationToken, batchSize: SingleShotStatement, pacer: walPacer);
        if (deadPairRunsDeleted is null)
        {
            tablesFailed++;
        }
        else
        {
            /* Counted like the runs purge above: the pass takes every table the spent budget kept from starting back out of the count
               (TablesNotReached, one per paced statement), so a paced statement that is not counted here makes the count too low. */
            tablesPurged++;
            rowsDeleted += deadPairRunsDeleted.Value;
        }

        return (tablesPurged, rowsDeleted, chunksDropped, tablesFailed);
    }

    /// <summary>
    /// The open runs (<c>last_time</c> NULL) of every (server, database) pair with no <c>index_object_stats</c> row left (#9349).
    /// <c>$1</c> is the raw horizon: a run first seen after it belongs to a pair the horizon cannot have emptied.
    /// <c>LATERAL</c> with <c>LIMIT 1</c> because <c>NOT EXISTS</c> made the planner hash anti join every raw row.
    /// </summary>
    internal const string OpenRunsOfDeadPairsDeleteSql = @"
WITH open_pairs AS
(
    SELECT DISTINCT
        r.server_id,
        r.database_name
    FROM collect.object_usage_runs AS r
    WHERE r.last_time IS NULL
    AND   r.first_time < $1
),
dead_pairs AS
(
    SELECT
        p.server_id,
        p.database_name
    FROM open_pairs AS p
    LEFT JOIN LATERAL
    (
        SELECT
            1 AS present
        FROM collect.index_object_stats AS s
        WHERE s.server_id = p.server_id
        AND   s.database_name = p.database_name
        LIMIT 1
    ) AS probe
      ON true
    WHERE probe.present IS NULL
)
DELETE FROM collect.object_usage_runs AS r
USING dead_pairs AS d
WHERE r.last_time IS NULL
AND   r.server_id = d.server_id
AND   r.database_name = d.database_name";

    /// <summary>
    /// The <c>range_start</c> of the oldest chunk <c>collect.index_object_stats</c> has (#9349), as naive UTC. Null with no
    /// TimescaleDB, no chunk, or a failed read (warned): the caller then keeps closed runs <see cref="RunsFallbackMargin"/> past the raw horizon.
    /// </summary>
    internal static async Task<DateTime?> ReadOldestRawChunkStartAsync(
        NpgsqlDataSource postgres, bool timescaleAvailable, ILogger? logger, CancellationToken cancellationToken)
    {
        if (!timescaleAvailable)
        {
            return null;
        }

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            /* AT TIME ZONE 'UTC' collapses the catalog's timestamptz to the naive-UTC every stored timestamp follows. */
            using var command = new NpgsqlCommand(@"
SELECT
    min(c.range_start) AT TIME ZONE 'UTC'
FROM timescaledb_information.chunks AS c
WHERE c.hypertable_schema = 'collect'
AND   c.hypertable_name = $1", connection) { CommandTimeout = DeleteTimeoutSeconds };
            command.Parameters.AddWithValue(ObjectUsageChain.SourceCollector);
            return await command.ExecuteScalarAsync(cancellationToken) as DateTime?;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "Retention purge could not read the oldest chunk of {Table}; its object usage runs are kept {Days} days past the raw horizon instead.",
                ObjectUsageChain.SourceCollector, RunsFallbackMargin.TotalDays);
            return null;
        }
    }

    /// <summary>
    /// The ceiling on rows per statement for the plan dimension's purge (#2386, #4130). <see cref="NextPlanDimBatchCap"/> adapts the
    /// cap toward <see cref="PlanDimBatchTargetSeconds"/> between <see cref="PlanDimDeleteRowFloor"/> and this value. A fixed cap
    /// passed the 300 s command timeout on a store with TOAST-heavy <c>query_plan_dim</c>.
    /// </summary>
    internal const int PlanDimDeleteRowCap = 50_000;

    /// <summary>
    /// The ceiling on rows per statement for the two Query Store interval tables' purges (#5569), drained adaptively like the plan
    /// dimension (<see cref="NextPlanDimBatchCap"/>, between <see cref="PlanDimDeleteRowFloor"/> and this). Their rows have no TOAST.
    /// </summary>
    internal const int IntervalDeleteRowCap = PlanDimDeleteRowCap;

    /// <summary>What <see cref="PurgeIntervalTableAsync"/> adds to the sweep's tallies.</summary>
    internal readonly record struct IntervalPartitionPurge(int Purged, int RowsDeleted, int Failed);

    /// <summary>
    /// The plain DELETE on a table's DEFAULT partition (#5571): rows older than the cutoff. Normally 0 rows, because
    /// create-ahead keeps DEFAULT empty. Named by table, never the parent, so it never touches a daily partition.
    /// </summary>
    internal static string DefaultPartitionDeleteSql(QueryStoreIntervalPartitions.IntervalTable table) =>
        $"DELETE FROM {table.Default} WHERE first_execution_time < $1";

    /// <summary>
    /// The 24 h retention for one day-partitioned Query Store interval table (#5571), in three failure-isolated parts:
    /// <list type="number">
    /// <item><description><b>Drops.</b> <see cref="QueryStoreIntervalPartitions.DropExpiredAsync"/>: every whole expired day, and
    /// the legacy table once promotion is done and its bound S is at or below the cutoff.</description></item>
    /// <item><description><b>The legacy table's row-capped purge (#5569).</b> It names <c>X_legacy</c>, never the parent, because a
    /// <c>ctid</c> repeats across partitions. Skipped when the legacy table is gone or the drops take it whole.</description></item>
    /// <item><description><b>The DEFAULT partition</b>, a plain DELETE older than the cutoff.</description></item>
    /// </list>
    /// </summary>
    internal static async Task<IntervalPartitionPurge> PurgeIntervalTableAsync(
        NpgsqlDataSource postgres,
        QueryStoreIntervalPartitions.IntervalTable table,
        DateTime utcNow,
        ILogger? logger,
        RetentionWalPacer? pacer,
        CancellationToken cancellationToken)
    {
        var purged = 0;
        var rows = 0;
        var failed = 0;
        var cutoff = utcNow.AddDays(-table.HorizonDays);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await QueryStoreIntervalPartitions.DropExpiredAsync(
                connection, table, utcNow, logger ?? NullLogger.Instance, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            failed++;
            logger?.LogWarning(
                "Retention could not drop expired partitions of {Table}: {Failure}", table.Parent, DescribePurgeFailure(ex));
        }

        /* After the drops: a legacy table that was just dropped has nothing left to row-delete. */
        var legacyExists = await RelationExistsAsync(postgres, table.Legacy, logger, cancellationToken);
        if (legacyExists is null)
        {
            failed++;
        }
        else if (legacyExists.Value && !await LegacyDropsWholeAsync(postgres, table, logger, cancellationToken))
        {
            /* Not promoted (or no readable bound S): the legacy table holds live data and is never dropped, so its expired rows
               are row-purged by name. Once promoted with a bound S, DropExpiredAsync drops the whole table when S is at or
               before the cutoff, and row-deleting its expired rows until then is wasted WAL, index work and vacuum (the
               production store spent about 4 minutes a day on it). Every reader of these tables filters at its own analysis
               window, so an expired legacy row left until the drop is never read as a wrong answer. */
            var legacyDeleted = await PurgeOneAsync(
                postgres, table.Legacy,
                RowCappedDeleteSql(table.Legacy, "first_execution_time", IntervalDeleteRowCap),
                cutoff, logger, cancellationToken,
                batchSize: IntervalDeleteRowCap,
                adaptiveRowCapTimeColumn: "first_execution_time",
                pacer: pacer);
            if (legacyDeleted is not null)
            {
                purged++;
                rows += legacyDeleted.Value;
            }
            else if (await RelationExistsAsync(postgres, table.Legacy, logger, cancellationToken) != false)
            {
                /* A failed purge counts, unless the hourly step dropped the legacy table between the probe above and the
                   purge (#5571 review L3): its DELETE then fails with 42P01, and there is nothing left to purge. */
                failed++;
            }
        }

        var defaultExists = await RelationExistsAsync(postgres, table.Default, logger, cancellationToken);
        if (defaultExists is null)
        {
            failed++;
        }
        else if (defaultExists.Value)
        {
            var defaultDeleted = await PurgeOneAsync(
                postgres, table.Default, DefaultPartitionDeleteSql(table), cutoff, logger, cancellationToken,
                batchSize: SingleShotStatement,
                pacer: pacer);
            if (defaultDeleted is not null)
            {
                purged++;
                rows += defaultDeleted.Value;
            }
            else
            {
                failed++;
            }
        }

        return new IntervalPartitionPurge(purged, rows, failed);
    }

    /// <summary>
    /// True when the legacy table's rows are left for <see cref="QueryStoreIntervalPartitions.DropExpiredAsync"/> to drop whole:
    /// the parent is promoted and the legacy table carries a readable bound S. Anything else returns false, so the row purge runs.
    /// </summary>
    private static async Task<bool> LegacyDropsWholeAsync(
        NpgsqlDataSource postgres, QueryStoreIntervalPartitions.IntervalTable table, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            var state = await QueryStoreIntervalPartitions.ReadStateAsync(connection, table, cancellationToken);
            return state.Promoted && state.LegacyExists && state.LegacyUpper.HasValue;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Retention could not read the partition state of {Table}: {Failure}", table.Parent, DescribePurgeFailure(ex));
            return false;
        }
    }

    /// <summary>Whether a schema-qualified relation exists: true or false, or null (warned) when the probe itself failed.</summary>
    private static async Task<bool?> RelationExistsAsync(
        NpgsqlDataSource postgres, string qualifiedName, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.RetentionPurge, cancellationToken);
            await using var command = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", connection) { CommandTimeout = 30 };
            command.Parameters.AddWithValue(qualifiedName);
            return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning("Retention could not probe for {Table}: {Failure}", qualifiedName, DescribePurgeFailure(ex));
            return null;
        }
    }
}
