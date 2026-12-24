/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The live half of #4211: reads every raw hypertable's ingest rate and interval, calls <see cref="RawChunkIntervalPlanner.Plan"/>,
/// applies each changing decision with <c>set_chunk_time_interval</c>, and records the rung history
/// (<c>collect.raw_chunk_interval_rung_history</c>, V144) that feeds <see cref="RawChunkIntervalPlanner.TableInput.IntervalLastChangedUtc"/>.
/// The caller supplies the budget: the RAM and <c>pg_settings</c> reads live in the Service project, which this one does not reference.
/// </summary>
public static class RawChunkIntervalReconciler
{
    /// <summary>Every raw hypertable's current interval, joined to its ingest rate and to when it last moved (the table behind
    /// <see cref="RungHistoryInsertSql"/>). A table with no compressed chunk drops out of the JOIN, matching the planner's "gets no
    /// decision" contract.
    /// <para>The rate is the compressed chunks' total <c>before_compression_total_bytes</c> (heap and index) over their total wall-clock span
    /// from <c>timescaledb_information.chunks</c>, joined on <c>(chunk_schema, chunk_name)</c>. <c>chunk_compression_stats()</c> has no time
    /// range, and the 2.29-only <c>hypertable_compression_stats</c> columns are absent on older TimescaleDB. Averaging over every recent
    /// chunk keeps one odd chunk from swinging the rate.</para></summary>
    internal const string TableInputsSql = @"
WITH intervals AS (
    SELECT
        d.hypertable_name,
        (EXTRACT(EPOCH FROM d.time_interval) / 3600.0)::integer AS current_interval_hours
    FROM timescaledb_information.dimensions d
    WHERE d.hypertable_schema = 'collect' AND d.dimension_type = 'Time'
),
rates AS (
    SELECT
        h.hypertable_name,
        SUM(ccs.before_compression_total_bytes)::double precision
            / (SUM(EXTRACT(EPOCH FROM (c.range_end - c.range_start))) / 3600.0) AS ingest_bytes_per_hour
    FROM timescaledb_information.hypertables h
    JOIN LATERAL chunk_compression_stats(format('%I.%I', h.hypertable_schema, h.hypertable_name)::regclass) ccs
      ON ccs.before_compression_total_bytes IS NOT NULL
    JOIN timescaledb_information.chunks c
      ON  c.hypertable_schema = h.hypertable_schema
      AND c.hypertable_name   = h.hypertable_name
      AND c.chunk_schema      = ccs.chunk_schema
      AND c.chunk_name        = ccs.chunk_name
    WHERE h.hypertable_schema = 'collect'
    GROUP BY h.hypertable_name
    HAVING SUM(EXTRACT(EPOCH FROM (c.range_end - c.range_start))) > 0
),
last_changed AS (
    SELECT table_name, MAX(changed_at) AS last_changed_at
    FROM collect.raw_chunk_interval_rung_history
    GROUP BY table_name
)
SELECT
    i.hypertable_name,
    r.ingest_bytes_per_hour,
    i.current_interval_hours,
    lc.last_changed_at,
    h.num_chunks
FROM intervals i
JOIN rates r ON r.hypertable_name = i.hypertable_name
JOIN timescaledb_information.hypertables h
  ON h.hypertable_schema = 'collect' AND h.hypertable_name = i.hypertable_name
LEFT JOIN last_changed lc ON lc.table_name = i.hypertable_name
ORDER BY i.hypertable_name";

    /// <summary><c>set_chunk_time_interval</c> affects chunks created AFTER the call only (measured, see
    /// <see cref="TimescaleSupport.SetMaterializationChunkIntervalSql"/>) — existing chunks keep their range.
    /// $1 the bare table name (from the catalog read above, never user input), $2 the target hours.</summary>
    internal const string SetChunkTimeIntervalSql =
        "SELECT set_chunk_time_interval(format('%I.%I', 'collect', $1)::regclass, make_interval(hours => $2))";

    /// <summary>One rung-change row (#4211 ruling decision 4): table, when, from and to hours, the planner's reason text and the inputs.
    /// <c>store_total_bytes</c> is the open-chunk total at the start of the run, the figure every decision in the run used.</summary>
    internal const string RungHistoryInsertSql = @"
INSERT INTO collect.raw_chunk_interval_rung_history
    (changed_at, table_name, from_interval_hours, to_interval_hours, reason, ingest_bytes_per_hour, budget_bytes, store_total_bytes)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";

    /// <summary>One row per reconcile run — whether or not it changed anything — carrying
    /// <c>pg_stat_wal.wal_bytes</c> (#4211 ruling decision 8, review finding L4: stage 1 records WAL volume so a
    /// later stage can correlate WAL growth against interval moves). <c>pg_stat_wal</c> has exactly one row.</summary>
    internal const string ReconcileRunInsertSql = @"
INSERT INTO collect.raw_chunk_interval_reconcile_runs (run_at, wal_bytes)
SELECT $1, wal_bytes FROM pg_stat_wal";

    /// <summary>
    /// Runs one reconcile pass: reads every raw hypertable's rate, interval and last-moved stamp, plans, applies each changing decision, and
    /// records the rung history and the WAL-bytes run row. Returns the number of tables changed. A failure on one table throws out (no
    /// per-table catch): its transaction rolls back, earlier tables stay applied, and the rest wait for the next daily pass. The daily tick
    /// catches and logs it at Error.
    /// </summary>
    public static async Task<int> ReconcileAsync(
        NpgsqlConnection connection,
        double budgetBytes,
        DateTime asOfUtc,
        ILogger? logger,
        CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        /* Naive UTC by the product-wide cross-store contract (StoreSelfMetrics.SweepAsync's own comment). */
        var stamp = DateTime.SpecifyKind(asOfUtc, DateTimeKind.Unspecified);

        var tables = new List<RawChunkIntervalPlanner.TableInput>();
        await using (var read = new NpgsqlCommand(TableInputsSql, connection) { CommandTimeout = 60 })
        await using (var reader = await read.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                tables.Add(new RawChunkIntervalPlanner.TableInput(
                    TableName: reader.GetString(0),
                    IngestBytesPerHour: reader.GetDouble(1),
                    CurrentIntervalHours: reader.GetInt32(2),
                    IntervalLastChangedUtc: reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc),
                    NumChunks: reader.GetInt64(4)));
            }
        }

        /* The pre-run store-wide open-chunk total every decision below is made against — see
           RungHistoryInsertSql's remarks for why this is read once, not per row. */
        var storeTotalBytes = 0.0;
        foreach (var table in tables)
        {
            storeTotalBytes += table.IngestBytesPerHour * table.CurrentIntervalHours;
        }

        var decisions = RawChunkIntervalPlanner.Plan(tables, budgetBytes, asOfUtc);

        var changed = 0;
        foreach (var decision in decisions)
        {
            if (!decision.Changes)
            {
                var heldIngestBytesPerHour = 0.0;
                foreach (var table in tables)
                {
                    if (string.Equals(table.TableName, decision.TableName, StringComparison.Ordinal))
                    {
                        heldIngestBytesPerHour = table.IngestBytesPerHour;
                        break;
                    }
                }

                logger?.LogInformation(
                    "raw chunk interval: {Table} held at {Hours}h ({Reason}); ingest {IngestBytesPerHour:N0} B/h, budget {Budget:N0} B, store total {StoreTotal:N0} B",
                    decision.TableName, decision.CurrentIntervalHours, decision.Reason,
                    heldIngestBytesPerHour, budgetBytes, storeTotalBytes);
                continue;
            }

            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

            await using (var apply = new NpgsqlCommand(SetChunkTimeIntervalSql, connection, transaction) { CommandTimeout = 60 })
            {
                apply.Parameters.AddWithValue(decision.TableName);
                apply.Parameters.AddWithValue(decision.TargetIntervalHours);
                await apply.ExecuteNonQueryAsync(cancellationToken);
            }

            var ingestBytesPerHour = 0.0;
            foreach (var table in tables)
            {
                if (string.Equals(table.TableName, decision.TableName, StringComparison.Ordinal))
                {
                    ingestBytesPerHour = table.IngestBytesPerHour;
                    break;
                }
            }

            await using (var history = new NpgsqlCommand(RungHistoryInsertSql, connection, transaction) { CommandTimeout = 60 })
            {
                history.Parameters.AddWithValue(stamp);
                history.Parameters.AddWithValue(decision.TableName);
                history.Parameters.AddWithValue(decision.CurrentIntervalHours);
                history.Parameters.AddWithValue(decision.TargetIntervalHours);
                history.Parameters.AddWithValue(decision.Reason);
                history.Parameters.AddWithValue(ingestBytesPerHour);
                history.Parameters.AddWithValue(budgetBytes);
                history.Parameters.AddWithValue(storeTotalBytes);
                await history.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);

            changed++;
            logger?.LogInformation(
                "raw chunk interval: {Table} {From}h -> {To}h ({Reason}); ingest {IngestBytesPerHour:N0} B/h, budget {Budget:N0} B, store total {StoreTotal:N0} B",
                decision.TableName, decision.CurrentIntervalHours, decision.TargetIntervalHours, decision.Reason,
                ingestBytesPerHour, budgetBytes, storeTotalBytes);
        }

        await using (var run = new NpgsqlCommand(ReconcileRunInsertSql, connection) { CommandTimeout = 60 })
        {
            run.Parameters.AddWithValue(stamp);
            await run.ExecuteNonQueryAsync(cancellationToken);
        }

        var budgetRatio = budgetBytes > 0 ? storeTotalBytes / budgetBytes : 0.0;
        logger?.LogInformation(
            "raw chunk interval reconcile: {Tables} table(s) evaluated, {Changed} moved, store total {StoreTotal:N0} B, budget {Budget:N0} B ({Ratio:N2}x budget)",
            tables.Count, changed, storeTotalBytes, budgetBytes, budgetRatio);

        return changed;
    }
}
