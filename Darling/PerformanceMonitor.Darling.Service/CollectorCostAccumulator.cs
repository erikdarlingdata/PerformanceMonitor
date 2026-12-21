/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The tool's own per-collector cost on the monitored servers (#2674), stored as a series so a collector that is a performance
/// hog on a target shows up without a log-scrape.
///
/// <para>Every collector run reports its cost as a <see cref="CollectorRunResult"/> (rows, sql_ms on the TARGET, storage_ms on
/// our store). This accumulates those in memory per (server, collector), and the worker flushes an HOURLY aggregate row to
/// <c>collect.collector_cost</c> (V105) on the store self-metrics sweep tick. <see cref="Bucket.MaxSqlMs"/> preserves the tail,
/// which an hourly average would hide.</para>
///
/// <para>sql_ms is a DURATION that includes waits, not pure CPU.</para>
///
/// <para>"On the target" is not true of every collector (#3192). On the ENUMERATED path the driver's SQL slice wraps the per-item
/// watermark refresh and the deferred plan/text fetches, which touch the STORE, and for <c>query_store</c> the store probe and
/// write are the majority of it. The series aggregates the blended figure in memory, so there is no phase split to subtract. The
/// number is left alone and named instead: <c>get_collector_cost</c> carries the caveat and <c>get_collection_log</c>'s
/// <c>sql_store_ms</c> carries the per-run attribution.</para>
///
/// <para>The four AWS-API collectors book their AWS calls as sql_ms (#9523): <c>pg_deadlocks</c>, <c>pg_log_events</c> and
/// <c>pg_plan_capture</c> on an RDS or Aurora target, and <c>pg_cpu_utilization</c>, fetch through the RDS log API and
/// Performance Insights. Their sql_ms is that fetch and their storage_ms is the store's own time
/// (<c>DarlingCollectorRunner.RdsRunPhases</c>).</para>
/// </summary>
public sealed class CollectorCostAccumulator
{
    /// <summary>Rows older than this are pruned by the flush's own bounded DELETE. Denser than
    /// store_metrics (per server+collector, not whole-store), so 90 days rather than 400 — ~40k rows/day on
    /// a 42-server fleet, ~3.6M at retention, which a btree-indexed plain table serves without ceremony.</summary>
    public const int RetentionDays = 90;

    public const int FlushTimeoutSeconds = 120;

    private sealed class Bucket
    {
        public long RunCount;
        public long TotalSqlMs;
        public long MaxSqlMs;
        public long TotalStorageMs;
        public long TotalRows;
    }

    private readonly ConcurrentDictionary<(int ServerId, string Collector), Bucket> _buckets = new();

    /// <summary>Record one collector run. Thread-safe: collectors run concurrently across servers.</summary>
    public void Record(int serverId, string collectorName, long rows, long sqlMs, long storageMs)
    {
        if (string.IsNullOrEmpty(collectorName))
        {
            return;
        }

        var bucket = _buckets.GetOrAdd((serverId, collectorName), static _ => new Bucket());

        /* Per-bucket lock rather than Interlocked on four fields: MaxSqlMs needs a compare-and-set that
           would otherwise race the sum, and a bucket is contended only by the handful of concurrent runs of
           the SAME collector on the SAME server, which is at most one. */
        lock (bucket)
        {
            bucket.RunCount++;
            bucket.TotalSqlMs += sqlMs;
            if (sqlMs > bucket.MaxSqlMs)
            {
                bucket.MaxSqlMs = sqlMs;
            }
            bucket.TotalStorageMs += storageMs;
            bucket.TotalRows += rows;
        }
    }

    /* One flush: drain the buckets and write an hourly aggregate row per (server, collector), then prune.
       database_name is NULL — a CollectorRunResult is already summed across a per-database collector's
       databases (DarlingCollectorRunner sums dbSqlMs), so the server+collector grain is the one the data
       actually has. Draining (TryRemove) resets the window, so an hour with no runs writes no row rather
       than a zero. */
    private const string InsertSql = @"
INSERT INTO collect.collector_cost
(
    metric_time, server_id, database_name, collector_name,
    run_count, total_sql_ms, max_sql_ms, total_storage_ms, total_rows
)
SELECT
    $1, u.server_id, NULL, u.collector_name,
    u.run_count, u.total_sql_ms, u.max_sql_ms, u.total_storage_ms, u.total_rows
FROM unnest($2::integer[], $3::text[], $4::integer[], $5::bigint[], $6::bigint[], $7::bigint[], $8::bigint[])
    AS u(server_id, collector_name, run_count, total_sql_ms, max_sql_ms, total_storage_ms, total_rows)";

    private const string RetentionDeleteSql = @"
DELETE FROM collect.collector_cost
WHERE metric_time < $1";

    /// <summary>True when at least one run has been recorded since the last drain (#7153). It only lets the stop-time flush skip
    /// opening a store connection on a quiet stop. It does not tell whether the store was reached: reads record Error outcomes
    /// while the store is down, and a stop before the store was reached never gets to the flush because the collection loop has
    /// already returned or been cancelled.</summary>
    internal bool HasSamples => !_buckets.IsEmpty;

    /// <summary>Drain the accumulated buckets — one aggregate per (server, collector) — and RESET the window
    /// (TryRemove), so the next hour starts clean and an hour with no runs writes nothing. Extracted so the
    /// aggregation is unit-testable without a store.</summary>
    internal IReadOnlyList<DrainedCost> Drain()
    {
        var keys = _buckets.Keys.ToArray();
        var rows = new List<DrainedCost>(keys.Length);

        foreach (var key in keys)
        {
            if (!_buckets.TryRemove(key, out var bucket))
            {
                continue;
            }

            lock (bucket)
            {
                rows.Add(new DrainedCost(
                    key.ServerId, key.Collector, bucket.RunCount, bucket.TotalSqlMs,
                    bucket.MaxSqlMs, bucket.TotalStorageMs, bucket.TotalRows));
            }
        }

        return rows;
    }

    /// <summary>Put a drained batch back after a failed or cancelled write (#7153), merged with whatever was recorded since the
    /// drain: runs, totals and rows add, the maximum takes the greater, as <see cref="Record"/> would have. Without it a stop that
    /// cancels the hourly write after <see cref="Drain"/> loses the hour, and the stop-time flush sees no samples.</summary>
    internal void Restore(IEnumerable<DrainedCost> rows)
    {
        foreach (var row in rows)
        {
            var bucket = _buckets.GetOrAdd((row.ServerId, row.CollectorName), static _ => new Bucket());
            lock (bucket)
            {
                bucket.RunCount += row.RunCount;
                bucket.TotalSqlMs += row.TotalSqlMs;
                bucket.MaxSqlMs = Math.Max(bucket.MaxSqlMs, row.MaxSqlMs);
                bucket.TotalStorageMs += row.TotalStorageMs;
                bucket.TotalRows += row.TotalRows;
            }
        }
    }

    internal sealed record DrainedCost(
        int ServerId, string CollectorName, long RunCount, long TotalSqlMs, long MaxSqlMs, long TotalStorageMs, long TotalRows);

    public async Task FlushAsync(NpgsqlConnection connection, DateTime metricTimeUtc, ILogger? logger, CancellationToken cancellationToken)
    {
        var drained = Drain();

        if (drained.Count > 0)
        {
            await using var insert = new NpgsqlCommand(InsertSql, connection) { CommandTimeout = FlushTimeoutSeconds };
            insert.Parameters.AddWithValue(metricTimeUtc);
            insert.Parameters.AddWithValue(drained.Select(d => d.ServerId).ToArray());
            insert.Parameters.AddWithValue(drained.Select(d => d.CollectorName).ToArray());
            insert.Parameters.AddWithValue(drained.Select(d => (int)Math.Min(d.RunCount, int.MaxValue)).ToArray());
            insert.Parameters.AddWithValue(drained.Select(d => d.TotalSqlMs).ToArray());
            insert.Parameters.AddWithValue(drained.Select(d => d.MaxSqlMs).ToArray());
            insert.Parameters.AddWithValue(drained.Select(d => d.TotalStorageMs).ToArray());
            insert.Parameters.AddWithValue(drained.Select(d => d.TotalRows).ToArray());
            try
            {
                await insert.ExecuteNonQueryAsync(cancellationToken);
            }
            catch
            {
                /* #7153: the drain took the samples out before this await, so a failed or cancelled write (the hourly sweep's
                   token is linked to the stop token) would lose them and the stop-time flush would see none. */
                Restore(drained);
                throw;
            }
        }

        await using var retention = new NpgsqlCommand(RetentionDeleteSql, connection) { CommandTimeout = FlushTimeoutSeconds };
        retention.Parameters.AddWithValue(metricTimeUtc.AddDays(-RetentionDays));
        await retention.ExecuteNonQueryAsync(cancellationToken);

        logger?.LogDebug("collector_cost flush wrote {Rows} server+collector rows", drained.Count);
    }
}
