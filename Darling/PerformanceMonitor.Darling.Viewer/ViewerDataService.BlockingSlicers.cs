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
using PerformanceMonitor.Darling.Storage;
using Npgsql;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Blocking-tab time-range slicer bucket reads, Lite's <c>GetBlockingSlicerDataAsync</c> and <c>GetDeadlockSlicerDataAsync</c>
/// ported to Postgres. Both bucket into the shared <see cref="TimeSliceBucket"/>. Postgres <c>COUNT(*)</c> is <c>bigint</c> and
/// <c>SUM(...)/1000.0</c> is <c>numeric</c>, so the reads go through <c>Convert.ToInt64</c>/<c>Convert.ToDouble</c>. The blocking
/// read counts DMV snapshot rows only in a minute where their scope (<see cref="SnapshotSessionScope"/>) has no XE row (#13667, #14539), so nothing double-counts.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Blocking-event buckets for the slicer at the <see cref="SlicerBuckets"/> width ($6 minutes). $1 server_id, $2/$3 window (naive UTC),
    /// $4 database filter, $5 the <see cref="EventWindowFloor"/> for $2 (XE arm only). XE buckets on <c>event_time</c>, DMV on
    /// <c>collection_time</c>.
    /// <para>A parallel query waiting on itself is not blocking (#6645, #6705): both arms carry
    /// <see cref="PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql"/>, so the bars agree with <see cref="BlockingTrendSql"/>.
    /// The source is chosen for each minute and scope from the FILTERED XE arm, so a minute of only self-waits shows its DMV snapshots.
    /// The distinct counts run over the chosen rows of a whole bucket, for each scope, because session ids are unique only in a scope.
    /// A session counts once in each snapshot, with its wait once (<see cref="BlockingWaits.SnapshotSessionRowSql"/>), and every blocker counts.</para>
    /// </summary>
    public static readonly string BlockingSlicerSql = $"""
        WITH bpr AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS minute,
                date_bin(CAST($6 AS integer) * INTERVAL '1 minute', event_time, {TrendBucketSql.OriginSql}) AS bucket,
                {SnapshotSessionScope.OfRowUnqualified} AS session_scope,
                wait_time_ms, blocking_spid, blocked_spid, database_name
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $5
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
        ),
        report_minutes AS (
            SELECT DISTINCT minute, session_scope FROM bpr
        ),
        dmv AS (
            SELECT
                DATE_TRUNC('minute', collection_time) AS minute,
                date_bin(CAST($6 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}) AS bucket,
                {SnapshotSessionScope.OfRowUnqualified} AS session_scope,
                wait_time_ms, blocking_spid, blocked_spid, database_name,
                {BlockingWaits.SnapshotSessionRowSql("collection_time", SnapshotSessionScope.OfRowUnqualified)} AS session_row
            FROM v_dmv_blocking_snapshots
            WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            AND   {PerformanceMonitor.Common.BlockingWaits.NotSelfWaitSql}
        ),
        chosen AS (
            SELECT bucket, session_scope, wait_time_ms, blocking_spid, blocked_spid, database_name, 1 AS session_row, false AS from_snapshots FROM bpr
            UNION ALL
            SELECT bucket, session_scope, wait_time_ms, blocking_spid, blocked_spid, database_name, session_row, true AS from_snapshots FROM dmv
            WHERE NOT EXISTS (SELECT 1 FROM report_minutes AS r WHERE r.minute = dmv.minute AND r.session_scope = dmv.session_scope)
        ),
        scopes AS (
            SELECT
                bucket,
                COUNT(*) FILTER (WHERE session_row = 1) AS event_count,
                COALESCE(SUM(wait_time_ms) FILTER (WHERE session_row = 1), 0) / 1000.0 AS total_wait_sec,
                COUNT(DISTINCT blocking_spid) AS distinct_blockers,
                COUNT(DISTINCT blocked_spid) AS distinct_blocked,
                COUNT(DISTINCT database_name) AS distinct_databases,
                BOOL_OR(from_snapshots) AS from_snapshots
            FROM chosen
            GROUP BY bucket, session_scope
        )
        SELECT
            bucket,
            SUM(event_count) AS event_count,
            SUM(total_wait_sec) AS total_wait_sec,
            SUM(distinct_blockers) AS distinct_blockers,
            SUM(distinct_blocked) AS distinct_blocked,
            SUM(distinct_databases) AS distinct_databases,
            BOOL_OR(from_snapshots) AS from_snapshots
        FROM scopes
        GROUP BY bucket
        ORDER BY bucket
        """;

    public async Task<List<TimeSliceBucket>> GetBlockingSlicerDataAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var items = new List<TimeSliceBucket>();

        await using var command = _dataSource.CreateCommand(BlockingSlicerSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerBuckets.MinutesFor(startUtc, endUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            var eventCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = eventCount,
                TotalCpu = reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2)),
                TotalElapsed = reader.IsDBNull(3) ? 0 : Convert.ToDouble(reader.GetValue(3)),
                TotalReads = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                TotalLogicalReads = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                Value = eventCount,
                FromSnapshots = reader.GetBoolean(6),
            });
        }

        return items;
    }

    /// <summary>
    /// Deadlock-count buckets for the slicer, at the width <see cref="SlicerBuckets"/> picks for the window ($5 minutes).
    /// $1 server_id, $2 window start, $3 window end (naive UTC). Windows and buckets on <c>deadlock_time</c>.
    /// $4 is the <see cref="EventWindowFloor"/> for $2 (no upper bound).
    /// </summary>
    public const string DeadlockSlicerSql = $"""
        SELECT
            date_bin(CAST($5 AS integer) * INTERVAL '1 minute', deadlock_time, {TrendBucketSql.OriginSql}) AS bucket,
            COUNT(*) AS deadlock_count
        FROM v_deadlocks
        WHERE server_id = $1
        AND   deadlock_time > $2
        AND   deadlock_time <= $3
        AND   collection_time >= $4
        GROUP BY 1
        ORDER BY bucket
        """;

    public async Task<List<TimeSliceBucket>> GetDeadlockSlicerDataAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var items = new List<TimeSliceBucket>();

        await using var command = _dataSource.CreateCommand(DeadlockSlicerSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddBlockingParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(startUtc) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerBuckets.MinutesFor(startUtc, endUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            var count = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1));
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = count,
                Value = count,
            });
        }

        return items;
    }
}
