/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// PostgreSQL logical replication, the SUBSCRIBER side (#12101). <see cref="PgReplicationSlotsCollector"/> and
/// <see cref="PgReplicationStatsCollector"/> watch the publisher and cannot see a subscriber whose apply worker died, whose
/// subscription was disabled after a conflict, or whose apply keeps failing, which is when the publisher's slot starts
/// holding WAL without bound. One row per subscription per run.
///
/// <para><c>pg_stat_subscription</c> holds one row for the apply worker (a NULL <c>pid</c> when none runs) and one per
/// table-sync worker (non-NULL <c>relid</c>). From 16 a parallel apply worker has a <c>leader_pid</c> and is not the main
/// row either. The row is the apply worker's, with sync workers counted beside it. A NULL <c>apply_pid</c> means the
/// subscription is enabled and nothing is applying.</para>
///
/// <para><c>lag_seconds</c> is <c>now() - latest_end_time</c> in the same statement, so a skewed monitoring host does not
/// move it. A healthy idle subscription keeps it fresh with keepalives.</para>
///
/// <para>Error counts are cumulative since <c>stats_reset</c> and differenced at read time, as in
/// <see cref="PgDatabaseStatsCollector"/>. They exist from PostgreSQL 15 (<c>pg_stat_subscription_stats</c>) and are typed
/// NULL below it.</para>
///
/// <para><c>pg_subscription.subconninfo</c> holds the publisher's connection string with its password and is never
/// selected. Every role can read the columns named here, so no grant is needed. <c>pg_subscription.oid</c> is one of them
/// only from PostgreSQL 14, so below it the worker rows are matched by subscription name (#12642).</para>
/// </summary>
public sealed class PgSubscriptionStatsCollector : PostgresCollectorDefinitionBase<PgSubscriptionStatsCollector.Row>
{
    public static PgSubscriptionStatsCollector Instance { get; } = new();

    private PgSubscriptionStatsCollector()
    {
    }

    /// <param name="ApplyPid">NULL when the subscription has no running apply worker.</param>
    /// <param name="SyncWorkerCount">Table-sync workers running now: nonzero while the initial copy of a table is under way.</param>
    /// <param name="LagSeconds">Seconds since the publisher last reported an end position, NULL when it never has.</param>
    /// <param name="ApplyErrorCount">Cumulative since <paramref name="StatsReset"/>, NULL below PostgreSQL 15.</param>
    public readonly record struct Row(
        string? SubscriptionName,
        string? DatabaseName,
        bool? Enabled,
        long? ApplyPid,
        int? SyncWorkerCount,
        string? ReceivedLsn,
        string? LatestEndLsn,
        DateTime? LastMsgReceiptTime,
        DateTime? LatestEndTime,
        double? LagSeconds,
        long? ApplyErrorCount,
        long? SyncErrorCount,
        DateTime? StatsReset,
        long? SyncSeqErrorCount);

    /* leader_pid arrived in 16 with parallel apply, and pg_stat_subscription_stats in 15. Below those majors each is
       gated out as a typed NULL or an absent predicate, so the one statement runs on 10 and later (PgCollectorsOnOldTargetsLiveTests
       runs it on 10, 13, 14, 16, 17, 18 and 19). pg_stat_subscription_stats and its three columns are 15 and later. The apply worker is
       the row with no relid (not a sync worker) and no leader (not a parallel apply worker). A subscription with no
       worker still has that row, with a NULL pid. subconninfo is never named.

       #12642: below 14 pg_monitor is refused pg_subscription.oid, so the worker rows are matched by name. A name is
       unique per database only, so a name used twice is matched by the running worker's database, and a subscription
       with no worker keeps its own row with a NULL pid. From 17 the apply worker is asked for by worker_type: 19's
       sequence synchronization worker also has no relid and no leader.

       #12280: PostgreSQL 19 split sync_error_count into sync_table_error_count (errors during the initial table copy, the
       old column's meaning) and sync_seq_error_count (the new sequence synchronization worker), so 19 has no sync_error_count
       and the statement failed with 42703 on every cycle. The stored sync_error_count column keeps its meaning by reading
       sync_table_error_count on 19 and later.

       #12284: the sequence worker's count is stored in its own column, sync_seq_error_count (V389), read from 19 and later and
       a typed NULL below it, so a blank means the server has no sequence worker, never zero errors. It is the last column. */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        var applyOnly = postgresMajorVersion >= 17 ? "a.worker_type = 'apply'"
            : postgresMajorVersion >= 16 ? "a.relid IS NULL AND a.leader_pid IS NULL"
            : "a.relid IS NULL";
        var syncErrorColumn = postgresMajorVersion >= 19 ? "sync_table_error_count" : "sync_error_count";
        var syncSeqErrors = postgresMajorVersion >= 19 ? "e.sync_seq_error_count::bigint" : "NULL::bigint";
        var errors = postgresMajorVersion >= 15
            ? $"e.apply_error_count::bigint AS apply_error_count, e.{syncErrorColumn}::bigint AS sync_error_count, (e.stats_reset AT TIME ZONE 'UTC') AS stats_reset, {syncSeqErrors} AS sync_seq_error_count"
            : "NULL::bigint AS apply_error_count, NULL::bigint AS sync_error_count, NULL::timestamp AS stats_reset, NULL::bigint AS sync_seq_error_count";
        var errorsJoin = postgresMajorVersion >= 15
            ? "LEFT JOIN pg_catalog.pg_stat_subscription_stats AS e ON e.subid = s.oid"
            : string.Empty;

        string WorkerOf(string alias) => postgresMajorVersion >= 14
            ? $"{alias}.subid = s.oid"
            : $@"{alias}.subname = s.subname
     AND ((SELECT count(*) FROM pg_catalog.pg_subscription AS n WHERE n.subname = s.subname) = 1
          OR EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity AS w WHERE w.pid = {alias}.pid AND w.datid = s.subdbid))";

        return $@"
SELECT
    s.subname::text                                                  AS subscription_name,
    d.datname::text                                                  AS database_name,
    s.subenabled                                                     AS enabled,
    a.pid::bigint                                                    AS apply_pid,
    (SELECT count(*)::int
     FROM pg_catalog.pg_stat_subscription AS x
     WHERE {WorkerOf("x")} AND x.relid IS NOT NULL AND x.pid IS NOT NULL) AS sync_worker_count,
    a.received_lsn::text                                             AS received_lsn,
    a.latest_end_lsn::text                                           AS latest_end_lsn,
    (a.last_msg_receipt_time AT TIME ZONE 'UTC')                     AS last_msg_receipt_time,
    (a.latest_end_time AT TIME ZONE 'UTC')                           AS latest_end_time,
    EXTRACT(EPOCH FROM (pg_catalog.now() - a.latest_end_time))::float8 AS lag_seconds,
    {errors}
FROM pg_catalog.pg_subscription AS s
LEFT JOIN pg_catalog.pg_database AS d
  ON d.oid = s.subdbid
LEFT JOIN pg_catalog.pg_stat_subscription AS a
  ON {WorkerOf("a")} AND {applyOnly}
{errorsJoin}
ORDER BY s.subname";
    }

    public override string Name => "pg_subscription_stats";

    public override string TargetTable => "pg_subscription_stats";

    /// <summary>A plain table on every store: a row per subscription per five minutes is small.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite does not collect it (#12101).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>
    /// A writer only (#12101). A physical standby or an Aurora reader replicates <c>pg_subscription</c> from the writer with
    /// <c>subenabled</c> true while it runs no apply worker, so <c>PG_SUBSCRIPTION_STALLED</c> would fire on a healthy
    /// cluster. The writer is the server whose workers these rows describe.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsInRecovery;

    public override CollectorQuery BuildQuery(CollectorContext context)
        => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("subscription_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("enabled", CollectorColumnType.Boolean),
        new CollectorColumn("apply_pid", CollectorColumnType.BigInt),
        new CollectorColumn("sync_worker_count", CollectorColumnType.Integer),
        new CollectorColumn("received_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("latest_end_lsn", CollectorColumnType.Varchar),
        new CollectorColumn("last_msg_receipt_time", CollectorColumnType.Timestamp),
        new CollectorColumn("latest_end_time", CollectorColumnType.Timestamp),
        new CollectorColumn("lag_seconds", CollectorColumnType.Double),
        new CollectorColumn("apply_error_count", CollectorColumnType.BigInt),
        new CollectorColumn("sync_error_count", CollectorColumnType.BigInt),
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
        new CollectorColumn("sync_seq_error_count", CollectorColumnType.BigInt),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                SubscriptionName: reader.IsDBNull(0) ? null : reader.GetString(0),
                DatabaseName: reader.IsDBNull(1) ? null : reader.GetString(1),
                Enabled: reader.IsDBNull(2) ? null : reader.GetBoolean(2),
                ApplyPid: reader.IsDBNull(3) ? null : reader.GetInt64(3),
                SyncWorkerCount: reader.IsDBNull(4) ? null : reader.GetInt32(4),
                ReceivedLsn: reader.IsDBNull(5) ? null : reader.GetString(5),
                LatestEndLsn: reader.IsDBNull(6) ? null : reader.GetString(6),
                LastMsgReceiptTime: reader.IsDBNull(7) ? null : reader.GetDateTime(7),
                LatestEndTime: reader.IsDBNull(8) ? null : reader.GetDateTime(8),
                LagSeconds: reader.IsDBNull(9) ? null : reader.GetDouble(9),
                ApplyErrorCount: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                SyncErrorCount: reader.IsDBNull(11) ? null : reader.GetInt64(11),
                StatsReset: reader.IsDBNull(12) ? null : reader.GetDateTime(12),
                SyncSeqErrorCount: reader.IsDBNull(13) ? null : reader.GetInt64(13)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas in the collector: the error counters are stored cumulative with stats_reset and differenced by the read. */
        writer
            .Value(row.SubscriptionName)
            .Value(row.DatabaseName)
            .Value(row.Enabled)
            .Value(row.ApplyPid)
            .Value(row.SyncWorkerCount)
            .Value(row.ReceivedLsn)
            .Value(row.LatestEndLsn)
            .Value(row.LastMsgReceiptTime)
            .Value(row.LatestEndTime)
            .Value(row.LagSeconds)
            .Value(row.ApplyErrorCount)
            .Value(row.SyncErrorCount)
            .Value(row.StatsReset)
            .Value(row.SyncSeqErrorCount);
    }
}
