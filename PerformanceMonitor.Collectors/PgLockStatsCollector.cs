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
/// Lock state by mode, type and relation from <c>pg_locks</c> (#2544).
///
/// <para>Not covered by <see cref="PgBlockingCollector"/>: that reads <c>pg_blocking_pids()</c> and yields blocked/blocker pairs, never
/// <c>pg_locks</c>, so it cannot say what lock, in what mode, on which relation.</para>
///
/// <para>The mode is the remedy: a granted <c>AccessExclusiveLock</c> with <c>AccessShareLock</c> requests queued behind it is DDL
/// blocking every reader, while the same pair shape with <c>RowExclusiveLock</c> is ordinary write concurrency.</para>
///
/// <para>It also sees waiters the pairs view cannot: a lock waiting on a PREPARED TRANSACTION has no live backend for
/// <c>pg_blocking_pids()</c> to name.</para>
///
/// <para>Aggregated by <c>(database, locktype, mode, granted, relation)</c> so the row count follows contention, not concurrency.</para>
///
/// <para>Scope trap: <c>pg_locks</c> is cluster-wide while <c>pg_class</c> is per-database, so a lock on a relation in another database
/// resolves to an OID and no name. The row is kept with <c>relation_name</c> NULL and the database named: dropping it would hide real
/// contention, and naming it from the connected database's <c>pg_class</c> would name the wrong table (see #2543, #2545).</para>
///
/// <para>Readable by <c>pg_monitor</c> with no extra grant, cluster-wide so no per-database fan-out, and valid on a standby, where a
/// replay-blocking lock stalls recovery.</para>
/// </summary>
public sealed class PgLockStatsCollector : PostgresCollectorDefinitionBase<PgLockStatsCollector.Row>
{
    public static PgLockStatsCollector Instance { get; } = new();

    private PgLockStatsCollector()
    {
    }

    /// <param name="LockType">The lockable object class: <c>relation</c>, <c>transactionid</c>,
    /// <c>virtualxid</c>, <c>advisory</c>, <c>tuple</c> and friends.</param>
    /// <param name="Mode">The lock mode, which decides the remedy.</param>
    /// <param name="Granted">False means these backends are QUEUED.</param>
    /// <param name="RelationOid">Present for relation locks. Stored even when the name cannot be resolved, so a lock in another
    /// database is still identifiable.</param>
    /// <param name="RelationName">NULL when the relation lives in a database other than the connected one, which is not an absence
    /// of contention.</param>
    /// <param name="BackendCount">Distinct sessions holding or waiting for these locks; each prepared transaction counts as one.</param>
    /// <param name="OldestWaitMs">The longest current wait in this group. Null means not measured: a granted row, PostgreSQL 13 and
    /// earlier, or a wait that has only just begun.</param>
    public readonly record struct Row(
        string? DatabaseName,
        string? LockType,
        string? Mode,
        bool Granted,
        long? RelationOid,
        string? RelationName,
        long BackendCount,
        double? OldestWaitMs);

    /* pg_database gives the database NAME cluster-wide. The relation join is LEFT and allowed to miss (see the type header), and matches
       only the connected database or a shared relation, since OIDs repeat across databases (a TEMPLATE copy keeps them all). */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        /* #12639: pg_locks.waitstart (PostgreSQL 14) is the only record of when a lock wait began. It is NULL for a moment after the
           wait starts, and earlier versions have no such column: both are "not measured", never 0. Major 0 (not probed) reads as the newest. */
        var oldestWait = postgresMajorVersion is 0 or >= 14
            ? """
              max(CASE WHEN NOT l.granted
                           THEN EXTRACT(EPOCH FROM (clock_timestamp() - l.waitstart)) * 1000
                      END)
              """
            : "NULL::double precision";

        return @"
SELECT
    d.datname::text                                       AS database_name,
    l.locktype::text                                      AS lock_type,
    l.mode::text                                          AS mode,
    l.granted                                             AS granted,
    l.relation::bigint                                    AS relation_oid,
    c.relname::text                                       AS relation_name,
    " + /* Sessions, not locks. A prepared transaction has no pid and counts as one, by its virtualtransaction (-1/xid). */ @"
    count(DISTINCT coalesce(l.pid::text, l.virtualtransaction))::bigint AS backend_count,
    " + /* NULL on granted rows: 0 would read as 'granted instantly'. */ oldestWait + @" AS oldest_wait_ms
FROM pg_catalog.pg_locks AS l
LEFT JOIN pg_catalog.pg_database AS d
  ON d.oid = l.database
LEFT JOIN pg_catalog.pg_class AS c
  ON  c.oid = l.relation
  AND l.database IN (0, (SELECT cur.oid FROM pg_catalog.pg_database AS cur WHERE cur.datname = current_database()))
LEFT JOIN pg_catalog.pg_stat_activity AS a
  ON a.pid = l.pid
" + /* The collector's own catalog locks are left out. IS DISTINCT FROM keeps a prepared transaction's locks, whose pid is NULL. */ @"
WHERE l.pid IS DISTINCT FROM pg_catalog.pg_backend_pid()
" + /* #7428: nor the service's OTHER connections, which hold AccessShareLocks on the catalogs while their collectors run. The
   coalesce keeps a lock with no pg_stat_activity row. */ @"
AND   coalesce(a.application_name, '') NOT IN ('" + PgWaitSamplingCollector.ServiceApplicationName + "', '" + PgWaitSamplingCollector.ServiceRemediationApplicationName + @"')
GROUP BY d.datname, l.locktype, l.mode, l.granted, l.relation, c.relname
" + /* Ungranted first, then the biggest queues: the row that matters is always a queue. */ @"
ORDER BY l.granted, backend_count DESC, l.mode";
    }

    public override string Name => "pg_lock_stats";

    public override string TargetTable => "pg_lock_stats";

    /// <summary>
    /// Every PostgreSQL target. <c>pg_locks</c> is core with no version floor, and a standby's answer matters on its own: a lock that
    /// conflicts with WAL replay stalls recovery.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("lock_type", CollectorColumnType.Varchar),
        /* The single most important column here. AccessExclusiveLock ungranted is a DDL queue;
           RowExclusiveLock contention is ordinary write traffic. Same shape, opposite advice. */
        new CollectorColumn("mode", CollectorColumnType.Varchar),
        new CollectorColumn("granted", CollectorColumnType.Boolean),
        /* BIGINT rather than integer: OIDs are unsigned 32-bit, so one past 2^31 overflows a signed int and
           lands negative. Rare, and silently wrong when it happens. */
        new CollectorColumn("relation_oid", CollectorColumnType.BigInt),
        new CollectorColumn("relation_name", CollectorColumnType.Varchar),
        new CollectorColumn("backend_count", CollectorColumnType.BigInt),
        new CollectorColumn("oldest_wait_ms", CollectorColumnType.Double),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                LockType: reader.IsDBNull(1) ? null : reader.GetString(1),
                Mode: reader.IsDBNull(2) ? null : reader.GetString(2),
                /* An unreadable granted flag reads as NOT granted, so the row surfaces as a queue rather
                   than being quietly filed under "fine". Over-reporting contention is recoverable; hiding
                   it is the failure that matters. */
                Granted: !reader.IsDBNull(3) && reader.GetBoolean(3),
                RelationOid: reader.IsDBNull(4) ? null : reader.GetInt64(4),
                RelationName: reader.IsDBNull(5) ? null : reader.GetString(5),
                BackendCount: reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                OldestWaitMs: reader.IsDBNull(7) ? null : reader.GetDouble(7)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. This is a SAMPLE of instantaneous state, not a counter - the same shape as
           pg_blocking, and read the same way: the capture count is the denominator, so three ungranted rows
           means something different in 60 samples than in 4. */
        writer
            .Value(row.DatabaseName)
            .Value(row.LockType)
            .Value(row.Mode)
            .Value(row.Granted)
            .Value(row.RelationOid)
            .Value(row.RelationName)
            .Value(row.BackendCount)
            .Value(row.OldestWaitMs);
    }
}
