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
    /// <param name="OldestWaitMs">How long the longest-waiting backend in this group has waited. Null on granted rows.</param>
    public readonly record struct Row(
        string? DatabaseName,
        string? LockType,
        string? Mode,
        bool Granted,
        long? RelationOid,
        string? RelationName,
        long BackendCount,
        double? OldestWaitMs);

    /* pg_locks joined to pg_stat_activity for the wait clock, and to pg_database for the database NAME -
       which is resolvable cluster-wide, unlike the relation name.

       The relation join is deliberately LEFT and deliberately allowed to miss: see the type header. A row
       whose relation_name is NULL is either a non-relation lock (transactionid, virtualxid, advisory - which
       have no relation at all) or a relation in another database. relation_oid tells those apart, so both
       are honestly representable without inventing a name.

       pg_backend_pid() is excluded so the collector never reports its own AccessShareLocks on the catalogs
       it is reading - a self-marker, the same rule the statement collector applies.

       Wait time comes from pg_stat_activity.state_change rather than query_start: a backend waiting on a
       lock has been in its current STATE since it started waiting, whereas query_start also covers the work
       it did before hitting the lock. Reporting the latter would overstate every wait by however long the
       statement had already been running. */
    private const string QueryText = @"
SELECT
    d.datname::text                                       AS database_name,
    l.locktype::text                                      AS lock_type,
    l.mode::text                                          AS mode,
    l.granted                                             AS granted,
    l.relation::bigint                                    AS relation_oid,
    c.relname::text                                       AS relation_name,
    count(*)::bigint                                      AS backend_count,
    " + /* Granted rows have no wait to report, and MAX over an empty filtered set is NULL rather than 0 -
       which is the honest answer, since 0 would read as 'granted instantly'. */ @"
    max(CASE WHEN NOT l.granted
             THEN EXTRACT(EPOCH FROM (clock_timestamp() - a.state_change)) * 1000
        END)                                              AS oldest_wait_ms
FROM pg_catalog.pg_locks AS l
LEFT JOIN pg_catalog.pg_database AS d
  ON d.oid = l.database
LEFT JOIN pg_catalog.pg_class AS c
  ON c.oid = l.relation
LEFT JOIN pg_catalog.pg_stat_activity AS a
  ON a.pid = l.pid
WHERE l.pid <> pg_catalog.pg_backend_pid()
" + /* #7428: nor the service's OTHER connections. This collector's own pid is excluded above, but the service holds several
   connections to the target and runs collectors on them side by side, so whichever of them is mid-query holds granted
   AccessShareLocks on the catalogs it reads. On an idle target those were the only rows, held by one backend in nearly
   every capture, and read as a standing lock on the user's server. Same exclusion by application_name, and the same
   pinned literals, as the wait sampler. The tradeoff: a lock the service's own connection really does hold on the
   target (a remediation action in flight) is not shown here either. The service takes no lock it keeps on the user's
   objects, so this costs nothing the monitored workload can feel. The coalesce keeps a lock whose pg_stat_activity row is
   missing, which the LEFT JOIN yields as a NULL application_name. */ @"
AND   coalesce(a.application_name, '') NOT IN ('" + PgWaitSamplingCollector.ServiceApplicationName + "', '" + PgWaitSamplingCollector.ServiceRemediationApplicationName + @"')
GROUP BY d.datname, l.locktype, l.mode, l.granted, l.relation, c.relname
" + /* Ungranted first, then the biggest queues: the row that matters is always a queue, and a grid that opened
   with a hundred granted AccessShareLocks would bury it. */ @"
ORDER BY l.granted, count(*) DESC, l.mode";

    public override string Name => "pg_lock_stats";

    public override string TargetTable => "pg_lock_stats";

    /// <summary>
    /// Every PostgreSQL target. <c>pg_locks</c> is core with no version floor, and a standby's answer matters on its own: a lock that
    /// conflicts with WAL replay stalls recovery.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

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
