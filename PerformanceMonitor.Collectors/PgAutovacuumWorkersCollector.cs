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
/// The autovacuum workers running on a PostgreSQL server right now and how far each has got (#12132). Autovacuum starts a worker on a one-minute naptime and a
/// worker can stay on one huge table for hours while the rest of the schedule waits, which the hourly table sample (<c>pg_autovacuum_stats</c>) cannot show. One
/// server-level statement reads <c>pg_stat_activity</c> for the workers and <c>pg_stat_progress_vacuum</c> for their progress, every minute (the cadence of
/// <c>pg_session_states</c>, the other cheap activity read).
///
/// <para><b>One row per running worker, and one row when none runs.</b> Every row carries the sample's <c>workers_running</c> and <c>max_workers</c>
/// (<c>autovacuum_max_workers</c>), so a sample with no worker is stored as a single row with a NULL <c>pid</c> and the read can tell "autovacuum idle" from "no
/// sample". A worker that only analyzes has no progress row, so its phase and block counts are NULL and <c>is_analyze</c> is true.</para>
///
/// <para><b>The relation name comes from the worker's own activity text</b> (<c>autovacuum: VACUUM schema.table</c>), because <c>pg_class</c> answers only for the
/// connected database and a worker can be in any of them. <c>relid</c> is stored beside it. The text itself is not stored: only the relation name cut from it and
/// whether it says <c>to prevent wraparound</c>, the run that cannot be cancelled by a conflicting lock request.</para>
///
/// <para><b>Visibility.</b> Without <c>pg_monitor</c> (or <c>pg_read_all_stats</c>) PostgreSQL does not deny the read: <c>backend_type</c> comes back NULL for every
/// backend that is not the login's own, so a count would be a false zero. <c>readable</c> is stamped on every row off <c>pg_has_role</c> and the read answers
/// <c>precondition</c> naming the grant when it is false.</para>
///
/// <para><b>Versions.</b> <c>backend_type</c> is PostgreSQL 10 and later, so the collector does not run below it. PostgreSQL 17 replaced
/// <c>max_dead_tuples</c> and <c>num_dead_tuples</c> (a count) with <c>max_dead_tuple_bytes</c> and <c>dead_tuple_bytes</c> (bytes) in
/// <c>pg_stat_progress_vacuum</c>: each pair is a typed NULL on the other side of the change, never zero. A standby runs no autovacuum, so it is skipped.</para>
/// </summary>
public sealed class PgAutovacuumWorkersCollector : PostgresCollectorDefinitionBase<PgAutovacuumWorkersCollector.Row>
{
    public static PgAutovacuumWorkersCollector Instance { get; } = new();

    private PgAutovacuumWorkersCollector()
    {
    }

    /// <param name="Pid">The worker's backend pid, NULL on the one row of a sample with no worker.</param>
    /// <param name="Relation"><c>schema.table</c> cut from the worker's activity text, NULL when the text is not the autovacuum shape.</param>
    /// <param name="IsAnalyze">True when the worker only analyzes, which has no vacuum progress row.</param>
    /// <param name="MaxDeadTuples">PostgreSQL 16 and earlier: the dead tuples one index pass can hold. NULL from 17.</param>
    /// <param name="NumDeadTuples">PostgreSQL 16 and earlier: the dead tuples collected so far. NULL from 17.</param>
    /// <param name="MaxDeadTupleBytes">PostgreSQL 17 and later: the memory one index pass can use, in bytes. NULL before 17.</param>
    /// <param name="DeadTupleBytes">PostgreSQL 17 and later: the memory the dead tuples use so far, in bytes. NULL before 17.</param>
    /// <param name="ToPreventWraparound">True when the activity text says <c>to prevent wraparound</c>.</param>
    /// <param name="WorkersRunning">The count of autovacuum workers in the sample, the same on every row of it.</param>
    /// <param name="MaxWorkers"><c>autovacuum_max_workers</c>.</param>
    /// <param name="AutovacuumOn">The <c>autovacuum</c> setting.</param>
    /// <param name="Readable">False when the login cannot see other backends' <c>backend_type</c>, so a zero count is not a measurement.</param>
    public readonly record struct Row(
        int? Pid,
        string? Datname,
        long? Relid,
        string? Relation,
        bool? IsAnalyze,
        string? Phase,
        long? HeapBlksTotal,
        long? HeapBlksScanned,
        long? HeapBlksVacuumed,
        long? IndexVacuumCount,
        long? MaxDeadTuples,
        long? NumDeadTuples,
        long? MaxDeadTupleBytes,
        long? DeadTupleBytes,
        bool? ToPreventWraparound,
        DateTime? BackendStart,
        DateTime? XactStart,
        int? WorkersRunning,
        int? MaxWorkers,
        bool? AutovacuumOn,
        bool? Readable);

    /// <summary>The first major with <c>pg_stat_activity.backend_type</c>.</summary>
    internal const int BackendTypeMajorVersion = 10;

    /// <summary>The first major whose <c>pg_stat_progress_vacuum</c> counts dead tuples in bytes.</summary>
    internal const int DeadTupleBytesMajorVersion = 17;

    /// <summary>The statement for a current server (PostgreSQL 17 and later), for the live test that runs it against a real one.</summary>
    internal static readonly string QueryText = BuildQueryText(DeadTupleBytesMajorVersion);

    /// <summary>The SQL that cuts <c>schema.table</c> from an autovacuum worker's activity text held in <paramref name="queryColumn"/>, NULL for text that is not the autovacuum shape. A BRIN summarize work item (<c>autovacuum: BRIN summarize schema.index blkno</c>) yields <c>schema.index</c> (#12219).</summary>
    internal static string RelationSql(string queryColumn) =>
        $@"CASE WHEN {queryColumn} LIKE 'autovacuum: BRIN summarize %'
         THEN substring({queryColumn} from '^autovacuum: BRIN summarize (\S+)')
         WHEN {queryColumn} LIKE 'autovacuum: %'
         THEN regexp_replace(regexp_replace({queryColumn}, '^autovacuum: (VACUUM( ANALYZE)?|ANALYZE) ', ''), ' \(to prevent wraparound\)$', '')
    END";

    /// <summary>The SQL that is true when the activity text says the run is to prevent wraparound.</summary>
    internal static string WraparoundSql(string queryColumn) => $"({queryColumn} LIKE '%to prevent wraparound%')";

    /* The timestamps are converted with AT TIME ZONE 'UTC' for the reason PgDiskUsageCollector gives: a bare timestamptz reads as Kind=Utc, which the store's
       timestamp column refuses. The relation name drops the fixed prefix and the wraparound suffix of the text autovacuum.c writes ("autovacuum: VACUUM ANALYZE
       s.t (to prevent wraparound)"), so what is left is the name and the text is not kept. An unknown version (0) takes the current shape, as the other
       version-gated collectors treat it. The database comes from the activity row when the progress view has none: an analyze-only worker, or the ANALYZE
       half of a VACUUM ANALYZE, has no pg_stat_progress_vacuum row (#12132). */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        var bytes = postgresMajorVersion is 0 or >= DeadTupleBytesMajorVersion;
        var maxDead = bytes ? "NULL::bigint" : "p.max_dead_tuples::bigint";
        var numDead = bytes ? "NULL::bigint" : "p.num_dead_tuples::bigint";
        var maxDeadBytes = bytes ? "p.max_dead_tuple_bytes::bigint" : "NULL::bigint";
        var deadBytes = bytes ? "p.dead_tuple_bytes::bigint" : "NULL::bigint";

        return $@"
WITH s AS
(
    SELECT
        pg_catalog.pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')       AS readable,
        pg_catalog.current_setting('autovacuum_max_workers')::int                AS max_workers,
        (pg_catalog.current_setting('autovacuum') = 'on')                        AS autovacuum_on
),
w AS
(
    SELECT a.pid, a.datname, a.backend_start, a.xact_start, a.query
    FROM pg_catalog.pg_stat_activity AS a
    WHERE a.backend_type = 'autovacuum worker'
)
SELECT
    w.pid::int                                                                   AS pid,
    coalesce(p.datname, w.datname)::text                                         AS datname,
    p.relid::bigint                                                              AS relid,
    {RelationSql("w.query")}::text                                               AS relation,
    (w.query LIKE 'autovacuum: ANALYZE%')                                        AS is_analyze,
    p.phase::text                                                                AS phase,
    p.heap_blks_total::bigint                                                    AS heap_blks_total,
    p.heap_blks_scanned::bigint                                                  AS heap_blks_scanned,
    p.heap_blks_vacuumed::bigint                                                 AS heap_blks_vacuumed,
    p.index_vacuum_count::bigint                                                 AS index_vacuum_count,
    {maxDead}                                                                    AS max_dead_tuples,
    {numDead}                                                                    AS num_dead_tuples,
    {maxDeadBytes}                                                               AS max_dead_tuple_bytes,
    {deadBytes}                                                                  AS dead_tuple_bytes,
    {WraparoundSql("w.query")}                                                   AS to_prevent_wraparound,
    (w.backend_start AT TIME ZONE 'UTC')                                         AS backend_start,
    (w.xact_start AT TIME ZONE 'UTC')                                            AS xact_start,
    count(w.pid) OVER ()::int                                                    AS workers_running,
    s.max_workers                                                                AS max_workers,
    s.autovacuum_on                                                              AS autovacuum_on,
    s.readable                                                                   AS readable
FROM s
LEFT JOIN w ON s.readable
LEFT JOIN pg_catalog.pg_stat_progress_vacuum AS p ON p.pid = w.pid
ORDER BY w.xact_start NULLS LAST, w.pid";
    }

    public override string Name => "pg_autovacuum_workers";

    public override string TargetTable => "pg_autovacuum_workers";

    /// <summary>A plain table on every store: a few rows per server per minute, so a hypertable would add nothing.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets (#12132).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>PostgreSQL 10 and later (<c>backend_type</c>) on a primary: a standby runs no autovacuum, so a row there would read as an idle autovacuum. An unknown version (0) passes.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        !target.IsInRecovery && (target.PostgresMajorVersion == 0 || target.PostgresMajorVersion >= BackendTypeMajorVersion);

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("pid", CollectorColumnType.Integer),
        new CollectorColumn("datname", CollectorColumnType.Varchar),
        new CollectorColumn("relid", CollectorColumnType.BigInt),
        new CollectorColumn("relation", CollectorColumnType.Varchar),
        new CollectorColumn("is_analyze", CollectorColumnType.Boolean),
        new CollectorColumn("phase", CollectorColumnType.Varchar),
        new CollectorColumn("heap_blks_total", CollectorColumnType.BigInt),
        new CollectorColumn("heap_blks_scanned", CollectorColumnType.BigInt),
        new CollectorColumn("heap_blks_vacuumed", CollectorColumnType.BigInt),
        new CollectorColumn("index_vacuum_count", CollectorColumnType.BigInt),
        new CollectorColumn("max_dead_tuples", CollectorColumnType.BigInt),
        new CollectorColumn("num_dead_tuples", CollectorColumnType.BigInt),
        new CollectorColumn("max_dead_tuple_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("dead_tuple_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("to_prevent_wraparound", CollectorColumnType.Boolean),
        new CollectorColumn("backend_start", CollectorColumnType.Timestamp),
        new CollectorColumn("xact_start", CollectorColumnType.Timestamp),
        new CollectorColumn("workers_running", CollectorColumnType.Integer),
        new CollectorColumn("max_workers", CollectorColumnType.Integer),
        new CollectorColumn("autovacuum_on", CollectorColumnType.Boolean),
        new CollectorColumn("readable", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            int? I(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : reader.GetDateTime(i);

            rows.Add(new Row(
                I(0), S(1), L(2), S(3), B(4), S(5), L(6), L(7), L(8), L(9), L(10), L(11), L(12), L(13), B(14), T(15), T(16), I(17), I(18), B(19), B(20)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: each row is the worker's state at the sample, and the read compares samples. */
        writer
            .Value(row.Pid)
            .Value(row.Datname)
            .Value(row.Relid)
            .Value(row.Relation)
            .Value(row.IsAnalyze)
            .Value(row.Phase)
            .Value(row.HeapBlksTotal)
            .Value(row.HeapBlksScanned)
            .Value(row.HeapBlksVacuumed)
            .Value(row.IndexVacuumCount)
            .Value(row.MaxDeadTuples)
            .Value(row.NumDeadTuples)
            .Value(row.MaxDeadTupleBytes)
            .Value(row.DeadTupleBytes)
            .Value(row.ToPreventWraparound)
            .Value(row.BackendStart)
            .Value(row.XactStart)
            .Value(row.WorkersRunning)
            .Value(row.MaxWorkers)
            .Value(row.AutovacuumOn)
            .Value(row.Readable);
    }
}
