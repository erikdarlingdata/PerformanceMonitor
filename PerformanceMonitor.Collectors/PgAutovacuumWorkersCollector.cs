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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// The autovacuum workers running now and their progress (#12132), every minute. The hourly table sample cannot show a worker
/// stuck on one huge table.
/// <para>One row per worker, and one row with a NULL <c>pid</c> when none runs, so "idle" differs from "no sample". An
/// analyze-only worker has no progress row.</para>
/// <para>The relation comes from the worker's activity text, since <c>pg_class</c> answers only for the connected database.
/// Only the name and whether it says <c>to prevent wraparound</c> (a lock request cannot cancel it) are stored.</para>
/// <para>Without <c>pg_monitor</c> or <c>pg_read_all_stats</c> nothing is denied: other backends' <c>backend_type</c> is NULL,
/// a false zero. <c>readable</c> (from <c>pg_has_role</c>) makes the read answer <c>precondition</c>.</para>
/// <para>Needs PostgreSQL 10 (<c>backend_type</c>). The 17 tuple-byte columns replaced the old pair, so each is a typed NULL
/// on the other side, never zero. Standbys run no autovacuum and are skipped.</para>
/// </summary>
public sealed class PgAutovacuumWorkersCollector : PostgresCollectorDefinitionBase<PgAutovacuumWorkersCollector.Row>
{
    public static PgAutovacuumWorkersCollector Instance { get; } = new();

    private PgAutovacuumWorkersCollector()
    {
    }

    /// <param name="Pid">The worker's pid, NULL on the row of a sample with no worker.</param>
    /// <param name="Relation"><c>schema.table</c> from the activity text, NULL when not the autovacuum shape.</param>
    /// <param name="IsAnalyze">The worker only analyzes, so has no vacuum progress row.</param>
    /// <param name="Phase">The vacuum phase, <see cref="PgAutovacuumPhase.BrinSummarize"/> for a BRIN summarize work item, NULL for an analyze.</param>
    /// <param name="MaxDeadTuples">PostgreSQL 16 and earlier: dead tuples one index pass can hold. NULL from 17.</param>
    /// <param name="NumDeadTuples">PostgreSQL 16 and earlier: dead tuples collected so far. NULL from 17.</param>
    /// <param name="MaxDeadTupleBytes">PostgreSQL 17+: bytes one index pass can use. NULL before.</param>
    /// <param name="DeadTupleBytes">PostgreSQL 17+: bytes the dead tuples use so far. NULL before.</param>
    /// <param name="ToPreventWraparound">The activity text says <c>to prevent wraparound</c>.</param>
    /// <param name="WorkersRunning">Autovacuum workers in the sample, the same on every row.</param>
    /// <param name="MaxWorkers"><c>autovacuum_max_workers</c>.</param>
    /// <param name="AutovacuumOn">The <c>autovacuum</c> setting.</param>
    /// <param name="Readable">False when the login cannot see other backends' <c>backend_type</c>, so zero is not a measurement.</param>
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
    /* The block number may be missing, so an index name that ends in a space and digits then loses that ending (#13627). */
    internal static string RelationSql(string queryColumn) =>
        $@"CASE WHEN {queryColumn} LIKE 'autovacuum: BRIN summarize %'
         THEN regexp_replace(regexp_replace({queryColumn}, '^autovacuum: BRIN summarize ', ''), ' \d+$', '')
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
    CASE WHEN w.query LIKE 'autovacuum: BRIN summarize %' THEN '{PgAutovacuumPhase.BrinSummarize}'
         ELSE p.phase::text END                                                  AS phase,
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
