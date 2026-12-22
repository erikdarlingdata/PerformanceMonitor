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
/// The index builds, ANALYZEs, CLUSTERs (and VACUUM FULLs), base backups and COPYs running on a PostgreSQL server right now and how far
/// each has got (#12756), from the <c>pg_stat_progress_*</c> views the major has. A sample with nothing running stores no row.
/// <para><c>done</c> and <c>total</c> are the current phase's figures, in <c>unit</c> (blocks, tuples or bytes). A phase with no counter
/// (a wait, a sort) has none, and a total of 0 is NULL so no percentage is computed from it. <c>current_locker_pid</c> is the session a
/// concurrent index build waits for. The relation name resolves only in the connection's database, else it is the oid.</para>
/// </summary>
public sealed class PgProgressCollector : PostgresCollectorDefinitionBase<PgProgressCollector.Row>
{
    public static PgProgressCollector Instance { get; } = new();

    private PgProgressCollector()
    {
    }

    public readonly record struct Row(
        int Pid,
        DateTime? BackendStart,
        DateTime? QueryStart,
        string? Datname,
        long? Relid,
        string? Relation,
        string Operation,
        string? Command,
        string? Phase,
        long? Done,
        long? Total,
        string? Unit,
        int? CurrentLockerPid);

    /// <summary>The first major with <c>pg_stat_progress_create_index</c> and <c>_cluster</c>.</summary>
    internal const int FirstMajorVersion = 12;

    /// <summary>The statement for a current server (PostgreSQL 14 and later), for the live test that runs it against a real one.</summary>
    internal static readonly string QueryText = BuildQueryText(14);

    /* An unknown version (0) takes every view, as the other version-gated collectors treat it. PostgreSQL 19 keeps
       pg_stat_progress_cluster as a compatibility view over pg_stat_progress_repack. */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        bool Has(int major) => postgresMajorVersion == 0 || postgresMajorVersion >= major;

        var arms = new List<string>
        {
            @"SELECT p.pid, p.datname::text AS datname, NULLIF(p.relid, 0::oid) AS relid, 'create_index'::text AS operation,
        p.command::text AS command, p.phase::text AS phase,
        (CASE k.unit WHEN 'tuples' THEN p.tuples_done WHEN 'blocks' THEN p.blocks_done END)::bigint AS done,
        (CASE k.unit WHEN 'tuples' THEN NULLIF(p.tuples_total, 0) WHEN 'blocks' THEN NULLIF(p.blocks_total, 0) END)::bigint AS total,
        k.unit, NULLIF(p.current_locker_pid, 0)::int AS current_locker_pid
    FROM pg_catalog.pg_stat_progress_create_index AS p
    CROSS JOIN LATERAL
    (
        SELECT (CASE WHEN p.phase LIKE '%loading tuples%' THEN 'tuples'
                     WHEN p.phase LIKE '%scanning%' THEN 'blocks'
                     WHEN p.phase = 'building index' AND p.blocks_total > 0 THEN 'blocks'
                     WHEN p.phase = 'building index' AND p.tuples_total > 0 THEN 'tuples'
                END)::text AS unit
    ) AS k",
            @"SELECT p.pid, p.datname::text, NULLIF(p.relid, 0::oid), 'cluster'::text, p.command::text, p.phase::text,
        (CASE p.phase WHEN 'seq scanning heap' THEN p.heap_blks_scanned
                      WHEN 'index scanning heap' THEN p.heap_tuples_scanned
                      WHEN 'writing new heap' THEN p.heap_tuples_written END)::bigint,
        (CASE p.phase WHEN 'seq scanning heap' THEN NULLIF(p.heap_blks_total, 0) END)::bigint,
        (CASE p.phase WHEN 'seq scanning heap' THEN 'blocks'
                      WHEN 'index scanning heap' THEN 'tuples'
                      WHEN 'writing new heap' THEN 'tuples' END)::text,
        NULL::int
    FROM pg_catalog.pg_stat_progress_cluster AS p",
        };

        if (Has(13))
        {
            arms.Add(@"SELECT p.pid, p.datname::text, NULLIF(p.relid, 0::oid), 'analyze'::text, 'ANALYZE'::text, p.phase::text,
        (CASE WHEN p.phase LIKE 'acquiring%' THEN p.sample_blks_scanned END)::bigint,
        (CASE WHEN p.phase LIKE 'acquiring%' THEN NULLIF(p.sample_blks_total, 0) END)::bigint,
        (CASE WHEN p.phase LIKE 'acquiring%' THEN 'blocks' END)::text,
        NULL::int
    FROM pg_catalog.pg_stat_progress_analyze AS p");
            arms.Add(@"SELECT p.pid, NULL::text, NULL::oid, 'basebackup'::text, 'BASE BACKUP'::text, p.phase::text,
        (CASE WHEN p.phase = 'streaming database files' THEN p.backup_streamed END)::bigint,
        (CASE WHEN p.phase = 'streaming database files' THEN NULLIF(p.backup_total, 0) END)::bigint,
        (CASE WHEN p.phase = 'streaming database files' THEN 'bytes' END)::text,
        NULL::int
    FROM pg_catalog.pg_stat_progress_basebackup AS p");
        }

        if (Has(14))
        {
            arms.Add(@"SELECT p.pid, p.datname::text, NULLIF(p.relid, 0::oid), 'copy'::text, p.command::text, NULL::text,
        p.bytes_processed::bigint, NULLIF(p.bytes_total, 0)::bigint, 'bytes'::text, NULL::int
    FROM pg_catalog.pg_stat_progress_copy AS p");
        }

        return $@"
SELECT
    o.pid::int,
    (a.backend_start AT TIME ZONE 'UTC') AS backend_start,
    (a.query_start AT TIME ZONE 'UTC') AS query_start,
    o.datname,
    o.relid::bigint AS relid,
    coalesce(n.nspname || '.' || c.relname, o.relid::text) AS relation,
    o.operation,
    o.command,
    o.phase,
    o.done,
    o.total,
    o.unit,
    o.current_locker_pid
FROM
(
    {string.Join("\n    UNION ALL\n    ", arms)}
) AS o
LEFT JOIN pg_catalog.pg_stat_activity AS a ON a.pid = o.pid
LEFT JOIN pg_catalog.pg_class AS c ON c.oid = o.relid AND o.datname = current_database()
LEFT JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
ORDER BY o.pid, o.operation";
    }

    public override string Name => "pg_progress";

    public override string TargetTable => "pg_progress";

    /// <summary>A plain table on every store: rows exist only while an operation runs.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite has no PostgreSQL targets.</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>PostgreSQL 12 and later, primary or standby (a base backup or a COPY TO can run on a standby). An unknown version (0) passes.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.PostgresMajorVersion == 0 || target.PostgresMajorVersion >= FirstMajorVersion;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("pid", CollectorColumnType.Integer),
        new CollectorColumn("backend_start", CollectorColumnType.Timestamp),
        new CollectorColumn("query_start", CollectorColumnType.Timestamp),
        new CollectorColumn("datname", CollectorColumnType.Varchar),
        new CollectorColumn("relid", CollectorColumnType.BigInt),
        new CollectorColumn("relation", CollectorColumnType.Varchar),
        new CollectorColumn("operation", CollectorColumnType.Varchar),
        new CollectorColumn("command", CollectorColumnType.Varchar),
        new CollectorColumn("phase", CollectorColumnType.Varchar),
        new CollectorColumn("done", CollectorColumnType.BigInt),
        new CollectorColumn("total", CollectorColumnType.BigInt),
        new CollectorColumn("unit", CollectorColumnType.Varchar),
        new CollectorColumn("current_locker_pid", CollectorColumnType.Integer),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            int? I(int i) => reader.IsDBNull(i) ? null : reader.GetInt32(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : reader.GetDateTime(i);

            rows.Add(new Row(reader.GetInt32(0), T(1), T(2), S(3), L(4), S(5), reader.GetString(6), S(7), S(8), L(9), L(10), S(11), I(12)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: each row is the operation's state at the sample, and the read compares samples. */
        writer
            .Value(row.Pid)
            .Value(row.BackendStart)
            .Value(row.QueryStart)
            .Value(row.Datname)
            .Value(row.Relid)
            .Value(row.Relation)
            .Value(row.Operation)
            .Value(row.Command)
            .Value(row.Phase)
            .Value(row.Done)
            .Value(row.Total)
            .Value(row.Unit)
            .Value(row.CurrentLockerPid);
    }
}
