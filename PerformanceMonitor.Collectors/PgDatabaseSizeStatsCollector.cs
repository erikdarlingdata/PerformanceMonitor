/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-database size for a PostgreSQL target, hourly (#3691). The series the object-growth question needs and
/// the engine has no source for.
///
/// <para>A series because every size question is a rate (growth, time to fill the volume, when growth
/// started). The SQL Server twin is <c>database_size_stats</c>.</para>
///
/// <para>One read of the shared <c>pg_database</c> catalog covers every database, so there is no per-database
/// fan-out (the <see cref="PgWraparoundStatsCollector"/> shape). Templates are collected, with
/// <c>is_template</c> stored, so a consumer can tell absence from zero. Aurora reports the database's size, not
/// the shared volume's.</para>
///
/// <para>A database this role may not size is NULL, never 0. <c>pg_database_size()</c> raises without
/// <c>CONNECT</c> or <c>pg_read_all_stats</c>, and one raise fails the whole read. The query tests both first
/// (<c>has_database_privilege</c> and <c>pg_has_role ... 'USAGE'</c>, as <c>dbsize.c</c> does) and sizes only
/// databases that pass, so a vendor-owned database lands as <c>size_bytes NULL</c>.</para>
///
/// <para><c>total_bytes</c> is the instance total on every row, so the instance series needs no GROUP BY. It is
/// NULL when any database's size is, because a partial sum would trend the vendor database's growth as the
/// others shrinking.</para>
///
/// <para>Hourly with 365-day retention: size moves in checkpoint- and autovacuum-sized steps, and the question
/// is year-over-year growth.</para>
///
/// <para>Named <c>pg_database_size_stats</c> because <c>pg_database_size</c> is the PostgreSQL function, and a
/// table of that name would confuse text searches and the viewer coverage ratchet's substring scan.</para>
/// </summary>
public sealed class PgDatabaseSizeStatsCollector : PostgresCollectorDefinitionBase<PgDatabaseSizeStatsCollector.Row>
{
    public static PgDatabaseSizeStatsCollector Instance { get; } = new();

    private PgDatabaseSizeStatsCollector()
    {
    }

    /// <param name="DatabaseName">The database's name, <c>pg_database.datname</c>.</param>
    /// <param name="SizeBytes"><c>pg_database_size(oid)</c> in bytes, or NULL where this role lacks both
    /// <c>CONNECT</c> and <c>pg_read_all_stats</c>. Not measured, never 0.</param>
    /// <param name="TotalBytes">The instance total in bytes, the same on every row of one collection. NULL when
    /// any <see cref="SizeBytes"/> is NULL. Filled by <see cref="ReadAsync"/>, not by the query.</param>
    /// <param name="IsTemplate"><c>pg_database.datistemplate</c>, so a consumer can set templates aside.</param>
    /// <param name="AllowsConnections"><c>pg_database.datallowconn</c>, stored for the same reason as in
    /// <see cref="PgWraparoundStatsCollector"/>.</param>
    public readonly record struct Row(
        string DatabaseName,
        long? SizeBytes,
        long? TotalBytes,
        bool IsTemplate,
        bool AllowsConnections);

    /* Reads pg_database, a SHARED catalog: one connection sees every database, so no per-database fan-out.

       CASE evaluates lazily in PostgreSQL, so pg_database_size() is only ever called on a database the two
       privilege tests admit — has_database_privilege(oid, 'CONNECT') and pg_has_role(current_user,
       'pg_read_all_stats', 'USAGE') are the two checks dbsize.c makes (aclcheck CONNECT, then
       has_privs_of_role(pg_read_all_stats)), and 'USAGE' rather than 'MEMBER' because has_privs_of_role is
       the privileges-without-SET-ROLE test. A database that fails both lands as NULL rather than raising.

       No total here: a window SUM over the admitted databases would be a partial sum where any size is
       NULL, and the collector's ReadAsync is where "NULL if any is NULL" is decided, once. */
    private const string QueryText = @"
SELECT
    d.datname                                                       AS database_name,
    CASE
        WHEN has_database_privilege(d.oid, 'CONNECT')
          OR pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')
        THEN pg_database_size(d.oid)
        ELSE NULL
    END                                                             AS size_bytes,
    d.datistemplate                                                 AS is_template,
    d.datallowconn                                                  AS allows_connections
FROM pg_database AS d
ORDER BY d.datname";

    public override string Name => "pg_database_size_stats";

    public override string TargetTable => "pg_database_size_stats";

    /// <summary>Core catalog only — every PostgreSQL target, Aurora or not, like
    /// <see cref="PgWraparoundStatsCollector"/>.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        /* BYTES, bigint, both of them — the one naming contract a later join against the store's own
           collect.store_metrics (total_bytes) or the SQL Server side's size columns depends on. Never MB or
           GiB: a unit in the column name is a unit a reader has to know, and two readers will know two. */
        new CollectorColumn("size_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("total_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("is_template", CollectorColumnType.Boolean),
        new CollectorColumn("allows_connections", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.GetString(0),
                SizeBytes: reader.IsDBNull(1) ? null : reader.GetInt64(1),
                TotalBytes: null,
                IsTemplate: !reader.IsDBNull(2) && reader.GetBoolean(2),
                AllowsConnections: !reader.IsDBNull(3) && reader.GetBoolean(3)));
        }

        return WithInstanceTotal(rows);
    }

    /// <summary>
    /// Stamps the instance total onto every row: the sum of every <see cref="Row.SizeBytes"/> when all are
    /// measured, NULL on every row when any is not. Public so the Darling rung test can drive the real writer
    /// with rows this rule shaped.
    /// </summary>
    public static List<Row> WithInstanceTotal(List<Row> rows)
    {
        long? total = 0;

        foreach (var row in rows)
        {
            if (row.SizeBytes is null)
            {
                total = null;
                break;
            }

            total += row.SizeBytes.Value;
        }

        for (var i = 0; i < rows.Count; i++)
        {
            rows[i] = rows[i] with { TotalBytes = total };
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Size is a LEVEL; the growth rate is a difference over the stored series, which is what
           the series is for. Both byte columns are written as they are — null stays null, per the type
           header: 0 would be an empty database, and nobody measured one. */
        writer
            .Value(row.DatabaseName)
            .Value(row.SizeBytes)
            .Value(row.TotalBytes)
            .Value(row.IsTemplate)
            .Value(row.AllowsConnections);
    }
}
