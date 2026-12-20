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
/// The relations that hold each database's wraparound floor (#12133). <c>pg_wraparound_stats</c> says how old a database's oldest unfrozen id is and not which table
/// holds it, so the DBA starts a wraparound incident blind. This collector reads <c>pg_class</c> in each database and keeps the 20 relations with the oldest
/// <c>age(relfrozenxid)</c> and the 20 with the oldest <c>mxid_age(relminmxid)</c> (a relation in both is kept once, so each counter's holder is always stored): tables (<c>r</c>), TOAST relations (<c>t</c>, with the table that owns them) and materialized views (<c>m</c>).
///
/// <para><b>Temporary tables are flagged.</b> The orphaned temp table of a crashed session is a classic cause, and autovacuum cannot vacuum another backend's temporary
/// table, so <c>is_temp</c> (<c>relpersistence = 't'</c>, which covers the TOAST relation of a temp table too) tells the reader the fix is to drop it, not to vacuum it.</para>
///
/// <para>Per-database, because the catalogs describe the connected database only. <c>pg_class</c> is readable by every role, and <c>mxid_age</c> exists from 9.5, so
/// the read works on every supported major. A standby reports the primary's frozen ids, aged against what it has replayed, so it applies there too.</para>
/// </summary>
public sealed class PgWraparoundTablesCollector : PostgresCollectorDefinitionBase<PgWraparoundTablesCollector.Row>
{
    public static PgWraparoundTablesCollector Instance { get; } = new();

    /// <summary>The most relations kept per database for EACH counter: a database keeps up to twice this many, the union of the two top lists.</summary>
    public const int PerDatabaseLimit = 20;

    private PgWraparoundTablesCollector()
    {
    }

    /// <param name="DatabaseName">The database the relation lives in. The collector runs once per database.</param>
    /// <param name="RelKind"><c>r</c> table, <c>t</c> TOAST relation or <c>m</c> materialized view.</param>
    /// <param name="OwnerSchema">For a TOAST relation, the schema of the table it belongs to. NULL for the other kinds.</param>
    /// <param name="OwnerTable">For a TOAST relation, the table it belongs to. NULL for the other kinds.</param>
    /// <param name="XidAge"><c>age(relfrozenxid)</c>.</param>
    /// <param name="MultixidAge"><c>mxid_age(relminmxid)</c>.</param>
    /// <param name="IsTemp">Whether the relation is in a <c>pg_temp_N</c> or <c>pg_toast_temp_N</c> schema.</param>
    public readonly record struct Row(
        string? DatabaseName,
        string? SchemaName,
        string? RelationName,
        string? RelKind,
        string? OwnerSchema,
        string? OwnerTable,
        long? XidAge,
        long? MultixidAge,
        long? RelPages,
        bool? IsTemp);

    /* A TOAST relation is found from its owner by pg_class.reltoastrelid. The two counters each stop writes and each has its own governing setting
       (autovacuum_freeze_max_age, autovacuum_multixact_freeze_max_age), so a ranking by the older of the two raw ages cannot say which relation holds which
       counter: when MultiXact ages dominate, the XID holder drops out of the kept rows, and an XID alert then names the wrong table. The query keeps the union of the
       top 20 by xid_age and the top 20 by multixid_age (a relation in both is kept once), so each counter's holder is always stored. The final order is the older of the two
       ages, which only sorts the rows kept. The tie-break names the relation so the kept rows are stable between runs. Partitioned tables, views, indexes and foreign
       tables carry no frozen id and are not read. */
    internal static readonly string QueryText = @"
WITH rel AS (
    SELECT
        current_database()::text                                                AS database_name,
        n.nspname::text                                                         AS schema_name,
        c.relname::text                                                         AS relation_name,
        c.relkind::text                                                         AS relkind,
        tn.nspname::text                                                        AS owner_schema,
        o.relname::text                                                         AS owner_table,
        pg_catalog.age(c.relfrozenxid)::bigint                                  AS xid_age,
        pg_catalog.mxid_age(c.relminmxid)::bigint                               AS multixid_age,
        c.relpages::bigint                                                      AS relpages,
        (c.relpersistence = 't')                                                AS is_temp
    FROM pg_catalog.pg_class AS c
    JOIN pg_catalog.pg_namespace AS n
      ON n.oid = c.relnamespace
    LEFT JOIN pg_catalog.pg_class AS o
      ON  c.relkind = 't'
      AND o.reltoastrelid = c.oid
    LEFT JOIN pg_catalog.pg_namespace AS tn
      ON tn.oid = o.relnamespace
    WHERE c.relkind IN ('r', 't', 'm')
),
ranked AS (
    SELECT rel.*,
           row_number() OVER (ORDER BY xid_age DESC NULLS LAST, schema_name, relation_name)      AS xid_rank,
           row_number() OVER (ORDER BY multixid_age DESC NULLS LAST, schema_name, relation_name) AS multixid_rank
    FROM rel
)
SELECT database_name, schema_name, relation_name, relkind, owner_schema, owner_table,
       xid_age, multixid_age, relpages, is_temp
FROM ranked
WHERE xid_rank <= 20
OR    multixid_rank <= 20
ORDER BY greatest(xid_age, multixid_age) DESC,
         schema_name,
         relation_name";

    public override string Name => "pg_wraparound_tables";

    public override string TargetTable => "pg_wraparound_tables";

    /// <summary>A plain table on every store: 20 rows per database per hour is small, and a hypertable would move the refresh grid for no gain.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite does not collect it (#12133).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target: <c>pg_class</c> is readable by every role.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>Per-database: the catalogs describe the connected database only.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("relation_name", CollectorColumnType.Varchar),
        new CollectorColumn("relkind", CollectorColumnType.Varchar),
        new CollectorColumn("owner_schema", CollectorColumnType.Varchar),
        new CollectorColumn("owner_table", CollectorColumnType.Varchar),
        new CollectorColumn("xid_age", CollectorColumnType.BigInt),
        new CollectorColumn("multixid_age", CollectorColumnType.BigInt),
        new CollectorColumn("relpages", CollectorColumnType.BigInt),
        new CollectorColumn("is_temp", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? null : reader.GetString(1),
                RelationName: reader.IsDBNull(2) ? null : reader.GetString(2),
                RelKind: reader.IsDBNull(3) ? null : reader.GetString(3),
                OwnerSchema: reader.IsDBNull(4) ? null : reader.GetString(4),
                OwnerTable: reader.IsDBNull(5) ? null : reader.GetString(5),
                XidAge: reader.IsDBNull(6) ? null : reader.GetInt64(6),
                MultixidAge: reader.IsDBNull(7) ? null : reader.GetInt64(7),
                RelPages: reader.IsDBNull(8) ? null : reader.GetInt64(8),
                IsTemp: reader.IsDBNull(9) ? null : reader.GetBoolean(9)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: an age is a level, and it falls when the relation is frozen. */
        writer
            .Value(row.DatabaseName)
            .Value(row.SchemaName)
            .Value(row.RelationName)
            .Value(row.RelKind)
            .Value(row.OwnerSchema)
            .Value(row.OwnerTable)
            .Value(row.XidAge)
            .Value(row.MultixidAge)
            .Value(row.RelPages)
            .Value(row.IsTemp);
    }
}
