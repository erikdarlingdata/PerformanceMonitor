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
/// PostgreSQL sequence and key headroom (#12052), the twin of <c>identity_capacity</c>. An exhausted sequence stops every insert
/// that draws from it, and a <c>serial</c> or identity column stops earlier if its type is narrower. One row per sequence per
/// database per day. Percent used, rows left and days to exhaustion are computed in the read and never stored.
/// <para><c>readable</c> separates "never used" from "not allowed to look": <c>last_value</c> is NULL for both, so the query asks
/// <c>has_sequence_privilege</c> with the test <c>pg_sequences</c> applies, and the read names the fixing grant.</para>
/// <para>The owning column comes from <c>pg_depend</c> (serial automatic, identity internal, told apart by
/// <c>pg_attribute.attidentity</c>). A column whose <c>DEFAULT nextval('s')</c> has no <c>OWNED BY</c> feeds it too
/// (<c>owner_kind</c> <c>default</c>), the narrowest such type reported. An unfed sequence has NULL owner columns and is judged
/// by its own type.</para>
/// <para>The read leaves cycling sequences (collected with their <c>cycle</c> flag) out of the headroom. Other sessions'
/// temporary sequences are skipped. Per database: the catalogs describe only the connected one.</para>
/// </summary>
public sealed class PgSequenceCapacityCollector : PostgresCollectorDefinitionBase<PgSequenceCapacityCollector.Row>
{
    public static PgSequenceCapacityCollector Instance { get; } = new();

    private PgSequenceCapacityCollector()
    {
    }

    /// <param name="DatabaseName">Keeps two databases sharing a schema and sequence name apart (#2599).</param>
    /// <param name="OwnerKind"><c>identity</c>, <c>serial</c> or <c>default</c> (a column's default feeds it), NULL with no column.</param>
    /// <param name="ColumnType">The column's type (<c>format_type</c>), possibly narrower than <paramref name="DataType"/>.</param>
    /// <param name="DataType">The sequence's own type: <c>smallint</c>, <c>integer</c> or <c>bigint</c>.</param>
    /// <param name="LastValue">NULL when never used or when <paramref name="Readable"/> is false.</param>
    /// <param name="Readable">Whether the monitoring role holds SELECT or USAGE on the sequence.</param>
    public readonly record struct Row(
        string? DatabaseName,
        string? SchemaName,
        string? SequenceName,
        string? OwnerSchema,
        string? OwnerTable,
        string? OwnerColumn,
        string? OwnerKind,
        string? ColumnType,
        string? DataType,
        long? LastValue,
        long? MinValue,
        long? MaxValue,
        long? IncrementBy,
        bool? Cycle,
        bool? Readable);

    /* pg_sequence rather than the pg_sequences view: the view hides last_value behind the same privilege test but
       carries no sequence oid, which the dependency join needs. pg_sequence_last_value is what the view calls.
       #12052: the columns a sequence feeds are the one it is OWNED BY (serial, identity) and any column whose DEFAULT calls
       nextval on it with no OWNED BY, which pg_depend records as an attrdef row that references the sequence. A sequence can feed
       several columns, so the lateral takes the narrowest column type (smallint, integer, bigint, then anything else), the OWNED BY
       column first on a tie: the narrowest column is the one that runs out first. The type oids are int8 20, int2 21 and int4 23.
       A domain counts as its base type, which sets the limit.
       A standby has no value for an unlogged sequence, and pg_sequence_last_value can raise there, which would fail the whole read.
       The row is left out, because a null last value reads as a sequence nobody has used. The CASE keeps the call behind the test. */
    internal static readonly string QueryText = @"
SELECT
    current_database()::text                                                AS database_name,
    n.nspname::text                                                         AS schema_name,
    c.relname::text                                                         AS sequence_name,
    tn.nspname::text                                                        AS owner_schema,
    o.relname::text                                                         AS owner_table,
    o.attname::text                                                         AS owner_column,
    CASE WHEN o.attname IS NULL THEN NULL
         WHEN o.attidentity IN ('a', 'd') THEN 'identity'
         WHEN o.via_default THEN 'default'
         ELSE 'serial' END                                                  AS owner_kind,
    CASE WHEN o.attname IS NULL THEN NULL
         ELSE pg_catalog.format_type(o.base_typid, o.base_typmod) END       AS column_type,
    pg_catalog.format_type(s.seqtypid, NULL)                                AS data_type,
    CASE WHEN c.relpersistence = 'u' AND pg_catalog.pg_is_in_recovery() THEN NULL
         WHEN pg_catalog.has_sequence_privilege(c.oid, 'SELECT,USAGE')
         THEN pg_catalog.pg_sequence_last_value(c.oid) END                  AS last_value,
    s.seqmin                                                                AS min_value,
    s.seqmax                                                                AS max_value,
    s.seqincrement                                                          AS increment_by,
    s.seqcycle                                                              AS cycle,
    pg_catalog.has_sequence_privilege(c.oid, 'SELECT,USAGE')                AS readable
FROM pg_catalog.pg_sequence AS s
JOIN pg_catalog.pg_class AS c
  ON c.oid = s.seqrelid
JOIN pg_catalog.pg_namespace AS n
  ON n.oid = c.relnamespace
LEFT JOIN LATERAL
(
    SELECT t.relnamespace, t.relname, a.attname, a.attidentity, b.base_typid, b.base_typmod, cand.via_default
    FROM
    (
        SELECT d.refobjid AS relid, d.refobjsubid::smallint AS attnum, false AS via_default
        FROM pg_catalog.pg_depend AS d
        WHERE d.classid = 'pg_catalog.pg_class'::regclass
        AND   d.objid = c.oid
        AND   d.refclassid = 'pg_catalog.pg_class'::regclass
        AND   d.refobjsubid > 0
        AND   d.deptype IN ('a', 'i')
        UNION ALL
        SELECT ad.adrelid, ad.adnum, true
        FROM pg_catalog.pg_depend AS d
        JOIN pg_catalog.pg_attrdef AS ad
          ON ad.oid = d.objid
        WHERE d.classid = 'pg_catalog.pg_attrdef'::regclass
        AND   d.refclassid = 'pg_catalog.pg_class'::regclass
        AND   d.refobjid = c.oid
    ) AS cand
    JOIN pg_catalog.pg_class AS t
      ON t.oid = cand.relid
    JOIN pg_catalog.pg_attribute AS a
      ON  a.attrelid = cand.relid
      AND a.attnum = cand.attnum
      AND NOT a.attisdropped
    JOIN LATERAL
    (
        WITH RECURSIVE base AS
        (
            SELECT a.atttypid AS typid, a.atttypmod AS typmod
            UNION ALL
            SELECT ty.typbasetype, ty.typtypmod
            FROM base
            JOIN pg_catalog.pg_type AS ty
              ON ty.oid = base.typid
            WHERE ty.typtype = 'd'
        )
        SELECT base.typid AS base_typid, base.typmod AS base_typmod
        FROM base
        JOIN pg_catalog.pg_type AS ty
          ON ty.oid = base.typid
        WHERE ty.typtype <> 'd'
    ) AS b ON true
    ORDER BY CASE b.base_typid WHEN 21 THEN 1 WHEN 23 THEN 2 WHEN 20 THEN 3 ELSE 4 END,
             cand.via_default,
             t.relname,
             a.attname
    LIMIT 1
) AS o ON true
LEFT JOIN pg_catalog.pg_namespace AS tn
  ON tn.oid = o.relnamespace
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
AND   n.nspname NOT LIKE 'pg\_toast%'
AND   c.relpersistence <> 't'
AND   NOT (c.relpersistence = 'u' AND pg_catalog.pg_is_in_recovery())
ORDER BY n.nspname, c.relname";

    public override string Name => "pg_sequence_capacity";

    public override string TargetTable => "pg_sequence_capacity";

    /// <summary>A plain table on every store: a row per sequence per database per day is small, and a hypertable would move the refresh grid for no gain.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite does not collect it (#12052).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target: sequences are core, and a standby reads the primary's last value.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>Per-database: the catalogs describe the connected database only.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    /// <summary>Readers take the newest snapshot as the whole server, so a run is stored in one write (#14196).</summary>
    public override bool StoresPassAsOneBatch => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("sequence_name", CollectorColumnType.Varchar),
        new CollectorColumn("owner_schema", CollectorColumnType.Varchar),
        new CollectorColumn("owner_table", CollectorColumnType.Varchar),
        new CollectorColumn("owner_column", CollectorColumnType.Varchar),
        new CollectorColumn("owner_kind", CollectorColumnType.Varchar),
        new CollectorColumn("column_type", CollectorColumnType.Varchar),
        new CollectorColumn("data_type", CollectorColumnType.Varchar),
        new CollectorColumn("last_value", CollectorColumnType.BigInt),
        new CollectorColumn("min_value", CollectorColumnType.BigInt),
        new CollectorColumn("max_value", CollectorColumnType.BigInt),
        new CollectorColumn("increment_by", CollectorColumnType.BigInt),
        new CollectorColumn("cycle", CollectorColumnType.Boolean),
        new CollectorColumn("readable", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? null : reader.GetString(1),
                SequenceName: reader.IsDBNull(2) ? null : reader.GetString(2),
                OwnerSchema: reader.IsDBNull(3) ? null : reader.GetString(3),
                OwnerTable: reader.IsDBNull(4) ? null : reader.GetString(4),
                OwnerColumn: reader.IsDBNull(5) ? null : reader.GetString(5),
                OwnerKind: reader.IsDBNull(6) ? null : reader.GetString(6),
                ColumnType: reader.IsDBNull(7) ? null : reader.GetString(7),
                DataType: reader.IsDBNull(8) ? null : reader.GetString(8),
                LastValue: reader.IsDBNull(9) ? null : reader.GetInt64(9),
                MinValue: reader.IsDBNull(10) ? null : reader.GetInt64(10),
                MaxValue: reader.IsDBNull(11) ? null : reader.GetInt64(11),
                IncrementBy: reader.IsDBNull(12) ? null : reader.GetInt64(12),
                Cycle: reader.IsDBNull(13) ? null : reader.GetBoolean(13),
                Readable: reader.IsDBNull(14) ? null : reader.GetBoolean(14)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: the last value is a counter the read compares across days. */
        writer
            .Value(row.DatabaseName)
            .Value(row.SchemaName)
            .Value(row.SequenceName)
            .Value(row.OwnerSchema)
            .Value(row.OwnerTable)
            .Value(row.OwnerColumn)
            .Value(row.OwnerKind)
            .Value(row.ColumnType)
            .Value(row.DataType)
            .Value(row.LastValue)
            .Value(row.MinValue)
            .Value(row.MaxValue)
            .Value(row.IncrementBy)
            .Value(row.Cycle)
            .Value(row.Readable);
    }
}
