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
/// PostgreSQL sequence and key headroom (#12052), the twin of <c>identity_capacity</c>. A sequence that reaches its
/// maximum stops every insert that draws from it, and a <c>serial</c> or identity column stops earlier than that
/// when its own type is narrower than the sequence: an <c>int4</c> key ends at 2,147,483,647 whatever the sequence
/// allows. One row per sequence per database per day, with the facts the headroom is judged from. The percent used,
/// the rows left and the days to exhaustion are computed in the read and never stored.
///
/// <para><b><c>readable</c> separates "never used" from "not allowed to look".</b> <c>last_value</c> is NULL both
/// for a sequence nobody has drawn from and for a monitoring role without SELECT or USAGE on it. The query asks
/// <c>has_sequence_privilege</c> with the same test <c>pg_sequences</c> applies, so the read can report the second
/// case as not readable, with the grant that fixes it, and never as healthy.</para>
///
/// <para><b>The owning column comes from <c>pg_depend</c>.</b> A <c>serial</c> sequence is owned by its column with
/// an automatic dependency and an identity sequence with an internal one. <c>pg_attribute.attidentity</c> names which
/// of the two it is. A sequence nothing owns has NULL owner columns and is judged by its own type alone.</para>
///
/// <para>Cycling sequences are collected with their <c>cycle</c> flag and left out of the headroom by the read.
/// Another session's temporary sequences are skipped. Per-database, because the catalogs describe the connected
/// database only.</para>
/// </summary>
public sealed class PgSequenceCapacityCollector : PostgresCollectorDefinitionBase<PgSequenceCapacityCollector.Row>
{
    public static PgSequenceCapacityCollector Instance { get; } = new();

    private PgSequenceCapacityCollector()
    {
    }

    /// <param name="DatabaseName">The database the sequence lives in. The collector runs once per database, so
    /// two databases that share a schema and a sequence name stay apart (#2599).</param>
    /// <param name="OwnerKind"><c>identity</c> or <c>serial</c> for a sequence a column owns, NULL otherwise.</param>
    /// <param name="ColumnType">The owning column's type as <c>format_type</c> prints it, which can be narrower
    /// than <paramref name="DataType"/>.</param>
    /// <param name="DataType">The sequence's own type: <c>smallint</c>, <c>integer</c> or <c>bigint</c>.</param>
    /// <param name="LastValue">NULL when the sequence has never been used or when <paramref name="Readable"/> is false.</param>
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
       The depend join takes the one owner row of a sequence: a sequence has at most one owning column. */
    internal static readonly string QueryText = @"
SELECT
    current_database()::text                                                AS database_name,
    n.nspname::text                                                         AS schema_name,
    c.relname::text                                                         AS sequence_name,
    tn.nspname::text                                                        AS owner_schema,
    t.relname::text                                                         AS owner_table,
    a.attname::text                                                         AS owner_column,
    CASE WHEN a.attname IS NULL THEN NULL
         WHEN a.attidentity IN ('a', 'd') THEN 'identity'
         ELSE 'serial' END                                                  AS owner_kind,
    CASE WHEN a.attname IS NULL THEN NULL
         ELSE pg_catalog.format_type(a.atttypid, a.atttypmod) END           AS column_type,
    pg_catalog.format_type(s.seqtypid, NULL)                                AS data_type,
    CASE WHEN pg_catalog.has_sequence_privilege(c.oid, 'SELECT,USAGE')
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
LEFT JOIN pg_catalog.pg_depend AS d
  ON  d.classid = 'pg_catalog.pg_class'::regclass
  AND d.objid = c.oid
  AND d.refclassid = 'pg_catalog.pg_class'::regclass
  AND d.refobjsubid > 0
  AND d.deptype IN ('a', 'i')
LEFT JOIN pg_catalog.pg_class AS t
  ON t.oid = d.refobjid
LEFT JOIN pg_catalog.pg_namespace AS tn
  ON tn.oid = t.relnamespace
LEFT JOIN pg_catalog.pg_attribute AS a
  ON  a.attrelid = d.refobjid
  AND a.attnum = d.refobjsubid
  AND NOT a.attisdropped
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
AND   n.nspname NOT LIKE 'pg\_toast%'
AND   c.relpersistence <> 't'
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
