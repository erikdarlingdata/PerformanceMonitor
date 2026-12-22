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
/// PostgreSQL index gaps (#12137): duplicate and overlapping indexes, and foreign keys with no supporting index. Both change only with DDL, so the collector is
/// daily and per database, with the cadence and store shape of <see cref="PgSequenceCapacityCollector"/>: a plain table, one row per finding per daily run,
/// and the read takes the newest run.
///
/// <para>Three kinds. <c>duplicate_index</c> is two or more indexes on one table with the same access method, key columns, operator classes, collations, sort
/// options, INCLUDE columns, predicate and expressions, reported against the keeper. <c>overlapping_index</c> is a btree whose key columns are a strict leading
/// prefix of another btree on the same table, with the same operator classes, collations and options, neither partial nor an expression index, and the shorter
/// one not unique and without INCLUDE columns. <c>fk_without_index</c> is a foreign key whose referencing columns are not the leading key columns, in any order,
/// of a valid non-partial btree or hash index on the referencing table: the parent's DELETE and key UPDATE scan the child and hold their locks while they do.</para>
///
/// <para>No index is offered for a drop when it enforces something the keeper does not. The keeper of a duplicate group is the index that enforces most (unique,
/// then NULLS NOT DISTINCT, then immediate), then an attached partition index, then one that backs a constraint, then the replica identity, then the lowest name.
/// <c>droppable</c> is false for a redundant index that backs a constraint (primary key, unique, exclusion, or the target of a foreign key), is the replica
/// identity, or is unique while the keeper is not unique, differs in NULLS NOT DISTINCT or is only deferred, so such a pair is reported and never recommended for a drop. A partitioned parent's
/// foreign key is reported once (the clones on its partitions, <c>conparentid</c>, PostgreSQL 11 and later, are left out). Only valid indexes count.
/// The scan counts behind a drop come from <c>pg_index_usage_stats</c> at read time.</para>
/// </summary>
public sealed class PgIndexGapsCollector : PostgresCollectorDefinitionBase<PgIndexGapsCollector.Row>
{
    public static PgIndexGapsCollector Instance { get; } = new();

    private PgIndexGapsCollector()
    {
    }

    public const string KindDuplicate = "duplicate_index";
    public const string KindOverlapping = "overlapping_index";
    public const string KindForeignKey = "fk_without_index";

    /// <param name="IndexName">The redundant index, the one a drop would remove. NULL for a foreign key.</param>
    /// <param name="CoveringIndexName">The index that makes it redundant (the keeper of a duplicate group, the wider index of an overlap). NULL for a foreign key.</param>
    /// <param name="IndexColumns">The key columns of <paramref name="IndexName"/>, or the referencing columns of a foreign key, as PostgreSQL prints them.</param>
    /// <param name="TableBytes">The heap size of the table, so the read can rank by what a scan or a write costs.</param>
    /// <param name="Droppable">False when the redundant index backs a constraint, is the replica identity, or enforces uniqueness the keeper does not. NULL for a foreign key.</param>
    /// <param name="IsPartitioned">True when the redundant index is a partitioned index (relkind I) or the foreign key's table is partitioned. PostgreSQL refuses CONCURRENTLY on both (#12137).</param>
    public readonly record struct Row(
        string? DatabaseName,
        string? SchemaName,
        string? TableName,
        string? Kind,
        string? IndexName,
        string? CoveringIndexName,
        string? IndexColumns,
        string? CoveringColumns,
        string? ConstraintName,
        string? ReferencedSchema,
        string? ReferencedTable,
        long? IndexBytes,
        long? CoveringBytes,
        long? TableBytes,
        bool? IndexIsUnique,
        bool? IndexBacksConstraint,
        bool? Droppable,
        bool? IsPartitioned);

    /* {keyAtts}: indnkeyatts is the key column count and indnatts adds the INCLUDE columns, PostgreSQL 11 and later. Before 11 an index has no INCLUDE columns, so indnatts is the key count.
       {rootOnly}: conparentid, PostgreSQL 11 and later, is non-zero on the clone of a partitioned parent's foreign key.
       The key vectors go through string_to_array on their text form because int2vector arrays start at subscript 0 and a slice of one is off by one.
       Expressions and predicates compare as pg_get_expr text, which carries no parse locations. Temporary tables of another session and system schemas are skipped.
       {attached}: relispartition, PostgreSQL 10 and later, is true for the copy of a partitioned parent's index that sits on a partition. It owns that copy, so DROP INDEX on it fails: it stays in idx as a keeper
       and as the covering side (a standalone twin of it is a real duplicate), and is never the redundant index. The parent's partitioned index (relkind I) is the one reported, and CONCURRENTLY is refused on it (#12137). */
    /* A size in bytes. A partitioned table (relkind p) and a partitioned index (relkind I) have no storage of their own, so pg_relation_size is 0 for them and a figure built on it would
       rank a large partitioned table at the floor. The parent is sized as the sum of its leaves (pg_partition_tree, PostgreSQL 12 and later), the heap of the leaf tables or the leaf indexes.
       Before 12 there is no way to walk the tree in SQL, so the figure is NULL and the read leaves it out rather than count it as zero (#12137 review). */
    private static string SizeSql(string oid, string isPartitionedParent, int postgresMajorVersion)
    {
        var parent = postgresMajorVersion >= 12
            ? $"(SELECT sum(pg_catalog.pg_relation_size(p.relid))::bigint FROM pg_catalog.pg_partition_tree({oid}) AS p WHERE p.isleaf)"
            : "NULL::bigint";
        return $"CASE WHEN {isPartitionedParent} THEN {parent} ELSE pg_catalog.pg_relation_size({oid}) END";
    }

    internal static string BuildQueryText(int postgresMajorVersion)
    {
        var keyAtts = postgresMajorVersion >= 11 ? "i.indnkeyatts::int" : "i.indnatts::int";
        var rootOnly = postgresMajorVersion >= 11 ? "AND con.conparentid = 0" : "";
        var attached = postgresMajorVersion >= 10 ? "ic.relispartition" : "false";
        var nullsNotDistinct = postgresMajorVersion >= 15 ? "i.indnullsnotdistinct" : "false";
        var indexBytes = SizeSql("i.indexrelid", "ic.relkind = 'I'", postgresMajorVersion);
        var tableBytes = SizeSql("i.indrelid", "t.relkind = 'p'", postgresMajorVersion);
        var foreignKeyTableBytes = SizeSql("con.conrelid", "t.relkind = 'p'", postgresMajorVersion);
        return $@"
WITH idx AS
(
    SELECT
        i.indexrelid,
        i.indrelid,
        n.nspname::text                                                              AS schema_name,
        t.relname::text                                                              AS table_name,
        ic.relname::text                                                             AS index_name,
        am.amname::text                                                              AS method,
        {keyAtts}                                                                    AS nkey,
        i.indnatts::int                                                              AS natts,
        string_to_array(i.indkey::text, ' ')::int2[]                                 AS all_cols,
        (string_to_array(i.indkey::text, ' ')::int2[])[1:{keyAtts}]                  AS key_cols,
        (string_to_array(i.indclass::text, ' ')::oid[])[1:{keyAtts}]                 AS key_classes,
        (string_to_array(i.indcollation::text, ' ')::oid[])[1:{keyAtts}]             AS key_collations,
        (string_to_array(i.indoption::text, ' ')::int2[])[1:{keyAtts}]               AS key_options,
        i.indisunique                                                                AS is_unique,
        {nullsNotDistinct}                                                           AS is_nulls_not_distinct,
        i.indimmediate                                                               AS is_immediate,
        i.indisreplident                                                             AS is_replica_identity,
        pg_catalog.pg_get_expr(i.indpred, i.indrelid)                                AS pred,
        pg_catalog.pg_get_expr(i.indexprs, i.indrelid)                               AS exprs,
        {attached}                                                                   AS is_attached,
        (ic.relkind = 'I')                                                           AS is_partitioned,
        EXISTS (SELECT 1 FROM pg_catalog.pg_constraint AS con WHERE con.conindid = i.indexrelid) AS backs_constraint,
        {indexBytes}                                                                 AS index_bytes,
        {tableBytes}                                                                 AS table_bytes
    FROM pg_catalog.pg_index AS i
    JOIN pg_catalog.pg_class AS ic
      ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_am AS am
      ON am.oid = ic.relam
    JOIN pg_catalog.pg_class AS t
      ON t.oid = i.indrelid
    JOIN pg_catalog.pg_namespace AS n
      ON n.oid = t.relnamespace
    WHERE i.indisvalid
    AND   n.nspname NOT IN ('pg_catalog', 'information_schema')
    AND   n.nspname NOT LIKE 'pg\_toast%'
    AND   t.relpersistence <> 't'
),
ranked AS
(
    SELECT x.*,
           row_number() OVER w AS rn,
           first_value(x.indexrelid) OVER w AS keeper_oid
    FROM idx AS x
    WINDOW w AS (PARTITION BY x.indrelid, x.method, x.nkey, x.all_cols, x.key_classes, x.key_collations, x.key_options,
                              coalesce(x.pred, ''), coalesce(x.exprs, '')
                 ORDER BY x.is_unique DESC, (x.is_unique AND x.is_nulls_not_distinct) DESC, (x.is_unique AND x.is_immediate) DESC,
                          x.is_attached DESC, x.backs_constraint DESC, x.is_replica_identity DESC, x.index_name ASC
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
),
findings AS
(
    SELECT 'duplicate_index'::text AS kind, d.indexrelid AS red_oid, k.indexrelid AS cov_oid
    FROM ranked AS d
    JOIN idx AS k
      ON k.indexrelid = d.keeper_oid
    WHERE d.rn > 1
    AND   NOT d.is_attached
    UNION ALL
    SELECT 'overlapping_index'::text, a.indexrelid, b.indexrelid
    FROM idx AS a
    CROSS JOIN LATERAL
    (
        SELECT c.indexrelid
        FROM idx AS c
        WHERE c.indrelid = a.indrelid
        AND   c.method = 'btree'
        AND   c.pred IS NULL
        AND   c.exprs IS NULL
        AND   c.nkey > a.nkey
        AND   c.key_cols[1:a.nkey] = a.key_cols
        AND   c.key_classes[1:a.nkey] = a.key_classes
        AND   c.key_collations[1:a.nkey] = a.key_collations
        AND   c.key_options[1:a.nkey] = a.key_options
        ORDER BY c.nkey, c.index_name
        LIMIT 1
    ) AS b
    WHERE NOT a.is_attached
    AND   a.method = 'btree'
    AND   a.pred IS NULL
    AND   a.exprs IS NULL
    AND   NOT a.is_unique
    AND   a.natts = a.nkey
)
SELECT
    current_database()::text                                                         AS database_name,
    r.schema_name,
    r.table_name,
    f.kind,
    r.index_name,
    c.index_name                                                                     AS covering_index_name,
    (SELECT string_agg(pg_catalog.pg_get_indexdef(r.indexrelid, g, true), ', ' ORDER BY g)
     FROM generate_series(1, r.nkey) AS g)                                           AS index_columns,
    (SELECT string_agg(pg_catalog.pg_get_indexdef(c.indexrelid, g, true), ', ' ORDER BY g)
     FROM generate_series(1, c.nkey) AS g)                                           AS covering_columns,
    NULL::text                                                                       AS constraint_name,
    NULL::text                                                                       AS referenced_schema,
    NULL::text                                                                       AS referenced_table,
    r.index_bytes,
    c.index_bytes                                                                    AS covering_bytes,
    r.table_bytes,
    r.is_unique                                                                      AS index_is_unique,
    r.backs_constraint                                                               AS index_backs_constraint,
    NOT (r.backs_constraint OR r.is_replica_identity)
      AND (NOT r.is_unique
           OR (c.is_unique
               AND c.is_nulls_not_distinct = r.is_nulls_not_distinct
               AND (c.is_immediate OR NOT r.is_immediate)))                           AS droppable,
    r.is_partitioned
FROM findings AS f
JOIN idx AS r
  ON r.indexrelid = f.red_oid
JOIN idx AS c
  ON c.indexrelid = f.cov_oid
UNION ALL
SELECT
    current_database()::text,
    n.nspname::text,
    t.relname::text,
    'fk_without_index'::text,
    NULL::text,
    NULL::text,
    (SELECT string_agg(pg_catalog.quote_ident(a.attname), ', ' ORDER BY u.ord)
     FROM unnest(con.conkey) WITH ORDINALITY AS u(attnum, ord)
     JOIN pg_catalog.pg_attribute AS a
       ON a.attrelid = con.conrelid AND a.attnum = u.attnum),
    NULL::text,
    con.conname::text,
    rn.nspname::text,
    rt.relname::text,
    NULL::bigint,
    NULL::bigint,
    {foreignKeyTableBytes},
    NULL::boolean,
    NULL::boolean,
    NULL::boolean,
    (t.relkind = 'p')
FROM pg_catalog.pg_constraint AS con
JOIN pg_catalog.pg_class AS t
  ON t.oid = con.conrelid
JOIN pg_catalog.pg_namespace AS n
  ON n.oid = t.relnamespace
JOIN pg_catalog.pg_class AS rt
  ON rt.oid = con.confrelid
JOIN pg_catalog.pg_namespace AS rn
  ON rn.oid = rt.relnamespace
WHERE con.contype = 'f'
{rootOnly}
AND   n.nspname NOT IN ('pg_catalog', 'information_schema')
AND   n.nspname NOT LIKE 'pg\_toast%'
AND   t.relpersistence <> 't'
AND   NOT EXISTS
      (
          SELECT 1
          FROM idx AS x
          WHERE x.indrelid = con.conrelid
          AND   x.pred IS NULL
          AND   x.method IN ('btree', 'hash')
          AND   x.nkey >= cardinality(con.conkey)
          AND   x.key_cols[1:cardinality(con.conkey)] <@ con.conkey
          AND   con.conkey <@ x.key_cols[1:cardinality(con.conkey)]
      )
ORDER BY 2, 3, 4, 5, 9";
    }

    public override string Name => "pg_index_gaps";

    public override string TargetTable => "pg_index_gaps";

    /// <summary>A plain table on every store: a row per finding per database per day is small, and a hypertable would move the refresh grid for no gain.</summary>
    public override bool StaysPlainTable => true;

    /// <summary>Darling only: Lite does not collect it (#12137).</summary>
    public override bool IsDarlingOnly => true;

    /// <summary>Every PostgreSQL target: the catalogs are readable by any role, and a standby carries the primary's indexes and constraints.</summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>Per-database: the catalogs describe the connected database only.</summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context)
        => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("table_name", CollectorColumnType.Varchar),
        new CollectorColumn("kind", CollectorColumnType.Varchar),
        new CollectorColumn("index_name", CollectorColumnType.Varchar),
        new CollectorColumn("covering_index_name", CollectorColumnType.Varchar),
        new CollectorColumn("index_columns", CollectorColumnType.Varchar),
        new CollectorColumn("covering_columns", CollectorColumnType.Varchar),
        new CollectorColumn("constraint_name", CollectorColumnType.Varchar),
        new CollectorColumn("referenced_schema", CollectorColumnType.Varchar),
        new CollectorColumn("referenced_table", CollectorColumnType.Varchar),
        new CollectorColumn("index_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("covering_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("table_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("index_is_unique", CollectorColumnType.Boolean),
        new CollectorColumn("index_backs_constraint", CollectorColumnType.Boolean),
        new CollectorColumn("droppable", CollectorColumnType.Boolean),
        new CollectorColumn("is_partitioned", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            bool? B(int i) => reader.IsDBNull(i) ? null : reader.GetBoolean(i);
            rows.Add(new Row(S(0), S(1), S(2), S(3), S(4), S(5), S(6), S(7), S(8), S(9), S(10), L(11), L(12), L(13), B(14), B(15), B(16), B(17)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas: the rows are the catalog's state on the day. */
        writer
            .Value(row.DatabaseName)
            .Value(row.SchemaName)
            .Value(row.TableName)
            .Value(row.Kind)
            .Value(row.IndexName)
            .Value(row.CoveringIndexName)
            .Value(row.IndexColumns)
            .Value(row.CoveringColumns)
            .Value(row.ConstraintName)
            .Value(row.ReferencedSchema)
            .Value(row.ReferencedTable)
            .Value(row.IndexBytes)
            .Value(row.CoveringBytes)
            .Value(row.TableBytes)
            .Value(row.IndexIsUnique)
            .Value(row.IndexBacksConstraint)
            .Value(row.Droppable)
            .Value(row.IsPartitioned);
    }
}
