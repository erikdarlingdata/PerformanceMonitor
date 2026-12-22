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
/// B-tree index bloat estimated from catalog statistics with no page reads (#3234): <c>pgstatindex</c> reads the whole index, and
/// every row carries the command for the exact figure.
/// <para>Judge against <c>fillfactor - avg_leaf_density</c>, not <c>100 - avg_leaf_density</c>, which invents bloat (#2561).</para>
/// <para>Leaf tuple width: <c>MAXALIGN(8 + null bitmap)</c> header, aligned key and INCLUDE attributes (up to <c>indnatts</c>), and a
/// 4-byte line pointer. The null fraction discounts each aligned attribute: discounting the summed width before aligning collapses
/// near-null columns.</para>
/// <para>Deduplicated (PG 13+) and partial indexes are over-predicted and show NEGATIVE bloat (#2561). No extension is needed, but
/// pgstattuple presence is reported because it decides whether the exact command needs <c>CREATE EXTENSION</c>.</para>
/// <para><c>pg_stats</c> filters on <c>has_column_privilege</c> and <c>pg_monitor</c> grants no SELECT, so a role without
/// <c>pg_read_all_data</c> sees no widths (#2561).</para>
/// <para>Reads rank by reclaimable bytes, never percentage (#2561). The pgstatindex columns are written NULL, which keeps exact
/// history readable, and NULL there means estimated.</para>
/// </summary>
public sealed class PgIndexBloatCollector : PostgresCollectorDefinitionBase<PgIndexBloatCollector.Row>
{
    private PgIndexBloatCollector()
    {
    }

    public static PgIndexBloatCollector Instance { get; } = new();

    /// <summary>
    /// PostgreSQL's compile-time page size. The statement reads <c>current_setting('block_size')</c> because a source build can change it. This constant
    /// converts a stored page count back to bytes and is pinned against the SQL by <c>ThePageArithmetic_MatchesPostgresPageLayout</c>.
    /// </summary>
    public const int BlockSizeBytes = 8192;

    /// <summary>Fixed page header, <c>PageHeaderData</c>. 24 bytes on every supported version.</summary>
    public const int PageHeaderBytes = 24;

    /// <summary>
    /// The btree-specific area at the end of every page, <c>BTPageOpaqueData</c>. With <see cref="PageHeaderBytes"/> it leaves 8,152 usable bytes per leaf page
    /// before fillfactor.
    /// </summary>
    public const int BtreeSpecialAreaBytes = 16;

    /// <summary>Per-item line pointer, <c>ItemIdData</c>. Charged once per index tuple.</summary>
    public const int LinePointerBytes = 4;

    /// <summary>
    /// Index tuple header, <c>IndexTupleData</c>, before the null bitmap and before MAXALIGN.
    /// </summary>
    public const int IndexTupleHeaderBytes = 8;

    /// <summary>
    /// The fillfactor a btree gets when the index declares none. A perfect index is about 10 percent free at 90, which must never be read as bloat.
    /// </summary>
    public const int DefaultBtreeFillfactor = 90;

    /// <param name="IndexPages"><c>relpages</c> for the index, the measured denominator the estimate is compared against.</param>
    /// <param name="TableRows"><c>reltuples</c> for the PARENT table. <c>-1</c> is PostgreSQL 14+'s never-analyzed marker and gets its own reason.</param>
    /// <param name="EstTupleBytes">The modelled leaf tuple: aligned header plus null bitmap plus the per-attribute-aligned, null-weighted key and INCLUDE data.</param>
    /// <param name="EstLeafPages">Pages the modelled tuples would need at this fillfactor.</param>
    /// <param name="EstBloatPct">NULL whenever <paramref name="SkippedReason"/> is populated, so a suppressed estimate is never read as zero bloat.</param>
    /// <param name="EstReclaimableBytes">The figure reads rank on. Bytes, never percentage.</param>
    /// <param name="SkippedReason">NULL when estimated. Otherwise the reason and, where one exists, the remedy (an ANALYZE, a grant, or the exact command).</param>
    /// <param name="PgstattupleAvailable">Whether the escalation command needs a CREATE EXTENSION in front of it. Per database, because <c>pg_extension</c> is (#2599).</param>
    public readonly record struct Row(
        string? DatabaseName,
        string? SchemaName,
        string? TableName,
        string? IndexName,
        long IndexBytes,
        long IndexPages,
        long TableRows,
        int Fillfactor,
        long EstTupleBytes,
        long EstLeafPages,
        double? EstBloatPct,
        long? EstReclaimableBytes,
        string? SkippedReason,
        bool PgstattupleAvailable,
        long IndexOid);

    /// <summary>The extension-free btree estimate statement. Public so the store health read (#8787) splices it for the store's own indexes.
    /// <para>The <c>pg_stats</c> lookups are <c>LEFT JOIN LATERAL ... OFFSET 0</c>, one per index column by schema, table and column name together.
    /// As a plain join of a view the planner could merge on the schema name alone and filter the other two names after, comparing every index column
    /// with every statistics row of the schema on a store with thousands of chunks (#8806). <c>OFFSET 0</c> keeps the subquery from being flattened back.</para></summary>
    public static readonly string QueryText = BuildQueryText("pg_catalog.pg_relation_size(c.oid)", string.Empty);

    /// <summary>
    /// The estimate statement, with the two things the store health read (#9224) changes. <paramref name="indexBytesSql"/> is the expression for an index's size
    /// (the collector's own is <c>pg_catalog.pg_relation_size(c.oid)</c>, a file stat per index). <paramref name="indexFilterSql"/> (empty for the collector)
    /// is one more condition on the index set, before the column and statistics joins. The store read takes sizes from its own list so no size function runs twice.
    /// </summary>
    public static string BuildQueryText(string indexBytesSql, string indexFilterSql) => $@"WITH params AS (
    SELECT
        pg_catalog.current_setting('block_size')::int AS bs,
        CASE WHEN pg_catalog.version() ~ '64-bit|x86_64|ppc64|ia64|amd64|aarch64|arm64'
             THEN 8 ELSE 4 END                        AS maxalign
),
idx AS (
    SELECT
        c.oid                                         AS index_oid,
        n.nspname                                     AS schema_name,
        t.relname                                     AS table_name,
        c.relname                                     AS index_name,
        t.oid                                         AS table_oid,
        c.relpages::bigint                            AS index_pages,
        {indexBytesSql}            AS index_bytes,
        t.reltuples                                   AS table_rows,
        x.indnatts,
        x.indkey,
        x.indpred  IS NOT NULL                        AS is_partial,
        COALESCE(SUBSTRING(pg_catalog.array_to_string(c.reloptions, ' ')
                           FROM 'fillfactor=([0-9]+)')::int, 90) AS fillfactor
    FROM pg_catalog.pg_class     AS c
    JOIN pg_catalog.pg_am        AS am ON am.oid = c.relam
    JOIN pg_catalog.pg_index     AS x  ON x.indexrelid = c.oid
    JOIN pg_catalog.pg_class     AS t  ON t.oid = x.indrelid
    JOIN pg_catalog.pg_namespace AS n  ON n.oid = c.relnamespace
    WHERE c.relkind = 'i'
    AND   am.amname = 'btree'
    AND   x.indisvalid
    AND   x.indisready
    AND   n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast'){indexFilterSql}
    OFFSET 0
),
keycols AS (
    SELECT
        i.index_oid,
        ia.attnum                                     AS key_pos,
        COALESCE(pa.atttypid, ia.atttypid)            AS typid,
        COALESCE(sp.avg_width, se.avg_width)          AS avg_width,
        COALESCE(sp.null_frac, se.null_frac)          AS null_frac,
        ia.attalign                                   AS type_align
    FROM idx AS i
    JOIN pg_catalog.pg_attribute AS ia
      ON  ia.attrelid = i.index_oid
      AND ia.attnum BETWEEN 1 AND i.indnatts
      AND NOT ia.attisdropped
    LEFT JOIN pg_catalog.pg_attribute AS pa
      ON  pa.attrelid = i.table_oid
      AND pa.attnum   = i.indkey[ia.attnum - 1]
      AND i.indkey[ia.attnum - 1] > 0
    LEFT JOIN LATERAL (SELECT s.avg_width, s.null_frac
                       FROM pg_catalog.pg_stats AS s
                       WHERE s.schemaname = i.schema_name
                       AND   s.tablename  = i.table_name
                       AND   s.attname    = pa.attname
                       AND   s.inherited  = false
                       OFFSET 0) AS sp
      ON true
    LEFT JOIN LATERAL (SELECT s.avg_width, s.null_frac
                       FROM pg_catalog.pg_stats AS s
                       WHERE i.indkey[ia.attnum - 1] = 0
                       AND   s.schemaname = i.schema_name
                       AND   s.tablename  = i.index_name
                       AND   s.attname    = ia.attname
                       AND   s.inherited  = false
                       OFFSET 0) AS se
      ON true
),
agg AS (
    SELECT
        i.index_oid, i.schema_name, i.table_name, i.index_name,
        i.index_pages, i.index_bytes, i.table_rows, i.is_partial, i.fillfactor,
        p.bs, p.maxalign,
        COUNT(k.key_pos)                                          AS key_count,
        COUNT(k.avg_width)                                        AS widths_known,
        BOOL_OR(k.typid = 'pg_catalog.name'::regtype)             AS has_name_typed,
        BOOL_OR(COALESCE(k.null_frac, 0) > 0)                     AS any_nullable,
        SUM(w.aligned_width)                                      AS row_data_bytes,
        MIN(w.align_bytes)                                        AS min_align,
        MAX(w.align_bytes)                                        AS max_align,
        ARRAY_AGG(w.align_bytes ORDER BY k.key_pos)               AS aligns,
        ARRAY_AGG(COALESCE(k.avg_width, 0)::numeric ORDER BY k.key_pos) AS widths,
        SUM((1 - COALESCE(k.null_frac, 0)) * w.aligned_width)     AS aligned_data_bytes
    FROM idx AS i
    CROSS JOIN params AS p
    LEFT JOIN keycols AS k ON k.index_oid = i.index_oid
    " + /* A column aligns to its own type's alignment. Only the whole tuple is padded to maxalign. */ $@"
    CROSS JOIN LATERAL
    (
        SELECT a.bytes AS align_bytes, CEIL(COALESCE(k.avg_width, 0)::numeric / a.bytes) * a.bytes AS aligned_width
        FROM (SELECT CASE k.type_align WHEN 'c' THEN 1 WHEN 's' THEN 2 WHEN 'i' THEN 4 ELSE p.maxalign END AS bytes) AS a
    ) AS w
    GROUP BY i.index_oid, i.schema_name, i.table_name, i.index_name,
             i.index_pages, i.index_bytes, i.table_rows, i.is_partial, i.fillfactor,
             p.bs, p.maxalign
),
calc AS (
    SELECT
        a.*,
        (a.maxalign * CEIL((8 + CASE WHEN a.any_nullable
                                     THEN CEIL(a.key_count / 8.0)
                                     ELSE 0 END)::numeric / a.maxalign)
         + CASE WHEN COALESCE(a.row_data_bytes, 0) = 0 THEN 0
                ELSE a.maxalign * CEIL(COALESCE(o.data_end, a.row_data_bytes) / a.maxalign) * a.aligned_data_bytes / a.row_data_bytes
           END)::numeric                               AS est_tuple_bytes,
        ((a.bs - 24 - 16) * a.fillfactor / 100.0)::numeric AS usable_page_bytes
    FROM agg AS a
    " + /* Columns of different alignments: the padding before each one depends on where the one before it ended, so
           (int, bigint, int) holds 20 bytes and not 16. Columns of one alignment need no walk. */ $@"
    CROSS JOIN LATERAL
    (
        WITH RECURSIVE walk AS (
            SELECT 1 AS pos, a.widths[1] AS end_at
            WHERE a.min_align <> a.max_align
            UNION ALL
            SELECT s.pos + 1, CEIL(s.end_at / a.aligns[s.pos + 1]) * a.aligns[s.pos + 1] + a.widths[s.pos + 1]
            FROM walk AS s
            WHERE s.pos < a.key_count
        )
        SELECT MAX(end_at) AS data_end FROM walk
    ) AS o
),
final AS (
    SELECT
        c.*,
        CEIL(c.table_rows * (c.est_tuple_bytes + 4) / c.usable_page_bytes)::bigint AS est_leaf_pages
    FROM calc AS c
)
SELECT
    pg_catalog.current_database()::text               AS database_name,
    f.schema_name::text                               AS schema_name,
    f.table_name::text                                AS table_name,
    f.index_name::text                                AS index_name,
    f.index_bytes::bigint                             AS index_bytes,
    f.index_pages::bigint                             AS index_pages,
    f.table_rows::bigint                              AS table_rows,
    f.fillfactor::int                                 AS fillfactor,
    f.est_tuple_bytes::bigint                         AS est_tuple_bytes,
    f.est_leaf_pages::bigint                          AS est_leaf_pages,
    CASE WHEN f.index_pages > 0
          AND NOT f.is_partial
          AND f.table_rows >= 0
          AND NOT f.has_name_typed
          AND f.widths_known = f.key_count
          AND f.est_leaf_pages <= f.index_pages
         THEN ROUND(100.0 * (f.index_pages - f.est_leaf_pages) / f.index_pages, 2)
    END::double precision                             AS est_bloat_pct,
    CASE WHEN f.index_pages > 0
          AND NOT f.is_partial
          AND f.table_rows >= 0
          AND NOT f.has_name_typed
          AND f.widths_known = f.key_count
          AND f.est_leaf_pages <= f.index_pages
         THEN ((f.index_pages - f.est_leaf_pages) * f.bs)
    END::bigint                                       AS est_reclaimable_bytes,
    CASE
        WHEN f.is_partial
            THEN 'partial index: the model scales the parent reltuples, but the index holds only the rows '
                 || 'matching its predicate, so the estimate can come out far too low or even negative. Run pgstatindex '
                 || 'on this index for an exact answer.'
        WHEN f.table_rows < 0
            THEN 'the parent table has never been analyzed (reltuples = -1), so there is no row count to '
                 || 'model from. An ANALYZE of the parent makes this index estimable.'
        WHEN f.has_name_typed
            THEN 'a key column is name-typed, whose pg_stats width is the padded 64 bytes rather than the '
                 || 'stored text, so any width model built on it is wrong. ioguix calls this row is_na.'
        WHEN f.widths_known <> f.key_count
            THEN 'column widths are not visible for every key: pg_stats filters on has_column_privilege, '
                 || 'so a monitoring role without SELECT sees nothing, and a never-analyzed parent has no '
                 || 'rows either. Grant pg_read_all_data, or ANALYZE the parent.'
        WHEN f.index_pages = 0
            THEN 'the index occupies no pages yet, so there is nothing to be bloated.'
        WHEN f.est_leaf_pages > f.index_pages
            THEN 'the model predicts more pages than the index occupies, which is negative bloat and '
                 || 'therefore not an answer. Measured on the first production target, this cohort is 2.4 '
                 || 'percent unique with a median leading-column distinctness of 0.0018 -- the profile '
                 || 'PostgreSQL 13+ btree deduplication compresses into posting lists, storing duplicate '
                 || 'keys once. Real storage is denser than per-tuple arithmetic can predict, so no '
                 || 'statistics-based model reaches these. Run pgstatindex for an exact answer.'
    END::text                                         AS skipped_reason,
    EXISTS (SELECT 1 FROM pg_catalog.pg_extension AS e
            WHERE e.extname = 'pgstattuple')          AS pgstattuple_available,
    f.index_oid::bigint                               AS index_oid
FROM final AS f
ORDER BY est_reclaimable_bytes DESC NULLS LAST, f.index_bytes DESC";

    /// <summary>
    /// Sixty seconds, margin for a target with far more indexes. The statement reads no index pages (the exact census needed 300).
    /// </summary>
    public override int? CommandTimeoutSecondsOverride => 60;

    public override string Name => "pg_index_bloat";

    public override string TargetTable => "pg_index_bloat";

    /// <summary>
    /// Writer-only. <c>reltuples</c> and <c>relpages</c> are maintained by VACUUM and ANALYZE, which run on
    /// the primary, and the catalog a replica serves is the primary's anyway.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsInRecovery;

    /// <summary>
    /// Per database: <c>pg_stats</c>, <c>pg_class</c> and <c>pg_index</c> all describe the CONNECTED
    /// database only, so a cluster-wide claim from one connection would silently be one database's answer.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    /// <summary>
    /// NONE. The exact census required pgstattuple, so a database without it failed collection outright. This statement reads only catalogs and
    /// <c>pg_stats</c>. pgstattuple presence is still REPORTED per row, because it decides whether the escalation command needs a CREATE EXTENSION first.
    /// </summary>
    public override IReadOnlyList<PgExtensionDependency> RequiredPgExtensions { get; } =
        Array.Empty<PgExtensionDependency>();

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        /* Per-database, so the same index name in two databases is two rows rather than one
           indistinguishable one (#2599). */
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("table_name", CollectorColumnType.Varchar),
        new CollectorColumn("index_name", CollectorColumnType.Varchar),
        new CollectorColumn("index_bytes", CollectorColumnType.BigInt),

        /* The pgstatindex columns, retained and written NULL by this collector. The store holds 90 days of
           exact measurements taken before #3234 and an on-request measurement needs somewhere to land, so
           the migration adds columns rather than dropping these. NULL here means ESTIMATED, not measured
           empty. */
        new CollectorColumn("tree_level", CollectorColumnType.Integer),
        new CollectorColumn("internal_pages", CollectorColumnType.BigInt),
        new CollectorColumn("leaf_pages", CollectorColumnType.BigInt),
        new CollectorColumn("empty_pages", CollectorColumnType.BigInt),
        new CollectorColumn("deleted_pages", CollectorColumnType.BigInt),
        new CollectorColumn("avg_leaf_density", CollectorColumnType.Double),
        new CollectorColumn("leaf_fragmentation", CollectorColumnType.Double),

        new CollectorColumn("skipped_reason", CollectorColumnType.Varchar),

        /* The estimate, and every input it rests on, so the number can be argued with rather than
           believed. */
        new CollectorColumn("index_pages", CollectorColumnType.BigInt),
        new CollectorColumn("table_rows", CollectorColumnType.BigInt),
        new CollectorColumn("fillfactor", CollectorColumnType.Integer),
        new CollectorColumn("est_tuple_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("est_leaf_pages", CollectorColumnType.BigInt),
        new CollectorColumn("est_bloat_pct", CollectorColumnType.Double),
        new CollectorColumn("est_reclaimable_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("pgstattuple_available", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                SchemaName: reader.IsDBNull(1) ? null : reader.GetString(1),
                TableName: reader.IsDBNull(2) ? null : reader.GetString(2),
                IndexName: reader.IsDBNull(3) ? null : reader.GetString(3),
                IndexBytes: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                IndexPages: reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                TableRows: reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                Fillfactor: reader.IsDBNull(7) ? DefaultBtreeFillfactor : reader.GetInt32(7),
                EstTupleBytes: reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                EstLeafPages: reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                /* NULL exactly when a reason is populated, which is what stops a suppressed estimate from
                   ever reading as zero bloat. */
                EstBloatPct: reader.IsDBNull(10) ? null : reader.GetDouble(10),
                EstReclaimableBytes: reader.IsDBNull(11) ? null : reader.GetInt64(11),
                SkippedReason: reader.IsDBNull(12) ? null : reader.GetString(12),
                PgstattupleAvailable: !reader.IsDBNull(13) && reader.GetBoolean(13),
                IndexOid: reader.IsDBNull(14) ? 0 : reader.GetInt64(14)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Bloat is a level, and the history is what separates an index that has been bloated
           since it was built from one that got that way this month. */
        writer
            .Value(row.DatabaseName)
            .Value(row.SchemaName)
            .Value(row.TableName)
            .Value(row.IndexName)
            .Value(row.IndexBytes)

            /* The exact-measurement columns, NULL from this collector. */
            .Value((int?)null)
            .Value((long?)null)
            .Value((long?)null)
            .Value((long?)null)
            .Value((long?)null)
            .Value((double?)null)
            .Value((double?)null)

            .Value(row.SkippedReason)

            .Value(row.IndexPages)
            .Value(row.TableRows)
            .Value(row.Fillfactor)
            .Value(row.EstTupleBytes)
            .Value(row.EstLeafPages)
            .Value(row.EstBloatPct)
            .Value(row.EstReclaimableBytes)
            .Value(row.PgstattupleAvailable);
    }
}
