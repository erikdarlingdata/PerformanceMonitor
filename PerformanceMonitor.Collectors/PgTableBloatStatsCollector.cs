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
/// Per-table bloat, the damage next to the cause chain collected elsewhere (#2542). Deliberately an ESTIMATE:
/// <list type="bullet">
/// <item><c>pgstattuple</c> is exact but reads the WHOLE relation, so a large table costs minutes per cycle even when
/// cached, and it is an extension that may be absent. The collector records whether it is installed so the read can name it
/// as the escalation for one table.</item>
/// <item><c>pgstattuple_approx</c> skips all-visible pages, but the pages it must still read are the recently written
/// ones, so on a churning table it degrades toward the full scan. It shares the availability problem.</item>
/// <item>The statistics-based estimate reads <c>pg_class</c> and <c>pg_stats</c> only, so its cost scales with table
/// COUNT, not size.</item>
/// </list>
///
/// <para>With current statistics the estimate tracked <c>pgstattuple</c> within about 2 percentage points. The failure
/// modes:</para>
/// <list type="number">
/// <item>Stale column-width statistics are the dangerous one. A table whose <c>pg_stats.avg_width</c> predates a widening
/// UPDATE can estimate near 93% for a true 11%. <c>mods_since_analyze</c> is carried for this, because width statistics go
/// stale only THROUGH modifications.</item>
/// <item>A never-analyzed table has no <c>pg_stats</c> rows and estimates wildly. <c>estimate_unavailable</c> catches it.</item>
/// <item>A non-default <c>fillfactor</c> is a definitional disagreement: <c>pgstattuple</c>'s <c>free_space</c> counts the
/// space fillfactor reserves for HOT updates. The estimate is the more useful reading, and <c>fillfactor</c> is carried so
/// a read can say which question it answered.</item>
/// </list>
///
/// <para>Permissions trap: <c>pg_stats</c> is filtered by <c>has_column_privilege(...'select')</c>, and <c>pg_monitor</c>
/// does NOT confer SELECT on user tables. A <c>pg_monitor</c>-only role sees zero <c>pg_stats</c> rows, and the estimator
/// does not fail: it returns confident, wildly wrong percentages. <c>pg_read_all_data</c> (PostgreSQL 14+, absent on 13
/// where explicit <c>GRANT SELECT</c> is the route) restores agreement. So <c>estimate_unavailable</c> is not advisory.
/// It is TRUE in exactly that state and the read must suppress the number, not caption it.</para>
///
/// <para>Whatever the grants, <c>live_tuples</c> and <c>dead_tuples</c> come from the server's own counters and need no
/// width model, so a dead-tuple fraction stays computable. It is narrower, since it excludes free space a completed vacuum
/// left behind, but it is what autovacuum acts on, and the read can fall back to it.</para>
///
/// <para>Heap only. The classic estimator folds in the TOAST relation with a <c>toasttuples / 4</c> guess, and
/// <c>pg_class.relpages</c> on a TOAST relation is 0 until it is itself vacuumed. <c>toast_bytes</c> is a measured
/// <c>pg_relation_size</c> beside the heap estimate, and <c>pgstattuple</c> also measures only the heap, so comparisons are
/// like for like.</para>
///
/// <para>It runs once per database and hourly, matching <see cref="PgAutovacuumStatsCollector"/> so a cause and its damage
/// share a grain and one connection budget decision.</para>
/// </summary>
public sealed class PgTableBloatStatsCollector : PostgresCollectorDefinitionBase<PgTableBloatStatsCollector.Row>
{
    public static PgTableBloatStatsCollector Instance { get; } = new();

    private PgTableBloatStatsCollector()
    {
    }

    /// <summary>
    /// Tables at or above this heap size are collected. Bloat is only actionable as an absolute amount of space or scan work,
    /// and under a megabyte neither is. The floor also controls fan-out cost. It is in BYTES from <c>pg_relation_size</c>, not
    /// <c>relpages</c>, which only VACUUM or ANALYZE refresh and would let a table that grew since its last maintenance
    /// fall through the filter.
    /// </summary>
    internal const long MinimumHeapBytes = 1048576;

    public readonly record struct Row(
        string SchemaName,
        string TableName,
        long HeapBytes,
        long HeapPages,
        long ToastBytes,
        long IndexBytes,
        long LiveTuples,
        long DeadTuples,
        long ModsSinceAnalyze,
        DateTime? LastAnalyzed,
        double EstimatedTupleBytes,
        long EstimatedHeapPages,
        int FillFactor,
        long BloatBytesEstimate,
        decimal BloatPctEstimate,
        bool EstimateUnavailable,
        int AlignmentBytes,
        bool PgstattupleAvailable,
        long? SeqScan,
        long? SeqTupRead,
        long? IdxScan,
        long? IdxTupFetch,
        long? TupIns,
        long? TupUpd,
        long? TupDel,
        long? TupHotUpd);

    /* VERSION FLOORS: none, and that is a measured result rather than an omission. Every catalog column
       this query reads was confirmed present by listing the live catalogs on PostgreSQL 13, 14, 15, 16, 17
       and 18, and the whole query was then executed on all six and returned the same shape and the same
       numbers for the same fixture (3.8-15.9 ms). So AppliesTo carries no version gate.

       Checked present on 13-18: pg_class.reltuples/relpages/reltoastrelid/relkind/relnamespace/reloptions,
       pg_namespace.nspname, pg_attribute.attnum/attisdropped/atttypid, pg_stats.schemaname/tablename/
       attname/avg_width/null_frac/inherited, pg_stat_user_tables.n_dead_tup/n_mod_since_analyze/
       last_analyze/last_autoanalyze, pg_relation_size(), pg_indexes_size(), current_setting('block_size').

       reltuples is -1, not 0, on a table never analyzed since PG14 - the deliberate "unknown" distinct from
       "empty". GREATEST(...,0) keeps that from producing a negative page estimate, and the -1 is ALSO fed
       into estimate_unavailable so the unknown stays visible instead of being quietly floored to zero.

       MAXALIGN cannot be read from a GUC and is detected from version(), the way every published bloat
       estimator does it. The alternation carries aarch64|arm64 explicitly: Graviton RDS and Aurora
       instances are aarch64, and while their version() string does also contain "64-bit", relying on that
       one token to hold across every vendor's build is a bet with no upside. The value actually used is
       stored in alignment_bytes rather than kept in the query, so a platform where the detection is wrong
       is visible in the data instead of silently skewing every estimate on it.

       last_analyze / last_autoanalyze are `timestamp with time zone`; AT TIME ZONE 'UTC' rather than
       ::timestamp, because the cast renders in the SESSION's TimeZone and the store contract is naive UTC.

       pg_relation_size is evaluated in the inner query so it is computed once per table rather than
       re-evaluated by the size filter; the outer WHERE reads the computed column. */
    internal static readonly string QueryText = BuildQueryText(string.Empty);

    /// <summary>
    /// The collector statement, with <paramref name="tableFilterSql"/> (empty for the collector itself) added as one more
    /// condition on <c>tbl</c> in the innermost query, before the joins and size functions run. The store table health read
    /// (#8806) passes the oids of the relations that reach the size floor, so a store with thousands of chunks estimates only
    /// the few that matter.
    /// </summary>
    internal static string BuildQueryText(string tableFilterSql) => @"
SELECT
    s.schema_name,
    s.table_name,
    s.heap_bytes,
    s.heap_pages,
    s.toast_bytes,
    s.index_bytes,
    s.live_tuples,
    s.dead_tuples,
    s.mods_since_analyze,
    s.last_analyzed,
    s.estimated_tuple_bytes,
    s.estimated_heap_pages,
    s.fillfactor,
    CASE WHEN s.heap_pages > s.estimated_heap_pages
         THEN ((s.heap_pages - s.estimated_heap_pages) * s.block_size)::bigint
         ELSE 0::bigint END                                              AS bloat_bytes_estimate,
    CASE WHEN s.heap_pages > 0 AND s.heap_pages > s.estimated_heap_pages
         THEN round(100 * (s.heap_pages - s.estimated_heap_pages) / s.heap_pages::numeric, 2)
         ELSE 0::numeric END                                             AS bloat_pct_estimate,
    " + /* A FOURTH way the estimate has no basis, and it has to be OR-ed in HERE rather than in the inner
       query because that is where estimated_heap_pages first exists. When every column of a table has a
       zero avg_width the tuple size computes to 0, the NULLIF guards fire, estimated_heap_pages comes back
       NULL, and the two CASE expressions above resolve to a confident 0%% bloat - an estimate presented
       as a measurement, which is the one thing this collector must never do. Probably unreachable behind
       the 1 MB size floor, but probably-unreachable is not the standard the flag is held to. */ @"
    (s.estimate_unavailable OR s.estimated_heap_pages IS NULL)      AS estimate_unavailable,
    s.alignment_bytes,
    s.pgstattuple_available,
    " + /* #12051 (V367): the table access counters of the same pg_stat_user_tables row, appended last. They join
       on the outside so the estimate arithmetic below is untouched. A table with no statistics row yields NULLs,
       which a read treats as not sampled. All eight are cumulative since the database's stats_reset and exist on
       every major this repo monitors (13 and later). idx_scan and idx_tup_fetch are NULL in pg_stat_user_tables for a table
       with no index, which is a measured zero here (#12051): a large heap with no index reads as all sequential scans, not as
       "not recorded". NULL stays for a table with no statistics row at all. */ @"
    u.seq_scan::bigint                                                   AS seq_scan,
    u.seq_tup_read::bigint                                               AS seq_tup_read,
    CASE WHEN u.relid IS NULL THEN NULL ELSE coalesce(u.idx_scan, 0)::bigint END         AS idx_scan,
    CASE WHEN u.relid IS NULL THEN NULL ELSE coalesce(u.idx_tup_fetch, 0)::bigint END    AS idx_tup_fetch,
    u.n_tup_ins::bigint                                                  AS n_tup_ins,
    u.n_tup_upd::bigint                                                  AS n_tup_upd,
    u.n_tup_del::bigint                                                  AS n_tup_del,
    u.n_tup_hot_upd::bigint                                              AS n_tup_hot_upd
FROM
(
    SELECT
        a.schema_name,
        a.table_name,
        a.heap_bytes,
        a.heap_pages,
        a.toast_bytes,
        a.index_bytes,
        a.live_tuples,
        a.dead_tuples,
        a.mods_since_analyze,
        a.last_analyzed,
        a.fillfactor,
        a.block_size,
        a.alignment_bytes,
        a.estimate_unavailable,
        a.pgstattuple_available,
        a.estimated_tuple_bytes,
        " + /* Expected pages if every live tuple were packed to the table's own fillfactor. NULLIF guards a
           zero tuple size, which a table whose columns all have zero avg_width really can produce - and
           a division by zero would fail the entire collection for the whole database, not just this row. */ @"
        ceil(
            GREATEST(a.live_tuples, 0)::numeric
            / NULLIF((a.block_size - 24) * a.fillfactor
                     / NULLIF(a.estimated_tuple_bytes * 100, 0), 0)
        )::bigint                                                        AS estimated_heap_pages
    FROM
    (
        SELECT
            b.schema_name,
            b.table_name,
            b.heap_bytes,
            b.heap_pages,
            b.toast_bytes,
            b.index_bytes,
            b.live_tuples,
            b.dead_tuples,
            b.mods_since_analyze,
            b.last_analyzed,
            b.fillfactor,
            b.block_size,
            b.alignment_bytes,
            b.estimate_unavailable,
            b.pgstattuple_available,
            " + /* The tuple the server would write: header, then the data, each padded up to MAXALIGN, plus
               the 4-byte item pointer in the page's line pointer array. */ @"
            ( 4 + b.tuple_header_bytes + b.tuple_data_bytes + (2 * b.alignment_bytes)
              - CASE WHEN b.tuple_header_bytes % b.alignment_bytes = 0
                     THEN b.alignment_bytes ELSE b.tuple_header_bytes % b.alignment_bytes END
              - CASE WHEN ceil(b.tuple_data_bytes)::int % b.alignment_bytes = 0
                     THEN b.alignment_bytes ELSE ceil(b.tuple_data_bytes)::int % b.alignment_bytes END
            )::numeric                                                   AS estimated_tuple_bytes
        FROM
        (
            SELECT
                ns.nspname                                               AS schema_name,
                tbl.relname                                              AS table_name,
                pg_relation_size(tbl.oid)::bigint                        AS heap_bytes,
                tbl.relpages::bigint                                     AS heap_pages,
                coalesce(pg_relation_size(tbl.reltoastrelid), 0)::bigint AS toast_bytes,
                pg_indexes_size(tbl.oid)::bigint                         AS index_bytes,
                MAX(tbl.reltuples)::bigint                               AS live_tuples,
                coalesce(MAX(st.n_dead_tup), 0)::bigint                  AS dead_tuples,
                coalesce(MAX(st.n_mod_since_analyze), 0)::bigint         AS mods_since_analyze,
                " + /* GREATEST ignores NULLs, which is what is wanted here rather than a hazard: whichever of
                   the manual and the automatic analyze actually happened is the later non-NULL one, and a
                   table that has only ever been autoanalyzed must not report "never analyzed". */ @"
                (GREATEST(MAX(st.last_analyze), MAX(st.last_autoanalyze)) AT TIME ZONE 'UTC') AS last_analyzed,
                coalesce(substring(array_to_string(tbl.reloptions, ' ')
                                   FROM 'fillfactor=([0-9]+)')::smallint, 100)::int AS fillfactor,
                current_setting('block_size')::int                       AS block_size,
                CASE WHEN version() ~ '64-bit|x86_64|ppc64|ia64|amd64|aarch64|arm64'
                     THEN 8 ELSE 4 END                                   AS alignment_bytes,
                (23 + CASE WHEN MAX(coalesce(sts.null_frac, 0)) > 0 OR bool_or(gen.is_virtual)
                           THEN (7 + count(att.attname)) / 8 ELSE 0 END)::int AS tuple_header_bytes,
                sum((1 - coalesce(sts.null_frac, 0)) * coalesce(sts.avg_width, 0))::numeric AS tuple_data_bytes,
                " + /* Three separate ways the estimate has no basis, collapsed into one flag the read must
                   honour: a name-typed column (pg_stats reports its width as the padded 64 bytes rather
                   than the stored text), any column with no pg_stats row at all (never analyzed, or - far
                   more likely in production - the login lacks SELECT and pg_stats filtered every row out),
                   and reltuples < 0, PG14's explicit "never analyzed" marker. */ @"
                (   bool_or(att.atttypid = 'pg_catalog.name'::regtype AND NOT gen.is_virtual)
                 OR count(sts.attname) <> count(att.attname) FILTER (WHERE NOT gen.is_virtual)
                 OR MAX(tbl.reltuples) < 0 )                             AS estimate_unavailable,
                " + /* A fourth condition - estimated_heap_pages IS NULL - is OR-ed into this column in the
                   OUTERMOST select, where that value first exists. */ @"
                EXISTS (SELECT 1 FROM pg_catalog.pg_extension AS e
                        WHERE e.extname = 'pgstattuple')                 AS pgstattuple_available
            FROM pg_catalog.pg_attribute AS att
            JOIN pg_catalog.pg_class AS tbl
              ON tbl.oid = att.attrelid
            JOIN pg_catalog.pg_namespace AS ns
              ON ns.oid = tbl.relnamespace
            LEFT JOIN pg_catalog.pg_stat_user_tables AS st
              ON st.relid = tbl.oid
            " + /* #12643: a PostgreSQL 18 virtual generated column stores no value and ANALYZE keeps no statistics for it.
               It stays in the null bitmap. to_jsonb reads attgenerated without failing on a major that lacks it. */ @"
            CROSS JOIN LATERAL (SELECT coalesce(pg_catalog.to_jsonb(att) ->> 'attgenerated', '') = 'v' AS is_virtual) AS gen
            LEFT JOIN LATERAL (SELECT s.attname, s.null_frac, s.avg_width
                               FROM pg_catalog.pg_stats AS s
                               WHERE s.schemaname = ns.nspname
                               AND   s.tablename = tbl.relname
                               AND   s.attname = att.attname
                               AND   s.inherited = false
                               OFFSET 0) AS sts
              ON true
            WHERE att.attnum > 0
              AND NOT att.attisdropped
              AND tbl.relkind IN ('r', 'm')
              AND ns.nspname NOT IN ('pg_catalog', 'information_schema')
              AND ns.nspname !~ '^pg_toast'
              AND ns.nspname !~ '^pg_temp'" + tableFilterSql + @"
            GROUP BY ns.nspname, tbl.oid, tbl.relname, tbl.relpages, tbl.reltoastrelid, tbl.reloptions
        ) AS b
    ) AS a
) AS s
LEFT JOIN pg_catalog.pg_stat_user_tables AS u
  ON u.schemaname = s.schema_name
 AND u.relname = s.table_name
WHERE s.heap_bytes >= " + MinimumHeapBytes + @"
ORDER BY (CASE WHEN s.heap_pages > s.estimated_heap_pages
               THEN (s.heap_pages - s.estimated_heap_pages) * s.block_size
               ELSE 0 END) DESC";

    public override string Name => "pg_table_bloat_stats";

    /// <summary>
    /// <c>pg_table_bloat_stats</c> shadows no <c>pg_catalog</c> object. <c>pg_catalog</c> is searched implicitly and first, and
    /// a store table named after a catalog object breaks <c>CREATE INDEX</c> with 42809 and makes unqualified reads resolve to
    /// the monitoring store's own copy. <c>CollectorTableCatalogShadowTests</c> asserts it against a live catalog.
    /// </summary>
    public override string TargetTable => "pg_table_bloat_stats";

    /// <summary>
    /// Writers only, for two independent reasons.
    /// <para><c>pg_stat_user_tables</c> reports the STANDBY's counters, not the writer's (see
    /// <see cref="PgAutovacuumStatsCollector"/>). The bloat arithmetic reads replicated catalog rows and stays right on a
    /// replica, but <c>mods_since_analyze</c> and <c>last_analyzed</c> would read as perfectly fresh on a replica that never
    /// analyzed, silencing the signal that detects the stale-statistics error.</para>
    /// <para>Bloat is a property of the shared heap, so collecting both writer and replica stores the same measurement twice
    /// under two server ids and invites a reader to average them.</para>
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsInRecovery;

    /// <summary>
    /// <c>pg_stats</c> and <c>pg_stat_user_tables</c> are scoped to the connected database and PostgreSQL has no
    /// cross-database read, so this is a fan-out. It shares <see cref="PgAutovacuumStatsCollector"/>'s hourly cadence so
    /// cause and damage line up sample for sample.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText);

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        /* Not read from the result set: the per-database loop sets CurrentDatabaseName and the connection's
           database IS the row's database. Same reasoning as PgAutovacuumStatsCollector. */
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("table_name", CollectorColumnType.Varchar),

        /* MEASURED sizes, all three - pg_relation_size and pg_indexes_size ask the filesystem. These are
           the columns a reader can trust unconditionally, and they are deliberately adjacent to the
           estimated ones so a read can show what is known beside what is inferred. */
        new CollectorColumn("heap_bytes", CollectorColumnType.BigInt),
        /* pg_class.relpages, the catalog's page count, which is what the estimate is computed AGAINST. It
           is only refreshed by VACUUM or ANALYZE, so heap_bytes and heap_pages * block_size disagreeing is
           itself a signal that the catalog is behind - a second, independent staleness check that costs
           nothing because both columns are already here. */
        new CollectorColumn("heap_pages", CollectorColumnType.BigInt),
        /* Beside the estimate, never folded into it - see the class remarks. A table whose heap is clean
           and whose TOAST is enormous is a real situation and one this collector must not hide. */
        new CollectorColumn("toast_bytes", CollectorColumnType.BigInt),
        /* What a rewrite would also have to rebuild. VACUUM FULL and pg_repack rebuild every index on the
           table, so the index footprint is part of the cost of the remedy, not background information. */
        new CollectorColumn("index_bytes", CollectorColumnType.BigInt),

        /* The counter-based pair, which needs NO width model and so survives the permissions failure that
           suppresses the estimate. dead_tuples is the narrow honest measure to fall back to; live_tuples
           is its denominator and is also the estimate's input, so a reader can see the number the
           arithmetic was fed. -1 in live_tuples is PG14+'s "never analyzed", preserved rather than floored. */
        new CollectorColumn("live_tuples", CollectorColumnType.BigInt),
        new CollectorColumn("dead_tuples", CollectorColumnType.BigInt),
        /* The trust signal for the estimate, and the reason the 81-percentage-point failure is detectable:
           width statistics can only go stale THROUGH modifications, and this counts them. Read as a ratio
           against live_tuples, not as an absolute. */
        new CollectorColumn("mods_since_analyze", CollectorColumnType.BigInt),
        /* NULL means no analyze is RECORDED by either route (#7456). The reader tells "never analyzed" apart
           by estimate_unavailable / live_tuples < 0: NULL with statistics present means PostgreSQL lost the
           record (crash recovery, immediate shutdown, pg_stat_reset), so freshness cannot be judged. */
        new CollectorColumn("last_analyzed", CollectorColumnType.Timestamp),

        /* The estimator's own inputs, stored rather than discarded, so the number can be argued with
           instead of only believed. estimated_tuple_bytes against heap_bytes/live_tuples is the whole
           estimate in two numbers, and it is what a human checks first when the answer looks wrong. */
        new CollectorColumn("estimated_tuple_bytes", CollectorColumnType.Double),
        new CollectorColumn("estimated_heap_pages", CollectorColumnType.BigInt),
        /* Not decoration: a non-default fillfactor is why the estimate and pgstattuple legitimately
           disagree (3.79% against 32.52% on a fillfactor-70 table), because the reserved space is doing
           its job rather than being wasted. A read that cannot see this cannot explain the difference. */
        new CollectorColumn("fillfactor", CollectorColumnType.Integer),

        /* THE ESTIMATE. Named *_estimate in the payload, not in the read's prose, so the qualifier cannot
           be lost between the store and the screen. */
        new CollectorColumn("bloat_bytes_estimate", CollectorColumnType.BigInt),
        new CollectorColumn("bloat_pct_estimate", CollectorColumnType.Decimal, 5, 2),
        /* Load-bearing, not advisory. TRUE means the estimate has no basis - most often because the login
           lacks SELECT on the table and pg_stats returned nothing, the state in which the estimator
           confidently reported 88.59% for a table that is really 0.50% bloated. The read must SUPPRESS the
           number when this is set, not caption it. */
        new CollectorColumn("estimate_unavailable", CollectorColumnType.Boolean),
        /* The MAXALIGN the estimate actually used, stored so a platform where the version() detection is
           wrong shows up in the data rather than skewing every row silently. */
        new CollectorColumn("alignment_bytes", CollectorColumnType.Integer),
        /* Whether the exact answer is reachable on this database at all, so the read can name the
           escalation accurately instead of suggesting a command that will fail with "function does not
           exist". Constant per database, carried per row for the same reason stats_reset is in
           pg_index_usage_stats: it makes the row self-contained rather than dependent on a join. */
        new CollectorColumn("pgstattuple_available", CollectorColumnType.Boolean),
        /* V367 (#12051): the table access counters, cumulative since the database's stats_reset and differenced
           by a read. Appended last because an ALTER on an existing store can only append. NULL on every row
           written before the rung. Only tables at or above MinimumHeapBytes are collected, so a small table's
           counters are not kept. */
        new CollectorColumn("seq_scan", CollectorColumnType.BigInt),
        new CollectorColumn("seq_tup_read", CollectorColumnType.BigInt),
        new CollectorColumn("idx_scan", CollectorColumnType.BigInt),
        new CollectorColumn("idx_tup_fetch", CollectorColumnType.BigInt),
        new CollectorColumn("n_tup_ins", CollectorColumnType.BigInt),
        new CollectorColumn("n_tup_upd", CollectorColumnType.BigInt),
        new CollectorColumn("n_tup_del", CollectorColumnType.BigInt),
        new CollectorColumn("n_tup_hot_upd", CollectorColumnType.BigInt),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                SchemaName: reader.GetString(0),
                TableName: reader.GetString(1),
                HeapBytes: Long(reader, 2),
                HeapPages: Long(reader, 3),
                ToastBytes: Long(reader, 4),
                IndexBytes: Long(reader, 5),
                /* -1 rather than 0 when absent: PG14+ reports reltuples = -1 for a table that has never
                   been analyzed, and that "unknown" is exactly what estimate_unavailable keys on. Folding
                   it to 0 would claim the table is empty. */
                LiveTuples: reader.IsDBNull(6) ? -1 : reader.GetInt64(6),
                DeadTuples: Long(reader, 7),
                ModsSinceAnalyze: Long(reader, 8),
                LastAnalyzed: reader.IsDBNull(9) ? null : reader.GetDateTime(9),
                EstimatedTupleBytes: reader.IsDBNull(10) ? 0d : Convert.ToDouble(reader.GetValue(10)),
                /* estimated_heap_pages is NULL when the NULLIF guards fired - a zero tuple size. That is
                   "could not be computed", and -1 says so without claiming the table should occupy no
                   pages, which is what 0 would mean here. estimate_unavailable is already true in every
                   case that produces it. */
                EstimatedHeapPages: reader.IsDBNull(11) ? -1 : reader.GetInt64(11),
                FillFactor: reader.IsDBNull(12) ? 100 : reader.GetInt32(12),
                BloatBytesEstimate: Long(reader, 13),
                BloatPctEstimate: reader.IsDBNull(14) ? 0m : reader.GetDecimal(14),
                EstimateUnavailable: !reader.IsDBNull(15) && reader.GetBoolean(15),
                AlignmentBytes: reader.IsDBNull(16) ? 0 : reader.GetInt32(16),
                PgstattupleAvailable: !reader.IsDBNull(17) && reader.GetBoolean(17),
                SeqScan: Nullable(reader, 18),
                SeqTupRead: Nullable(reader, 19),
                IdxScan: Nullable(reader, 20),
                IdxTupFetch: Nullable(reader, 21),
                TupIns: Nullable(reader, 22),
                TupUpd: Nullable(reader, 23),
                TupDel: Nullable(reader, 24),
                TupHotUpd: Nullable(reader, 25)));
        }

        return rows;

        static long Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? 0 : r.GetInt64(ordinal);

        static long? Nullable(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas. Every column here is a LEVEL - how big the table is now, how much of it the estimate
           thinks is waste now. The interesting reading over time is the trend across stored samples, which
           the read computes from the raw levels; differencing at collection time would throw away the
           absolute number, which is the one somebody acts on. */
        writer
            .Value(context.CurrentDatabaseName)
            .Value(row.SchemaName)
            .Value(row.TableName)
            .Value(row.HeapBytes)
            .Value(row.HeapPages)
            .Value(row.ToastBytes)
            .Value(row.IndexBytes)
            .Value(row.LiveTuples)
            .Value(row.DeadTuples)
            .Value(row.ModsSinceAnalyze)
            .Value(row.LastAnalyzed)
            .Value(row.EstimatedTupleBytes)
            .Value(row.EstimatedHeapPages)
            .Value(row.FillFactor)
            .Value(row.BloatBytesEstimate)
            .Value(row.BloatPctEstimate)
            .Value(row.EstimateUnavailable)
            .Value(row.AlignmentBytes)
            .Value(row.PgstattupleAvailable)
            .Value(row.SeqScan)
            .Value(row.SeqTupRead)
            .Value(row.IdxScan)
            .Value(row.IdxTupFetch)
            .Value(row.TupIns)
            .Value(row.TupUpd)
            .Value(row.TupDel)
            .Value(row.TupHotUpd);
    }
}
