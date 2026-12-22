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
/// Per-index usage, whether an index earns its keep (#2541).
/// <para>An unused index costs more on PostgreSQL than on SQL Server: besides write throughput and space it takes part in every <c>VACUUM</c>, so a dead
/// index on a hot table slows the maintenance that <see cref="PgAutovacuumStatsCollector"/> and <see cref="PgWraparoundStatsCollector"/> watch.</para>
///
/// <para>More than <c>idx_scan</c> is collected, because "unused" is not "droppable". Every row carries whether the index backs a constraint, is a primary key,
/// is unique, is the replica identity, is partial or an expression index, and its <c>pg_get_indexdef</c> text. See <see cref="PayloadColumns"/>.</para>
///
/// <para><c>stats_reset</c> travels with every row instead of being joined from <see cref="PgDatabaseStatsCollector"/>. <c>idx_scan</c> is cumulative since the
/// last reset, so "0 scans" means nothing without it, and a database reset an hour ago would report every index unused. It is per database, so it costs one
/// scalar subquery per cycle, and a cross-collector join cannot be relied on because <c>pg_database_stats</c> can be disabled or lack a sample in the window.</para>
///
/// <para>This census is the REPORTABLE SUBSET, a strict subset of <see cref="PgIndexBloatCollector"/>'s for the same target (#3158). The whole gap is
/// <see cref="MinimumIndexBytes"/>. <c>pg_index_bloat</c> applies no size floor and answers "how many indexes does this instance have". This one floors because
/// usage statistics for an 8 kB index are noise. <c>pg_index_bloat</c> is btree-only and still returns more rows than this all-access-method collector, because
/// one floor accounts for the whole gap, not relkind, partitioning, materialized views or schema filtering.</para>
///
/// <para>Runs once per database, since <c>pg_stat_user_indexes</c> shows only the connected database (the same constraint as <see cref="PgAutovacuumStatsCollector"/>).
/// The cadence is inherited from <c>index_object_stats</c> but daily, since "has anything scanned this index" is a structural question and an hourly sample would
/// repeat the same catalog facts and pay the fan-out connections 24 times as often.</para>
/// </summary>
public sealed class PgIndexUsageStatsCollector : PostgresCollectorDefinitionBase<PgIndexUsageStatsCollector.Row>
{
    public static PgIndexUsageStatsCollector Instance { get; } = new();

    private PgIndexUsageStatsCollector()
    {
    }

    /// <summary>
    /// Indexes at or above this size are collected. The case for dropping an unused index is write amplification, space and vacuum cleanup, which all scale with size.
    /// 64 KB is eight pages: an empty btree is one page, so the floor removes "you could reclaim 16 KB" findings without removing an index worth dropping.
    /// <para>It is a fan-out cost control. Collecting every index in every database scales with schema size on the large clusters where the fan-out is already
    /// expensive (#2468 was this shape for query_store). An INVALID index is kept regardless of size, because a failed <c>CREATE INDEX CONCURRENTLY</c>
    /// is a finding at any size: the planner will not use it while writes still maintain it.</para>
    ///
    /// <para>This floor is the entire difference from <see cref="PgIndexBloatCollector"/>'s census (#3158) and is deliberately not aligned with it.
    /// Every index only <c>pg_index_bloat</c> had was under the floor. Read #3158 before aligning the two: the answer was documentation, not a query change.</para>
    ///
    /// <para>The <c>OR NOT is_valid</c> escape has not been observed to return a row, so the arm is reasoned, not observed.</para>
    /// </summary>
    internal const long MinimumIndexBytes = 65536;

    public readonly record struct Row(
        string SchemaName,
        string TableName,
        string IndexName,
        long IndexScans,
        long TuplesRead,
        long TuplesFetched,
        long BlocksRead,
        long BlocksHit,
        long IndexBytes,
        long TableBytes,
        bool IsUnique,
        bool IsPrimaryKey,
        bool IsValid,
        bool IsReady,
        bool IsReplicaIdentity,
        bool IsPartial,
        bool IsExpression,
        bool SupportsConstraint,
        string IndexMethod,
        int ColumnCount,
        string IndexDefinition,
        DateTime? LastScan,
        DateTime? StatsReset,
        bool? IsAttached = null);

    /* VERSION FLOORS, measured against live PostgreSQL 13, 14, 15, 16, 17 and 18 rather than read out of the
       documentation, by listing the actual columns of the actual catalogs on each major. Exactly one column
       selected here has a floor:

         last_idx_scan                                     : 16+.  ABSENT on 13/14/15 — verified by running
                                                             the gated-ON form against each and getting
                                                             ERROR: column i.last_idx_scan does not exist.
                                                             That error fails the WHOLE collection, every
                                                             cycle, which is why this is substituted rather
                                                             than simply selected.

       Everything else was confirmed PRESENT on all six majors, so it is stated as checked rather than
       assumed: schemaname/relname/indexrelname/relid/indexrelid/idx_scan/idx_tup_read/idx_tup_fetch on
       pg_stat_user_indexes, idx_blks_read/idx_blks_hit on pg_statio_user_indexes, indisunique/indisprimary/
       indisvalid/indisready/indisreplident/indpred/indexprs/indnatts on pg_index, conindid on pg_constraint,
       amname on pg_am, and pg_get_indexdef()/pg_relation_size().

       last_idx_scan is substituted with a typed NULL rather than omitted, so the row SHAPE does not change
       across a mixed-version fleet — the same rule PgAutovacuumStatsCollector follows for the PG13
       insert-vacuum columns. NULL is the honest value: on PG15 the server genuinely does not know when the
       index was last scanned. A sentinel timestamp would have to be a real instant and would read as one.

       last_idx_scan is `timestamp with time zone`; AT TIME ZONE 'UTC' rather than ::timestamp, because the
       cast renders in the SESSION's TimeZone and the store contract is naive UTC.

       pg_relation_size is evaluated inside the subquery so it is computed ONCE per index rather than
       re-evaluated by the filter and the ordering. The outer WHERE reads the computed column. */
    internal static string BuildQueryText(int postgresMajorVersion)
    {
        /* relispartition on an index, PostgreSQL 10 and later: the copy of a partitioned parent's index, which DROP INDEX refuses on its own. */
        var attached = postgresMajorVersion >= 10 ? "ic.relispartition" : "false";
        var lastScan = postgresMajorVersion >= 16
            ? "(i.last_idx_scan AT TIME ZONE 'UTC')"
            : "NULL::timestamp";

        return $@"
SELECT
    s.schema_name,
    s.table_name,
    s.index_name,
    s.index_scans,
    s.tuples_read,
    s.tuples_fetched,
    s.blocks_read,
    s.blocks_hit,
    s.index_bytes,
    s.table_bytes,
    s.is_unique,
    s.is_primary_key,
    s.is_valid,
    s.is_ready,
    s.is_replica_identity,
    s.is_partial,
    s.is_expression,
    s.supports_constraint,
    s.index_method,
    s.column_count,
    s.index_definition,
    s.last_scan,
    s.stats_reset,
    s.is_attached
FROM
(
    SELECT
        i.schemaname                                                     AS schema_name,
        i.relname                                                        AS table_name,
        i.indexrelname                                                   AS index_name,
        i.idx_scan::bigint                                               AS index_scans,
        i.idx_tup_read::bigint                                           AS tuples_read,
        i.idx_tup_fetch::bigint                                          AS tuples_fetched,
        coalesce(io.idx_blks_read, 0)::bigint                            AS blocks_read,
        coalesce(io.idx_blks_hit, 0)::bigint                             AS blocks_hit,
        pg_relation_size(i.indexrelid)::bigint                           AS index_bytes,
        pg_relation_size(i.relid)::bigint                                AS table_bytes,
        x.indisunique                                                    AS is_unique,
        x.indisprimary                                                   AS is_primary_key,
        x.indisvalid                                                     AS is_valid,
        x.indisready                                                     AS is_ready,
        x.indisreplident                                                 AS is_replica_identity,
        (x.indpred IS NOT NULL)                                          AS is_partial,
        (x.indexprs IS NOT NULL)                                         AS is_expression,
        EXISTS (SELECT 1 FROM pg_catalog.pg_constraint AS con
                WHERE con.conindid = i.indexrelid)                       AS supports_constraint,
        am.amname                                                        AS index_method,
        x.indnatts::int                                                  AS column_count,
        pg_get_indexdef(i.indexrelid)                                    AS index_definition,
        {lastScan}                                                       AS last_scan,
        ((SELECT d.stats_reset FROM pg_catalog.pg_stat_database AS d
          WHERE d.datname = current_database()) AT TIME ZONE 'UTC')      AS stats_reset,
        {attached}                                                       AS is_attached
    FROM pg_catalog.pg_stat_user_indexes AS i
    JOIN pg_catalog.pg_index AS x
      ON x.indexrelid = i.indexrelid
    JOIN pg_catalog.pg_class AS ic
      ON ic.oid = i.indexrelid
    JOIN pg_catalog.pg_am AS am
      ON am.oid = ic.relam
    LEFT JOIN pg_catalog.pg_statio_user_indexes AS io
      ON io.indexrelid = i.indexrelid
) AS s
WHERE s.index_bytes >= {MinimumIndexBytes}
   OR NOT s.is_valid
ORDER BY s.index_scans ASC, s.index_bytes DESC";
    }

    public override string Name => "pg_index_usage_stats";

    /// <summary>
    /// <c>pg_index_usage_stats</c> shadows no <c>pg_catalog</c> object. <c>pg_catalog</c> is searched implicitly and FIRST, so a store table named after a catalog
    /// view breaks <c>CREATE INDEX</c> with 42809 and makes every unqualified read resolve to the monitoring store's own copy.
    /// <c>CollectorTableCatalogShadowTests</c> asserts it against a live catalog.
    /// </summary>
    public override string TargetTable => "pg_index_usage_stats";

    /// <summary>
    /// Writers only, for the reason <see cref="PgAutovacuumStatsCollector"/> is: on a standby the counters are the STANDBY's own, not the writer's.
    /// <para>An index the primary scans heavily reads <c>idx_scan = 0</c> on a replica nobody queries, and a zero here is a judgement about whether to drop.
    /// A missing answer sends someone looking, a wrong one sends them to <c>DROP INDEX</c>.</para>
    /// <para><see cref="PgBlockingCollector"/> and <see cref="PgIoStatsCollector"/> run ON standbys because the standby's numbers are the finding there.
    /// The question is whose counters answer the question being asked.</para>
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => !target.IsInRecovery;

    /// <summary>
    /// <c>pg_stat_user_indexes</c> is scoped to the connected database and PostgreSQL has no cross-database read, so this is a fan-out of one CONNECTION per
    /// database per cycle (as <see cref="PgAutovacuumStatsCollector"/>). The schedule is daily for that reason, see the class remarks.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => true;

    public override CollectorQuery BuildQuery(CollectorContext context)
        => new(BuildQueryText(context.Target.PostgresMajorVersion));

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        /* Not read from the result set: the per-database loop sets CurrentDatabaseName, and the connection's
           database IS the row's database, so it is authoritative here in a way a parsed value would not be.
           Same reasoning as PgAutovacuumStatsCollector. */
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("schema_name", CollectorColumnType.Varchar),
        new CollectorColumn("table_name", CollectorColumnType.Varchar),
        new CollectorColumn("index_name", CollectorColumnType.Varchar),
        /* The three usage counters, cumulative since stats_reset. idx_scan is the headline; the other two
           are what separates a useful index from a badly-shaped one. An index with a huge tuples_read and a
           small tuples_fetched is being scanned widely and returning little - a candidate for a better
           definition rather than for a DROP, which is a different finding with a different fix. */
        new CollectorColumn("index_scans", CollectorColumnType.BigInt),
        new CollectorColumn("tuples_read", CollectorColumnType.BigInt),
        new CollectorColumn("tuples_fetched", CollectorColumnType.BigInt),
        /* From pg_statio_user_indexes. These accrue on WRITES as well as reads, which is what makes them
           worth carrying next to idx_scan: an index with zero scans and millions of block hits is being
           maintained by the write path and read by nobody, and that is the cost being paid stated in the
           server's own units rather than inferred from the index's size. */
        new CollectorColumn("blocks_read", CollectorColumnType.BigInt),
        new CollectorColumn("blocks_hit", CollectorColumnType.BigInt),
        /* index_bytes is what a DROP reclaims. table_bytes is beside it so the read can express the index
           as a share of its table - an unused index bigger than the table it indexes reads very differently
           from one that is 1% of it, and neither number alone says which this is. */
        new CollectorColumn("index_bytes", CollectorColumnType.BigInt),
        new CollectorColumn("table_bytes", CollectorColumnType.BigInt),

        /* Everything from here down exists so a read can say what an index CANNOT be dropped for. This is
           the substance of the collector, not metadata around it: idx_scan = 0 is one fact, and on its own
           it produces advice that breaks schemas.

           is_unique / is_primary_key / supports_constraint : dropping it drops the CONSTRAINT. A unique
               index backing a UNIQUE or PRIMARY KEY constraint enforces correctness whether or not the
               planner ever chooses it for a scan, and idx_scan does not count constraint enforcement - a
               uniqueness check is not a scan of the kind this counter increments. So the single most
               common "unused index" on any schema is one that must never be dropped, and nothing in the
               usage counters can tell you so.
           is_replica_identity : dropping it breaks logical replication of UPDATE and DELETE for the table.
           is_partial / is_expression : these read as unused when the planner cannot MATCH them, which is a
               different condition with a different fix. index_definition is carried so a human can tell
               "nobody needs this" from "the predicate no longer matches how the query is written".
           is_valid / is_ready : an invalid index is a failed CREATE INDEX CONCURRENTLY. The planner will
               not use it, so it reports zero scans forever, while writes still maintain it - the one case
               where "unused" and "drop it" genuinely coincide, and it is invisible without this column. */
        new CollectorColumn("is_unique", CollectorColumnType.Boolean),
        new CollectorColumn("is_primary_key", CollectorColumnType.Boolean),
        new CollectorColumn("is_valid", CollectorColumnType.Boolean),
        new CollectorColumn("is_ready", CollectorColumnType.Boolean),
        new CollectorColumn("is_replica_identity", CollectorColumnType.Boolean),
        new CollectorColumn("is_partial", CollectorColumnType.Boolean),
        new CollectorColumn("is_expression", CollectorColumnType.Boolean),
        new CollectorColumn("supports_constraint", CollectorColumnType.Boolean),
        /* btree/hash/gin/gist/brin/spgist. A GIN index's idx_scan means something different from a btree's,
           and a BRIN index is small by construction so the size argument for dropping it barely applies. */
        new CollectorColumn("index_method", CollectorColumnType.Varchar),
        new CollectorColumn("column_count", CollectorColumnType.Integer),
        /* The full definition, so the read can show what the index actually IS. This is what turns
           "gadget_partial_idx is unused" into a decision somebody can make without opening psql. */
        new CollectorColumn("index_definition", CollectorColumnType.Varchar),
        /* NULL on PG15 and below - the server does not record it. On 16+ it is the difference between "never
           scanned since the reset" and "last scanned in March", which is the distinction that decides
           whether a zero is evidence of anything. */
        new CollectorColumn("last_scan", CollectorColumnType.Timestamp),
        /* The denominator for every counter in the row. NULL means no reset was RECORDED (#7456). It is the
           ordinary state, but it does not prove the counters run back to the start of the statistics system:
           crash recovery and an immediate shutdown discard them without writing a reset, and from PG15 the
           column then stays NULL. The read has to say so, and has to watch the counter itself fall. */
        new CollectorColumn("stats_reset", CollectorColumnType.Timestamp),
        /* True when the index is attached to a partitioned index of the parent table. NULL in rows collected before the column existed. */
        new CollectorColumn("is_attached", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                SchemaName: reader.GetString(0),
                TableName: reader.GetString(1),
                IndexName: reader.GetString(2),
                IndexScans: Long(reader, 3),
                TuplesRead: Long(reader, 4),
                TuplesFetched: Long(reader, 5),
                BlocksRead: Long(reader, 6),
                BlocksHit: Long(reader, 7),
                IndexBytes: Long(reader, 8),
                TableBytes: Long(reader, 9),
                IsUnique: Bool(reader, 10),
                IsPrimaryKey: Bool(reader, 11),
                IsValid: Bool(reader, 12),
                IsReady: Bool(reader, 13),
                IsReplicaIdentity: Bool(reader, 14),
                IsPartial: Bool(reader, 15),
                IsExpression: Bool(reader, 16),
                SupportsConstraint: Bool(reader, 17),
                IndexMethod: reader.IsDBNull(18) ? string.Empty : reader.GetString(18),
                ColumnCount: reader.IsDBNull(19) ? 0 : reader.GetInt32(19),
                IndexDefinition: reader.IsDBNull(20) ? string.Empty : reader.GetString(20),
                /* Genuinely nullable, both of them, and NULL means something specific in each case:
                   last_scan is NULL on PG15 and below (not recorded) and on 16+ for an index never scanned
                   since the counters were reset; stats_reset is NULL until the first reset ever. A -1
                   sentinel is not available to a timestamp and a zero date would read as a real instant. */
                LastScan: reader.IsDBNull(21) ? null : reader.GetDateTime(21),
                StatsReset: reader.IsDBNull(22) ? null : reader.GetDateTime(22),
                IsAttached: reader.IsDBNull(23) ? null : reader.GetBoolean(23)));
        }

        return rows;

        /* The counters are NOT NULL in the catalog, so a NULL here would be a shape change rather than a
           value: 0 is the correct reading of "absent" for a cumulative count that has never moved. This is
           the opposite choice from PgDatabaseStatsCollector, where the columns really can be NULL and the
           NULL has to survive the differencing. */
        static long Long(DbDataReader r, int ordinal) => r.IsDBNull(ordinal) ? 0 : r.GetInt64(ordinal);

        static bool Bool(DbDataReader r, int ordinal) => !r.IsDBNull(ordinal) && r.GetBoolean(ordinal);
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas stored. The counters are cumulative and are stored RAW, so every window stays
           recomputable at read time and there is no delta state to fall out of step with the samples - the
           same rule PgIoStatsCollector and PgDatabaseStatsCollector follow. It also means the read can
           answer both questions the data supports: the lifetime count ("never scanned since the reset") and
           the windowed one ("not scanned in the last 30 days"), which is the more useful of the two and is
           only available because the store keeps history the server does not. */
        writer
            .Value(context.CurrentDatabaseName)
            .Value(row.SchemaName)
            .Value(row.TableName)
            .Value(row.IndexName)
            .Value(row.IndexScans)
            .Value(row.TuplesRead)
            .Value(row.TuplesFetched)
            .Value(row.BlocksRead)
            .Value(row.BlocksHit)
            .Value(row.IndexBytes)
            .Value(row.TableBytes)
            .Value(row.IsUnique)
            .Value(row.IsPrimaryKey)
            .Value(row.IsValid)
            .Value(row.IsReady)
            .Value(row.IsReplicaIdentity)
            .Value(row.IsPartial)
            .Value(row.IsExpression)
            .Value(row.SupportsConstraint)
            .Value(row.IndexMethod)
            .Value(row.ColumnCount)
            .Value(row.IndexDefinition)
            .Value(row.LastScan)
            .Value(row.StatsReset)
            .Value(row.IsAttached);
    }
}
