/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// One Top-Queries-by-Duration grid row — the viewer copy of Lite's <c>QueryStatsRow</c>
/// (LocalDataService.QueryStats.cs). A (database, query_hash, host_object) group's summed deltas +
/// min/max spreads over the window, with the latest captured query text. Numeric members stay in the
/// store's units (microseconds for CPU/duration, KB for grants); the display properties convert,
/// mirroring Lite's grid. <see cref="LastExecutionTime"/>/<see cref="CreationTime"/> are the SQL
/// SERVER's local wall clock (dm_exec_query_stats), NOT UTC — shown raw (no naive-UTC-to-local
/// conversion, matching the absorbed top-50 grid this replaces). <see cref="HasQueryPlan"/> is a cheap
/// presence flag from the read (bool_or over the group) that gates the grid's Query Plan column; the full
/// query_plan_xml is fetched on demand by <see cref="ViewerDataService.GetQueryStatsPlanXmlAsync"/>, so a
/// multi-KB plan never rides in every grid row (Lite's HasQueryPlan gating pattern, sourced from the store).
/// </summary>
public sealed class ViewerQueryStatsRow : QueryTagRowBase
{
    public string DatabaseName { get; set; } = "";
    /// <summary>#7725: true for a row from a database the server no longer lists. The ranking puts the databases the server still lists
    /// first and fills what the limit leaves from the dropped ones, which carry this mark (the Top Procedures grid's rule).</summary>
    public bool IsDropped { get; set; }
    /// <summary>#7725: what the grid's database cell shows: the name, with " (dropped)" after a database the server no longer lists.</summary>
    public string DatabaseDisplay => DroppedDatabaseMark.Display(DatabaseName, IsDropped);
    public string QueryHash { get; set; } = "";
    public DateTime? LastExecutionTime { get; set; }
    public DateTime? CreationTime { get; set; }
    public string LastExecutionTimeLocal => ViewerDataService.FormatServerClock(LastExecutionTime);
    public string CreationTimeLocal => ViewerDataService.FormatServerClock(CreationTime);
    public long TotalExecutions { get; set; }
    public long TotalCpuUs { get; set; }
    public long TotalElapsedUs { get; set; }
    public long? TotalLogicalReads { get; set; }
    public long? TotalRows { get; set; }
    public long? TotalLogicalWrites { get; set; }
    public long? TotalPhysicalReads { get; set; }
    public long? TotalSpills { get; set; }
    public int? MinDop { get; set; }
    public int? MaxDop { get; set; }
    /* #5329: null on the hourly route. The rollup keeps min/max of per-collection deltas (sums over many
       executions), not the per-execution extremes the raw route reads, so showing them would be a wrong number. */
    public long? MinCpuUs { get; set; }
    public long? MaxCpuUs { get; set; }
    public long? MinElapsedUs { get; set; }
    public long? MaxElapsedUs { get; set; }
    public long? MinPhysicalReads { get; set; }
    public long? MaxPhysicalReads { get; set; }
    public long? MinRows { get; set; }
    public long? MaxRows { get; set; }
    public long? MinGrantKb { get; set; }
    public long? MaxGrantKb { get; set; }
    public long? MinUsedGrantKb { get; set; }
    public long? MaxUsedGrantKb { get; set; }
    public long? MinIdealGrantKb { get; set; }
    public long? MaxIdealGrantKb { get; set; }
    public long? MinReservedThreads { get; set; }
    public long? MaxReservedThreads { get; set; }
    public long? MinUsedThreads { get; set; }
    public long? MaxUsedThreads { get; set; }
    public long? TotalClrUs { get; set; }
    public long? MinSpills { get; set; }
    public long? MaxSpills { get; set; }
    public long? PlanGenerationNum { get; set; }
    public double? WorkerTimePerSecond { get; set; }
    public string QueryPlanHash { get; set; } = "";
    public string SqlHandle { get; set; } = "";
    public string PlanHandle { get; set; } = "";
    public string QueryText { get; set; } = "";
    /// <summary>True when the collector captured a query_plan_xml for this (database, query_hash) —
    /// gates the grid's Query Plan column (the full plan is fetched on demand, not carried here).</summary>
    public bool HasQueryPlan { get; set; }

    /// <summary>#2012 stage 2: the statement's hosting module (<c>schema.object</c>) captured at
    /// collection from dm_exec_sql_text.objectid; null for ad-hoc/prepared text and for rows
    /// collected before the column existed. Part of the group key, so same-hash statements hosted
    /// by different procs (INSERT...EXEC) land in separate rows.</summary>
    public string? HostObjectName { get; set; }

    /* #1568 module attribution (read-time stitch of query_stats.sql_handle -> procedure_stats): the
       matched procedure/function/trigger's identity, or empty when this statement is ad hoc. */
    public string ModuleObjectName { get; set; } = "";
    public string ModuleSchemaName { get; set; } = "";
    public string ModuleDatabaseName { get; set; } = "";

    /// <summary>Grid "Module" column: the collection-time <see cref="HostObjectName"/> when present
    /// (#2012 stage 2 — authoritative, resolved on the monitored server), else the #1568 sql_handle
    /// stitch's <c>database.schema.object</c> for older rows, else the literal <c>ad hoc</c>.</summary>
    public string ModuleName =>
        !string.IsNullOrEmpty(HostObjectName)
            ? $"{DatabaseName}.{HostObjectName}"
            : string.IsNullOrEmpty(ModuleObjectName)
                ? "ad hoc"
                : $"{ModuleDatabaseName}.{ModuleSchemaName}.{ModuleObjectName}";

    /// <summary>True when this row carries a plan_handle — gates the grid's "Fetch Live Plan" context item (the
    /// live-cache fetch is keyed on plan_handle, distinct from the stored query_plan_xml "View Plan" opens).</summary>
    public bool HasLivePlanHandle => !string.IsNullOrEmpty(PlanHandle);

    /// <summary>True when this row can have its ACTUAL plan captured — it carries the query text plus the
    /// stored-row key (query_hash) the service re-executes by. Gates the grid's "Get Actual Plan" context item;
    /// only Top Queries rows define it, so the Query Store / Top Procedures rows that SHARE this menu fall back
    /// to disabled (their FallbackValue). Mirrors Lite, whose "Get Actual Plan" lives on the query-stats grid.</summary>
    public bool CanGetActualPlan => !string.IsNullOrEmpty(QueryText) && !string.IsNullOrEmpty(QueryHash);
    public double TotalCpuMs => TotalCpuUs / 1000.0;
    public double TotalElapsedMs => TotalElapsedUs / 1000.0;
    public double AvgCpuMs => TotalExecutions > 0 ? TotalCpuMs / TotalExecutions : 0;
    public double AvgElapsedMs => TotalExecutions > 0 ? TotalElapsedMs / TotalExecutions : 0;
    public double? AvgReads => TotalLogicalReads is null ? null : TotalExecutions > 0 ? (double)TotalLogicalReads.Value / TotalExecutions : 0;
    public double? MinCpuMs => MinCpuUs is null ? null : MinCpuUs / 1000.0;
    public double? MaxCpuMs => MaxCpuUs is null ? null : MaxCpuUs / 1000.0;
    public double? MinElapsedMs => MinElapsedUs is null ? null : MinElapsedUs / 1000.0;
    public double? MaxElapsedMs => MaxElapsedUs is null ? null : MaxElapsedUs / 1000.0;
    // total_clr_time is stored in microseconds (like worker/elapsed time)
    public double? TotalClrMs => TotalClrUs / 1000.0;
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The <c>module</c> CTE of <see cref="TopQueriesSql"/> (#1568 module attribution): one <c>procedure_stats</c> identity per ranked
    /// <c>sql_handle</c>. Its own constant so a live test can run it against a stand-in <c>ranked</c> CTE (#8549).
    /// $1 server_id, $2 the window start (the read's own lower bound); reads <c>ranked.sql_handle</c>.
    /// </summary>
    public static readonly string TopQueriesModuleCte = """
        module AS MATERIALIZED (
            /* #1568 module attribution: one procedure_stats identity per sql_handle (latest
               collection_time wins) so a statement whose sql_handle matches a cached
               procedure/function/trigger inherits its db.schema.object and the query_stats row never
               fans out. Both stores persist the SAME normalized CONVERT(varchar(130), ..., 1) handle
               text, so the join key lines up; unmatched -> ad hoc. MATERIALIZED so the page joins to one run of it, not one per ranked row.
               #6804: only the handles of the ranked groups, and no upper bound on the newest row. A handle whose newest row is older
               than the window still names its module, which a bound would turn into 'ad hoc' (#7256: the newest row over all history).
               #8549: this was a ROW_NUMBER over every row of the ranked handles (a sort), then a hash aggregate joined back to the
               whole table, which a planner with 10x-high group estimates ran as a hash join over every row of the server: on a
               field store, 4.2 million rows read twice, 14.0 s of a 17.1 s statement. Now the newest row of each handle is found
               in the RECENT rows first (collection_time >= the window start, no upper bound): a handle with any row since the window
               start has its newest row there, so the answer is the same, and the recent rows are a few chunks, not the server.
               Only the handles with no recent row take the read over the older history (collection_time < the window start), and
               that read is limited to them and gated by an EXISTS, so with none of them it reads nothing. A handle with no row at all
               (an ad hoc statement) can only be proved absent by reading the history, because this table has no (server_id,
               sql_handle) index (#4247 dropped it for its WAL cost); that read is one filtered aggregate pass, with no join back
               to the server. Each winner's row is then fetched by a LATERAL probe of idx_procedure_stats_time (server_id,
               collection_time) with ORDER BY collection_id DESC LIMIT 1, a nested loop the planner cannot turn into a hash join
               over the table. The tie-break is the row collected last (the higher collection_id), the rule Lite's module lookup
               uses; the ROW_NUMBER left a tie unspecified. A module whose newest row has NULL names answers NULL, as before. Both
               columns of the time key are NOT NULL, so no NULL ordering applies.
               idx_procedure_stats_time is part of the schema, not the tuning pass, so every store has it.
               #8549: the answer is read only for a group with no host_object_name (ViewerQueryStatsRow.ModuleName shows the host when the
               group has one, so nothing reads this answer for it). And once a collector names the host of every statement that has one,
               the column is NULL only when dm_exec_sql_text.objectid is NULL, an ad hoc or prepared statement, which has no procedure_stats
               row. A query_stats row of this server with a host_object_name in the hour before the window start proves the build collecting
               then fills the column. Builds only move forward, so every row in the window came from such a build, a NULL host there is ad
               hoc, and this lookup can only answer 'no module': it reads nothing. With no such row in that hour (a server with only ad hoc
               statements, or a store whose column is newer than that) it reads as before. The probe reads query_stats, which every reader
               can see; the schema version table is owner-only. Both times are naive UTC.
               On a field store the two reads over procedure_stats were 10.15 s of an 11.35 s cold statement, to keep nothing for 25 ad hoc
               handles.
               #10434: the probe is the newest such row by idx_query_stats_time (server_id, collection_time), read backward from the window
               start, so it stops at the first row it finds. As an EXISTS it was planned for any matching row, which the planner took as a
               sequential scan of the chunk holding the hour: it read every server's rows from the chunk's start to the first match, 12,911
               pages in a lab store and more on a store with more servers. */
            WITH handles AS MATERIALIZED (
                SELECT DISTINCT sql_handle
                FROM ranked
                WHERE sql_handle IS NOT NULL
                AND   sql_handle <> ''
                AND   host_object_name IS NULL
                AND   (
                          SELECT q.collection_time
                          FROM query_stats AS q
                          WHERE q.server_id = $1
                          AND   q.collection_time >= $2 - interval '1 hour'
                          AND   q.collection_time < $2
                          AND   q.host_object_name IS NOT NULL
                          ORDER BY q.collection_time DESC
                          LIMIT 1
                      ) IS NULL
            ),
            recent AS MATERIALIZED (
                SELECT
                    sql_handle,
                    MAX(collection_time) AS newest
                FROM procedure_stats
                WHERE server_id = $1
                AND   collection_time >= $2
                AND   EXISTS (SELECT 1 FROM handles)
                AND   sql_handle IN (SELECT sql_handle FROM handles)
                GROUP BY sql_handle
            ),
            missing AS MATERIALIZED (
                SELECT h.sql_handle
                FROM handles AS h
                WHERE NOT EXISTS (SELECT 1 FROM recent AS r WHERE r.sql_handle = h.sql_handle)
            ),
            older AS MATERIALIZED (
                SELECT
                    sql_handle,
                    MAX(collection_time) AS newest
                FROM procedure_stats
                WHERE server_id = $1
                AND   collection_time < $2
                AND   sql_handle IN (SELECT sql_handle FROM missing)
                AND   EXISTS (SELECT 1 FROM missing)
                GROUP BY sql_handle
            )
            SELECT
                w.sql_handle,
                p.object_name,
                p.schema_name,
                p.database_name
            FROM
            (
                SELECT sql_handle, newest FROM recent
                UNION ALL
                SELECT sql_handle, newest FROM older
            ) AS w
            CROSS JOIN LATERAL
            (
                SELECT
                    ps.object_name,
                    ps.schema_name,
                    ps.database_name
                FROM procedure_stats AS ps
                WHERE ps.server_id = $1
                AND   ps.collection_time = w.newest
                AND   ps.sql_handle = w.sql_handle
                ORDER BY ps.collection_id DESC
                LIMIT 1
            ) AS p
        )
        """;

    /// <summary>
    /// The Top-Queries-by-Duration read — Lite's <c>GetTopQueriesByCpuAsync</c> (despite the name it
    /// ranks by summed <c>delta_elapsed_time</c>, matching the grid's default TotalElapsedMs-descending
    /// sort) ported to Postgres against <c>v_query_stats</c> (the view resolves the #1767 payload
    /// dimensions, so the text/plan columns read the same as they did inline). Group by
    /// (database_name, query_hash, host_object_name) over the window (#2012 stage 2 — the host object
    /// splits same-hash statements hosted by different procs, e.g. INSERT...EXEC callers; SQL GROUP BY
    /// treats NULLs as equal so ad-hoc rows still collapse), sum the deltas + carry the min/max spreads,
    /// fetch each group's latest non-null query text with ONE lookup for every ranked group (#5309),
    /// constrained to the group's own host object, drop WAITFOR shells (over-fetch by 5 as Lite's
    /// <c>LIMIT top + 5</c> → filter → <c>LIMIT top</c> does, and refill while the page is short and more
    /// candidates exist, #5313), and cap at top.
    /// Viewer deviations from Lite: (1) Postgres <c>SUM(bigint)</c> is numeric, so each summed aggregate
    /// is CAST back to bigint for the typed GetInt64 readers (MIN/MAX of bigint stay bigint, no cast);
    /// (2) Lite's server-local <c>last_execution_time</c> staleness filter and its utcOffsetMinutes
    /// parameter are dropped (the viewer has no per-server UTC offset; the delta HAVING already excludes
    /// plans that never ran in the window); (3) the text lookup fetches only query_text; the collected
    /// query_plan_xml is not carried per row (it can be multi-KB) — instead a bool_or presence test rides
    /// back as has_query_plan to gate the grid's Query Plan column, and the plan itself is
    /// fetched on demand by <see cref="GetQueryStatsPlanXmlAsync"/>. The flag answers "the server had a plan
    /// for this row", which is what the on-demand fetch can act on; it has never promised the fetch will
    /// find content, since a digest can outlive the dimension row the GC pruned.
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 top, $5 database filter, $6 the candidate
    /// limit (#5313: top + 5 first, larger on a refill round), $7 the databases to leave out (#7725: the ones the server dropped; NULL
    /// leaves out none).
    /// </summary>
    public static readonly string TopQueriesSql = $"""
        WITH winners AS MATERIALIZED (
            /* #8549 pass 1 of 2: rank every group of the window on NARROW columns, as the MCP reader's TopQueriesSql does (#5226). The
               wide row below (forty aggregates, a plan flag and the newest text pick) shares one GROUP BY with the ranking when it is
               built in the same pass, so a busy server's hash aggregate over hundreds of thousands of groups carried that row for every
               group and spilled to disk (95,272 temp blocks, about 745 MB, on a field store's day window: 8.3 s at the worst call).
               Here the pass keeps only the grouping key and the ranking sum; pass 2 builds the wide row for the survivors. Everything
               that decides which groups exist or survive is the shipped statement's, unchanged: the window, the database filters, the
               tag join, the grouping key, the HAVING and the ordering with its tie-break, so the same groups win in the same order. */
            SELECT
                database_name AS win_database_name,
                query_hash AS win_query_hash,
                host_object_name AS win_host_object_name
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 7)}
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_hash, host_object_name
            HAVING SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0
            ORDER BY SUM(delta_elapsed_time) DESC, database_name, query_hash, host_object_name
            /* #5313: $6 is the candidate limit, not a fixed over-fetch of five. The caller starts at top plus five and, when the
               WAITFOR trim below leaves fewer than top rows while more candidates exist, asks again with a
               larger $6 (TopFill, at most three rounds). The final LIMIT stays $4. */
            LIMIT $6
        ),
        ranked AS MATERIALIZED (
            /* #8549 pass 2 of 2: the wide row, built only for pass 1's winners over the same window. The rows come from the winners'
               query hashes through idx_query_stats_server_hash_time (server_id, query_hash, collection_time) where a store has it, the
               way the MCP reader's pass 2 reads them (#8570); the equality is plain, so a hash two winners share is read once, and it
               cannot match a NULL hash, so the second arm reads the NULL-hash rows, and only when a winner has one. The join stays the
               exact NULL-safe match, so every group and figure is what the single pass produced. The COALESCE equality is only the
               hashable pre-filter: PostgreSQL cannot hash an IS NOT DISTINCT FROM, so alone it would nested-loop every row against every
               winner. */
            SELECT
                database_name,
                query_hash,
                MAX(last_execution_time) AS last_execution_time,
                MAX(creation_time) AS creation_time,
                CAST(SUM(delta_execution_count) AS bigint) AS total_executions,
                CAST(SUM(delta_worker_time) AS bigint) AS total_cpu_us,
                CAST(SUM(delta_elapsed_time) AS bigint) AS total_elapsed_us,
                CAST(SUM(delta_logical_reads) AS bigint) AS total_reads,
                CAST(SUM(delta_rows) AS bigint) AS total_rows,
                CAST(SUM(delta_logical_writes) AS bigint) AS total_writes,
                CAST(SUM(delta_physical_reads) AS bigint) AS total_physical_reads,
                CAST(SUM(delta_spills) AS bigint) AS total_spills,
                MIN(min_dop) AS min_dop,
                MAX(max_dop) AS max_dop,
                MIN(min_worker_time) AS min_worker_time,
                MAX(max_worker_time) AS max_worker_time,
                MIN(min_elapsed_time) AS min_elapsed_time,
                MAX(max_elapsed_time) AS max_elapsed_time,
                MIN(min_physical_reads) AS min_physical_reads,
                MAX(max_physical_reads) AS max_physical_reads,
                MIN(min_rows) AS min_rows,
                MAX(max_rows) AS max_rows,
                MIN(min_grant_kb) AS min_grant_kb,
                MAX(max_grant_kb) AS max_grant_kb,
                MIN(min_spills) AS min_spills,
                MAX(max_spills) AS max_spills,
                MAX(query_plan_hash) AS query_plan_hash,
                MAX(sql_handle) AS sql_handle,
                MAX(plan_handle) AS plan_handle,
                MIN(min_used_grant_kb) AS min_used_grant_kb,
                MAX(max_used_grant_kb) AS max_used_grant_kb,
                MIN(min_ideal_grant_kb) AS min_ideal_grant_kb,
                MAX(max_ideal_grant_kb) AS max_ideal_grant_kb,
                MIN(min_reserved_threads) AS min_reserved_threads,
                MAX(max_reserved_threads) AS max_reserved_threads,
                MIN(min_used_threads) AS min_used_threads,
                MAX(max_used_threads) AS max_used_threads,
                MAX(total_clr_time) AS total_clr_time,
                MAX(plan_generation_num) AS plan_generation_num,
                MAX(CAST(delta_worker_time AS double precision) / NULLIF(sample_interval_seconds, 0) / 1000.0) AS worker_time_per_second,
                /* A digest means the plan lives in query_plan_dim (#1767), so presence is testable
                   without resolving it. Deliberately the base table here, not v_query_stats: this
                   CTE aggregates the whole window and needs only a presence flag, and reading the
                   resolving view would make Postgres join the plan dimension per row to evaluate
                   it (it can drop an unreferenced unique join, but the COALESCE references it).
                   The latest_text lookup below resolves the text from the dimension itself, for the newest row of each group only.

                   The third term is the capped rows (#3392), and it needs no cap literal to find
                   them: DATALENGTH of a NULL plan is NULL, so a non-null query_plan_xml_bytes
                   means the server HAD a plan for this row, and a row with a size but neither an
                   inline plan nor a digest is one the size cap declined. Those are exactly the rows
                   the backlog goes back for, and GetQueryStatsPlanXmlAsync reads it. */
                bool_or(query_plan_xml IS NOT NULL OR query_plan_digest IS NOT NULL OR query_plan_xml_bytes IS NOT NULL) AS has_query_plan,
                /* #8136: the group's newest text-bearing row, picked in this one pass over the window so latest_text below
                   is a lookup on the capped rows and not a second read of the window. The pick is a MAX over a byte key
                   that sorts the way the lookup used to: collection_time first (timestamp_send is its microseconds,
                   big-endian, positive for any collection date), then collection_id (the row collected last wins a tie;
                   int8send of a positive id), then the row's text as a flag byte and payload: 0x00 and the inline text
                   when the row carries one (pre-dimension rows only; v_query_stats' COALESCE prefers it), else 0x01 and
                   the 32-byte digest. Only rows that carry a text or a digest take part, which is the row the view
                   gives a text for. A MAX keeps one value per group and has a combine step, so the aggregate stays
                   partial and parallel; an ordered array aggregate here lost both and ran slower than the second scan. ByteaMaxSql
                   writes the MAX in the form PostgreSQL 16 and 17 run too, which have no max(bytea) (#9802). */
                {ByteaMaxSql.LatestTextKey("q.")} AS latest_text_key,
                host_object_name
            FROM
            (
                SELECT * FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   query_hash IN (SELECT win_query_hash FROM winners)
                UNION ALL
                SELECT * FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
                AND   query_hash IS NULL
                AND   EXISTS (SELECT 1 FROM winners WHERE win_query_hash IS NULL)
            ) AS q
            JOIN winners AS w
                ON  COALESCE(q.query_hash, '') = COALESCE(w.win_query_hash, '')
                AND q.database_name IS NOT DISTINCT FROM w.win_database_name
                AND q.query_hash IS NOT DISTINCT FROM w.win_query_hash
                AND q.host_object_name IS NOT DISTINCT FROM w.win_host_object_name
            GROUP BY database_name, query_hash, host_object_name
        ),
        latest_text AS MATERIALIZED (
            /* #5309, #8136: the representative text of EVERY ranked group, resolved for the capped rows only. ranked
               carries each group's newest text-bearing row out of the window's one pass (latest_text_key: 8 bytes of
               time, 8 of collection id, a flag byte at offset 16, then the payload from byte 18), so this reads at most
               $6 rows and the dimension: the inline text when that row has one (flag 0x00, pre-dimension rows only),
               else its digest (flag 0x01) resolved from query_text_dim, the rule v_query_stats' COALESCE gives.
               A digest resolves here unless its dimension row is missing, which the collector allows (#7419: a
               fact row is committed before its dimension row, and a failed dimension write is not retried);
               orphans and fallback_text below cover that key the way the lookup did. The group's own host object
               keeps one caller's text from labelling another's (#2012). MATERIALIZED, because the join to it below is
               NULL-safe (IS NOT DISTINCT FROM), which PostgreSQL cannot hash: left plain it is inlined into a nested
               loop and re-run per ranked row. */
            SELECT
                k.database_name,
                k.query_hash,
                k.host_object_name,
                COALESCE(CASE WHEN get_byte(k.latest_text_key, 16) = 0 THEN convert_from(substring(k.latest_text_key FROM 18), 'UTF8') END, d.query_text) AS query_text
            FROM ranked AS k
            LEFT JOIN query_text_dim AS d ON d.digest = CASE WHEN get_byte(k.latest_text_key, 16) = 1 THEN substring(k.latest_text_key FROM 18) END
        ),
        orphans AS MATERIALIZED (
            /* #7419: the collector commits a fact row whose text digest has no dimension row (the dimension write follows
               the facts, and a failed one is not retried), so a pick can carry a digest the dimension cannot resolve.
               These are the capped rows whose pick did not resolve: a key that has a pick but no text. */
            SELECT k.database_name, k.query_hash, k.host_object_name
            FROM ranked AS k
            JOIN latest_text AS t
                ON  t.database_name IS NOT DISTINCT FROM k.database_name
                AND t.query_hash IS NOT DISTINCT FROM k.query_hash
                AND t.host_object_name IS NOT DISTINCT FROM k.host_object_name
            WHERE k.latest_text_key IS NOT NULL
            AND   t.query_text IS NULL
        ),
        fallback_text AS MATERIALIZED (
            /* The lookup latest_text replaced, run for the orphan keys only: the newest row of each whose inline text or
               dimension row exists, the rule v_query_stats' COALESCE gives. The EXISTS over orphans is an init plan that
               gates the window scan (a one-time filter in the plan), so with no orphans the window is not read at all;
               with one, this reads the window for that key's rows, as every read did before #8136. MATERIALIZED for
               the same reason latest_text is. */
            SELECT
                l.database_name,
                l.query_hash,
                l.host_object_name,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM
            (
                SELECT DISTINCT ON (q.database_name, q.query_hash, q.host_object_name)
                    q.database_name,
                    q.query_hash,
                    q.host_object_name,
                    q.query_text,
                    q.query_text_digest
                FROM query_stats AS q
                JOIN orphans AS o
                    ON  COALESCE(q.query_hash, '') = COALESCE(o.query_hash, '')
                    AND q.database_name IS NOT DISTINCT FROM o.database_name
                    AND q.query_hash IS NOT DISTINCT FROM o.query_hash
                    AND q.host_object_name IS NOT DISTINCT FROM o.host_object_name
                WHERE q.server_id = $1
                AND   q.collection_time > $2
                AND   q.collection_time <= $3
                AND   EXISTS (SELECT 1 FROM orphans)
                AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                ORDER BY q.database_name, q.query_hash, q.host_object_name, q.collection_time DESC, q.collection_id DESC
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        {TopQueriesModuleCte},
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.last_execution_time,
            r.creation_time,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_reads,
            r.total_rows,
            r.total_writes,
            r.total_physical_reads,
            r.total_spills,
            r.min_dop,
            r.max_dop,
            r.min_worker_time,
            r.max_worker_time,
            r.min_elapsed_time,
            r.max_elapsed_time,
            r.min_physical_reads,
            r.max_physical_reads,
            r.min_rows,
            r.max_rows,
            r.min_grant_kb,
            r.max_grant_kb,
            r.min_spills,
            r.max_spills,
            r.query_plan_hash,
            r.sql_handle,
            r.plan_handle,
            r.min_used_grant_kb,
            r.max_used_grant_kb,
            r.min_ideal_grant_kb,
            r.max_ideal_grant_kb,
            r.min_reserved_threads,
            r.max_reserved_threads,
            r.min_used_threads,
            r.max_used_threads,
            r.total_clr_time,
            r.plan_generation_num,
            r.worker_time_per_second,
            COALESCE(t.query_text, f.query_text) AS query_text,
            r.has_query_plan,
            m.object_name AS module_object_name,
            m.schema_name AS module_schema_name,
            m.database_name AS module_database_name,
            r.host_object_name,
            /* #5313: candidates the ranking produced (last column), so the caller can tell a short page that
               has more candidates behind it from one that has run out. Every earlier ordinal is unchanged. */
            ROW_NUMBER() OVER (ORDER BY r.total_elapsed_us DESC, r.database_name, r.query_hash, r.host_object_name) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_text AS t
            ON  t.database_name IS NOT DISTINCT FROM r.database_name
            AND t.query_hash IS NOT DISTINCT FROM r.query_hash
            AND t.host_object_name IS NOT DISTINCT FROM r.host_object_name
        LEFT JOIN fallback_text AS f
            ON  f.database_name IS NOT DISTINCT FROM r.database_name
            AND f.query_hash IS NOT DISTINCT FROM r.query_hash
            AND f.host_object_name IS NOT DISTINCT FROM r.host_object_name
        LEFT JOIN module AS m ON m.sql_handle = r.sql_handle
        WHERE COALESCE(t.query_text, f.query_text) IS NULL OR COALESCE(t.query_text, f.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.total_elapsed_us DESC, r.database_name, r.query_hash, r.host_object_name
        LIMIT $4
        )
        /* The candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed still reports it (an empty page used to read as exhausted). page_ord is NULL on that
           row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM ranked) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>
    /// #9164: <see cref="TopQueriesSql"/> with its ranking pass (pass 1) read from the hourly host rollup, and (#10434) its second pass, the
    /// wide row of the winners, read from the same units (<see cref="TopQueriesHostHourlyRankedSql"/>), so every column of the page is the
    /// raw statement's answer. The winners have to come out the same, so the ranking sums every raw row exactly once: the whole hours
    /// <c>[$8, $9)</c> from the rollup (its sums count the interval-honest rows), the zero-interval rows of those hours from raw (restart rows
    /// are rare, and raw's sum counts them), and the two edges, <c>(start, $8)</c> and <c>[$9, end]</c>, from raw. Binds $1 to $7 as
    /// <see cref="TopQueriesSql"/> does, then $8 the first whole hour and $9 the end of the last. A property, not a field, so it never reads
    /// the raw statement before that field has run.
    /// </summary>
    internal static string TopQueriesHostHourlySql => BuildTopQueriesHostHourlySql(TopQueriesSql);

    private static string BuildTopQueriesHostHourlySql(string raw)
    {
        const string rankedMarker = "ranked AS MATERIALIZED (";
        var tailAt = raw.IndexOf(rankedMarker, StringComparison.Ordinal);
        if (!raw.TrimStart().StartsWith("WITH winners AS MATERIALIZED (", StringComparison.Ordinal) || tailAt < 0 || tailAt != raw.LastIndexOf(rankedMarker, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("The raw top-queries statement no longer starts with its winners step and carries its ranked step exactly once.");
        }

        var unitFilters = $"""
                AND   ($5::text[] IS NULL OR database_name = ANY($5))
               {DatabaseFilter.ExcludeClause("database_name", 7)}
                /*TAG:hash:query_hash*/
            """;
        var head = $"""
            WITH units AS MATERIALIZED (
                /* The whole hours of the window, from the hourly host rollup: the interval-honest rows' sums. */
                SELECT database_name, query_hash, host_object_name, total_executions AS executions, total_elapsed_us AS elapsed
                FROM collect.query_stats_host_hourly
                WHERE server_id = $1
                AND   bucket >= $8
                AND   bucket < $9
            {unitFilters}
                UNION ALL
                /* The edges of the window, every row of them, one arm each (#11966): (start, $8) and [$9, end]. $8 < $9, so no raw row
                   falls in both arms, and the winners step sums the units of a key whichever arm they came from. */
                SELECT database_name, query_hash, host_object_name, SUM(delta_execution_count), SUM(delta_elapsed_time)
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time < $8
            {unitFilters}
                GROUP BY database_name, query_hash, host_object_name
                UNION ALL
                SELECT database_name, query_hash, host_object_name, SUM(delta_execution_count), SUM(delta_elapsed_time)
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time >= $9
                AND   collection_time <= $3
            {unitFilters}
                GROUP BY database_name, query_hash, host_object_name
                UNION ALL
                /* The zero-interval rows of the whole hours, which the rollup's sums leave out and raw's sum counts (the partial restart-row index serves it). */
                SELECT database_name, query_hash, host_object_name, SUM(delta_execution_count), SUM(delta_elapsed_time)
                FROM query_stats
                WHERE server_id = $1
                AND   collection_time >= $8
                AND   collection_time < $9
                AND   sample_interval_seconds = 0
            {unitFilters}
                GROUP BY database_name, query_hash, host_object_name
            ),
            winners AS MATERIALIZED (
                /* Pass 1 of the raw statement over the units: the same groups, the same HAVING, the same order with its tie-break. */
                SELECT
                    database_name AS win_database_name,
                    query_hash AS win_query_hash,
                    host_object_name AS win_host_object_name
                FROM units
                GROUP BY database_name, query_hash, host_object_name
                HAVING SUM(executions) > 0 OR SUM(elapsed) > 0
                ORDER BY SUM(elapsed) DESC, database_name, query_hash, host_object_name
                LIMIT $6
            ),
            """ + "\n        ";
        const string latestTextMarker = "latest_text AS MATERIALIZED (";
        var latestTextAt = raw.IndexOf(latestTextMarker, StringComparison.Ordinal);
        if (latestTextAt < tailAt || latestTextAt != raw.LastIndexOf(latestTextMarker, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("The raw top-queries statement no longer carries its latest_text step exactly once, after its ranked step.");
        }

        return head + TopQueriesHostHourlyRankedSql() + raw[latestTextAt..];
    }

    /// <summary>
    /// #10434: the ranked step (pass 2, the winners' wide row) of <see cref="TopQueriesHostHourlySql"/>, built from units the way pass 1 ranks:
    /// the whole hours <c>[$8, $9)</c> from the hourly host rollup, and from raw only what the rollup leaves out of the raw statement's
    /// answer, the two edges <c>(start, $8)</c> and <c>[$9, end]</c> and the zero-interval rows of the whole hours. The raw statement reads
    /// every row of the winners over the window instead, by the winners' hashes in index order, which cold read about as many pages as
    /// the raw ranking pass itself. A rollup row holds the interval-honest rows' sums, minimums and maximums and the observations (newest
    /// execution, peak CPU rate, newest text) over every row; the raw units aggregate every row (<see cref="QueryStatsHostHourly.EveryRowAggregate"/>),
    /// as the raw statement does, so the zero-interval rows the rollup's sums and bounds leave out come back in. The units fold with the
    /// build's own rule (<see cref="QueryStatsHostHourly.FoldOver"/>): sums add, minimums and maximums combine, the text key takes the newest.
    /// The rollup has no plan flag, so <c>has_query_plan</c> is one probe per winner on idx_query_stats_server_hash_time over the window,
    /// the raw statement's <c>bool_or</c> over the same rows. The columns are the raw ranked step's, by name, for the steps after it.
    /// </summary>
    private static string TopQueriesHostHourlyRankedSql()
    {
        var wide = QueryStatsHostHourly.ValueColumns.Where(c => c.Name is not ("raw_rows" or "digests")).ToArray();
        var unitColumns = string.Join(", ", wide.Select(c => c.Name));
        var rawColumns = string.Join(",\n                    ", wide.Select(c => $"{QueryStatsHostHourly.EveryRowAggregate(c)} AS {c.Name}"));
        var foldedColumns = string.Join(",\n                    ", wide.Select(c => $"{QueryStatsHostHourly.FoldOver(c, "u.")} AS {c.Name}"));
        return $"""
            ranked AS MATERIALIZED (
                SELECT
                    g.*,
                    CASE WHEN g.query_hash IS NULL
                         THEN EXISTS (SELECT 1 FROM query_stats AS p
                                      WHERE p.server_id = $1 AND p.query_hash IS NULL AND p.collection_time > $2 AND p.collection_time <= $3
                                      AND p.database_name IS NOT DISTINCT FROM g.database_name AND p.host_object_name IS NOT DISTINCT FROM g.host_object_name
                                      AND (p.query_plan_xml IS NOT NULL OR p.query_plan_digest IS NOT NULL OR p.query_plan_xml_bytes IS NOT NULL))
                         ELSE EXISTS (SELECT 1 FROM query_stats AS p
                                      WHERE p.server_id = $1 AND p.query_hash = g.query_hash AND p.collection_time > $2 AND p.collection_time <= $3
                                      AND p.database_name IS NOT DISTINCT FROM g.database_name AND p.host_object_name IS NOT DISTINCT FROM g.host_object_name
                                      AND (p.query_plan_xml IS NOT NULL OR p.query_plan_digest IS NOT NULL OR p.query_plan_xml_bytes IS NOT NULL))
                    END AS has_query_plan
                FROM
                (
                    SELECT
                        u.database_name,
                        u.query_hash,
                        u.host_object_name,
                        {foldedColumns}
                    FROM
                    (
                        SELECT database_name, query_hash, host_object_name, {unitColumns}
                        FROM collect.query_stats_host_hourly
                        WHERE server_id = $1
                        AND   bucket >= $8
                        AND   bucket < $9
                        AND   ($5::text[] IS NULL OR database_name = ANY($5))
                        UNION ALL
                        SELECT database_name, query_hash, host_object_name,
                        {rawColumns}
                        FROM query_stats
                        WHERE server_id = $1
                        AND   collection_time > $2
                        AND   collection_time < $8
                        AND   ($5::text[] IS NULL OR database_name = ANY($5))
                        GROUP BY database_name, query_hash, host_object_name
                        UNION ALL
                        SELECT database_name, query_hash, host_object_name,
                        {rawColumns}
                        FROM query_stats
                        WHERE server_id = $1
                        AND   collection_time >= $9
                        AND   collection_time <= $3
                        AND   ($5::text[] IS NULL OR database_name = ANY($5))
                        GROUP BY database_name, query_hash, host_object_name
                        UNION ALL
                        SELECT database_name, query_hash, host_object_name,
                        {rawColumns}
                        FROM query_stats
                        WHERE server_id = $1
                        AND   collection_time >= $8
                        AND   collection_time < $9
                        AND   sample_interval_seconds = 0
                        AND   ($5::text[] IS NULL OR database_name = ANY($5))
                        GROUP BY database_name, query_hash, host_object_name
                    ) AS u
                    JOIN winners AS w
                        ON  COALESCE(u.query_hash, '') = COALESCE(w.win_query_hash, '')
                        AND u.database_name IS NOT DISTINCT FROM w.win_database_name
                        AND u.query_hash IS NOT DISTINCT FROM w.win_query_hash
                        AND u.host_object_name IS NOT DISTINCT FROM w.win_host_object_name
                    GROUP BY u.database_name, u.query_hash, u.host_object_name
                ) AS g
            ),

            """;
    }

    /// <summary>Grid cell preview cap for query/SQL text (single line).</summary>
    public const int CellTextCap = 160;

    /// <summary>Tooltip cap for query/SQL text — enough to read, not a 40 KB balloon.</summary>
    public const int TooltipTextCap = 4000;

    /// <summary>Default page size for the Top-Queries / Top-Procedures / Query-Store grids (Lite's top-50).</summary>
    public const int TopQueriesPageSize = 50;

    /// <summary>
    /// The top query-stats groups for one server over [<paramref name="startUtc"/>,
    /// <paramref name="endUtc"/>], pre-sorted by total elapsed time descending (the grid's default sort).
    ///
    /// <para>#4231 stage 3: routes to Raw or the hourly rollup exactly as the MCP reader's
    /// <c>DarlingDataReader.GetTopQueriesByCpuRoutedAsync</c> does — the tier decided over
    /// <see cref="RollupCoverage.For"/>'s legacy pair, Daily clamped to Hourly (out of scope for this lane).
    /// An hourly-routed page carries only what the rollup has: <c>host_object_name</c>/
    /// <c>module_*</c> are empty, and the reads/writes/physical-reads/rows/spill/DOP/grant/thread/CLR columns the rollup
    /// keeps no copy of are NULL on the row (#5329), so the grid shows them blank instead of a false 0 — the same
    /// disclosure the MCP payload's <c>tier_used</c>/<c>precision_note</c> make (null, never 0). When the io hourly rollup (<see cref="IoHourlyCoversWindow"/>) reaches the window's start, the page reads it instead and fills logical reads, physical reads and logical writes from its sums (#5329). An hourly-routed page
    /// also stops BEFORE <paramref name="endUtc"/> (a bucket is stamped at its start, so an end on the hour
    /// does not add the hour that begins there). Use
    /// <see cref="GetTopQueriesByCpuTierAsync"/> to also learn which tier answered.</para>
    /// </summary>
    public async Task<List<ViewerQueryStatsRow>> GetTopQueriesByCpuAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top = TopQueriesPageSize, IReadOnlyList<string>? databaseNames = null, QueryTagFilter? tags = null, CancellationToken cancellationToken = default)
    {
        var (rows, _) = await GetTopQueriesByCpuTierAsync(serverId, startUtc, endUtc, top, databaseNames, tags, cancellationToken);
        return rows;
    }

    /// <summary>#4231 stage 3: <see cref="GetTopQueriesByCpuAsync"/>'s routed form, also returning which tier
    /// answered ("raw" or "hourly") — the Queries-tab header suffix reads this.</summary>
    public async Task<(List<ViewerQueryStatsRow> Rows, string Tier)> GetTopQueriesByCpuTierAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top = TopQueriesPageSize, IReadOnlyList<string>? databaseNames = null, QueryTagFilter? tags = null, CancellationToken cancellationToken = default)
    {
        var read = await GetTopQueriesByCpuRoutedAsync(serverId, startUtc, endUtc, top, databaseNames, tags, cancellationToken);
        return (read.Rows, read.Tier);
    }

    /// <summary>#5329: <see cref="GetTopQueriesByCpuTierAsync"/> with the window's real edges: an hourly-routed read also
    /// answers <see cref="ViewerRoutedRead{TRow}.HourlyEdgesNote"/> (<see cref="HourlyEdgesNote"/>), the text the MCP tool
    /// puts in its precision note; a raw read answers none.</summary>
    public async Task<ViewerRoutedRead<ViewerQueryStatsRow>> GetTopQueriesByCpuRoutedAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top = TopQueriesPageSize, IReadOnlyList<string>? databaseNames = null, QueryTagFilter? tags = null, CancellationToken cancellationToken = default)
    {
        var read = await GetTopQueriesByCpuRoutedUntaggedAsync(serverId, startUtc, endUtc, top, databaseNames, tags, cancellationToken);
        await LabelTagsAsync(serverId, QueryTagReadJoin.HashKind, read.Rows, r => r.QueryHash, cancellationToken);
        return read;
    }

    /// <summary>#8549: the tier the Top Queries grid reads for a window starting at <paramref name="startUtc"/>, as of
    /// <paramref name="now"/>: Raw or Hourly (the Daily route is clamped to Hourly, as the MCP reader's twin does), decided over
    /// the store's rollup availability and coverage. The grid and the slicer above it both ask here, so the strip never reads a
    /// tier the grid below it did not.</summary>
    internal async Task<(RollupAvailability Rollups, RollupCoverage Coverage, RetentionTier Tier)> ResolveQueryStatsTierAsync(
        DateTime now, DateTime startUtc, CancellationToken cancellationToken)
    {
        var (rollups, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var routedTier = RetentionTierRouter.Resolve(
            now, startUtc, rollups.QueryGrainHourly, dailyAvailable: false,
            coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
        if (routedTier == RetentionTier.Daily)
        {
            routedTier = RetentionTier.Hourly;
        }

        return (rollups, coverage, routedTier);
    }

    private async Task<ViewerRoutedRead<ViewerQueryStatsRow>> GetTopQueriesByCpuRoutedUntaggedAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top, IReadOnlyList<string>? databaseNames, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #7725 (the Top Procedures grid's order): with no database chosen, the databases the server still lists rank first, with the
           dropped ones excluded in the statement ($7 raw, $6 hourly), so a dropped database's rows never push out a listed row. What the
           limit leaves is filled from the dropped databases, ranked the same way and marked IsDropped (the grid shows "(dropped)"). A
           database the user names is read as asked, and an unknown set (no recent snapshot) leaves out nothing. The window is anchored
           as the Procedures read anchors it. */
        var now = DateTime.UtcNow;
        var databases = await CurrentDatabaseScope.NarrowAsync(
            _dataSource, serverId, DatabaseFilter.Of(databaseNames), nowUtc: now, asOfUtc: endUtc < now ? endUtc : null,
            windowStartUtc: startUtc, logger: ViewerStoreLogger.Instance, cancellationToken: cancellationToken);
        var leftOut = DatabasesLeftOut.Distinct(databases.ExcludedNames);

        var (rollups, coverage, routedTier) = await ResolveQueryStatsTierAsync(now, startUtc, cancellationToken);

        var read = routedTier == RetentionTier.Hourly
            ? await GetTopQueriesByCpuHourlyAsync(rollups, coverage, serverId, startUtc, endUtc, top, databaseNames, databases, tags, cancellationToken)
            : new ViewerRoutedRead<ViewerQueryStatsRow>(await GetTopQueriesByCpuRawAsync(serverId, startUtc, endUtc, top, databaseNames, databases, tags, cancellationToken), "raw", null);

        if (leftOut is { Count: > 0 } && read.Rows.Count < top)
        {
            var fillTop = top - read.Rows.Count;
            var leftOutNames = leftOut.ToList();
            var fill = routedTier == RetentionTier.Hourly
                ? (await GetTopQueriesByCpuHourlyAsync(rollups, coverage, serverId, startUtc, endUtc, fillTop, leftOutNames, DatabaseFilter.All, tags, cancellationToken)).Rows
                : await GetTopQueriesByCpuRawAsync(serverId, startUtc, endUtc, fillTop, leftOutNames, DatabaseFilter.All, tags, cancellationToken);
            if (fill.Count > 0)
            {
                foreach (var row in fill)
                {
                    row.IsDropped = true;
                }

                read = read with { Rows = [.. read.Rows, .. fill] };
            }
        }

        return read;
    }

    /// <summary>#4231 stage 3: the hourly-rollup arm — builds its FROM clause ONLY through
    /// <see cref="RollupCoverage.StitchedRelationSql"/> (never a literal rollup name), groups by
    /// <c>(database_name, query_hash)</c> (the rollup has no host_object_name), and resolves each row's
    /// <c>query_text</c> with a follow-up lookup mirroring <see cref="DarlingDataReader"/>'s MCP twin.</summary>
    private async Task<ViewerRoutedRead<ViewerQueryStatsRow>> GetTopQueriesByCpuHourlyAsync(
        RollupAvailability rollups, RollupCoverage coverage, int serverId, DateTime startUtc, DateTime endUtc, int top,
        IReadOnlyList<string>? databaseNames, DatabaseFilter databases, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #5329: when the io hourly rollup reaches the window's start, read it instead of the interval rollup (it
           carries every column the interval one does) and fill reads, physical reads and writes from its three sums.
           Otherwise today's route and today's blank columns. The io view is named only through StitchedRelationSql
           (it has no successor, so that answers just its own relation). */
        var useIo = IoHourlyCoversWindow(rollups, coverage, TimescaleSupport.QueryStatsIoHourlyView, startUtc);
        /* #10226: a read that is not on the io route names the io hourly too where the interval hourly alone serves the window and the io hourly
           reaches as far back into it (RollupCoverage.IoServedHourlyFor); its columns and rows stay the stitched shape's. */
        var answeringView = useIo ? TimescaleSupport.QueryStatsIoHourlyView : coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, startUtc);
        var fromClause = coverage.StitchedRelationSql(answeringView, "f", startUtc, RollupCoverage.StitchTier.Hourly);
        /* #5329: bound the read at the materialization ceiling of the relation that answers the window's END, as the
           service's twin does (RollupCoverage.HourlyEndCeiling); null = no bound. */
        var ceiling = coverage.HourlyEndCeiling(answeringView, startUtc);
        var sql = QueryTagReadJoin.Apply(BuildTopQueriesHourlySql(fromClause, withIo: useIo, ceiling: ceiling), serverId, tags);
        /* #5329: the first bucket THIS server holds in the window, from the same per-server probe the service's tools run
           (RollupCoverage.GetHourlyFirstBucketAsync), beside the grid read. The store-wide floor belongs to the oldest
           server, so a server added later would otherwise get no start edge. */
        var firstBucketTask = coverage.GetHourlyFirstBucketAsync(
            _dataSource, answeringView, serverId, startUtc, endUtc, ceiling, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

        var ranked = new List<(string Database, string QueryHash, long TotalExecutions, long TotalCpuUs, long TotalElapsedUs, long? Reads, long? PhysicalReads, long? Writes)>();
        List<ViewerQueryStatsRow> rows;
        try
        {
            /* #10111: a 30 day window groups hundreds of thousands of (database, query hash) pairs, and at the default 4MB of work
               memory the Finalize HashAggregate over them spills (65 batches, 175MB of disk in the lab). The same 64MB the fleet
               collection-health reads use (raised to 64MB for this read's own transaction only, never lowered) holds it in one batch: 1.64 s to 1.27 s,
               the same rows. Not higher: at 128MB the lab planner left the parallel plan and the read took 2.5 s.
               The scope holds only the ranked read: it is disposed as soon as that reader closes, so the connection is not left idle in a
               transaction through the text read and the row building. */
            await using (var workMemScope = await CollectionHealthRollupSupport.OpenWorkMemReadAsync(
                _dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken)))
            {
                /* The parallel setting, lower-only (CollectionHealthRollupSupport.TopQueriesParallelTupleCostSql): the planner over-counts the rows through the Gather. */
                await workMemScope.LowerTopQueriesParallelTupleCostAsync(ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken));
                await using (var command = workMemScope.CreateCommand(sql))
                {
                    command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
                    AddServerWindowParameters(command, serverId, startUtc, endUtc);
                    command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
                    command.Parameters.Add(DatabaseFilterParameter(databaseNames));
                    command.Parameters.Add(databases.ExcludeParameter());
                    AddHourlyCeilingParameter(command, ceiling);
                    await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
                    while (await reader.ReadAsync(cancellationToken))
                    {
                        ranked.Add((
                            reader.IsDBNull(0) ? "" : reader.GetString(0),
                            reader.IsDBNull(1) ? "" : reader.GetString(1),
                            reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                            reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                            reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                            useIo && !reader.IsDBNull(5) ? reader.GetInt64(5) : null,
                            useIo && !reader.IsDBNull(6) ? reader.GetInt64(6) : null,
                            useIo && !reader.IsDBNull(7) ? reader.GetInt64(7) : null));
                    }
                }
            }
            /* Walk finding D15: ONE statement for every ranked row's text. This was one v_query_stats statement per row
               (50 sequential round trips per load, each planned on its own), which on a 7 day window over a network was
               most of the load. */
            var texts = await ReadHourlyQueryTextsAsync(serverId, ranked.Select(r => r.Database).ToArray(), ranked.Select(r => r.QueryHash).ToArray(), cancellationToken);
            rows = new List<ViewerQueryStatsRow>(ranked.Count);
            for (var i = 0; i < ranked.Count; i++)
            {
                var r = ranked[i];
                var queryText = texts[i];

                rows.Add(new ViewerQueryStatsRow
                {
                    DatabaseName = r.Database,
                    QueryHash = r.QueryHash,
                    TotalExecutions = r.TotalExecutions,
                    TotalCpuUs = r.TotalCpuUs,
                    TotalElapsedUs = r.TotalElapsedUs,
                    /* #5329: from the io rollup's sums when it covers the window, else null (blank, never 0). */
                    TotalLogicalReads = r.Reads,
                    TotalPhysicalReads = r.PhysicalReads,
                    TotalLogicalWrites = r.Writes,
                    /* #5329: MinCpuUs, MaxCpuUs, MinElapsedUs and MaxElapsedUs stay null here. */
                    QueryText = queryText,
                    /* #4231 stage 3: the rollup has no host_object_name column. */
                    HostObjectName = null,
                });
            }
        }
        catch
        {
            /* #5329: the probe is no longer wanted, so observe its fault (never throw it over this one): otherwise one failure logs twice. */
            await ObserveAsync(firstBucketTask);
            throw;
        }

        var firstBucket = await firstBucketTask;
        return new ViewerRoutedRead<ViewerQueryStatsRow>(rows, "hourly", HourlyEdgesNote(startUtc, endUtc, firstBucket, ceiling), useIo, firstBucket);
    }

    /// <summary>The hourly arm's text lookup for every ranked row in one statement (walk finding D15; it was one statement per row).
    /// Each (database, query hash) key takes the text of its newest row that has one, from <c>v_query_stats</c> (the view resolves
    /// the #1767 dimension), exactly as the per-row lookup it replaces did; a key with no text is simply absent from the answer.
    /// $1 server_id, $2 database names, $3 query hashes (parallel arrays), answered as (ordinal, query_text).</summary>
    internal const string HourlyTextBatchSql = """
        SELECT k.ord, t.query_text
        FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS k(database_name, query_hash, ord)
        CROSS JOIN LATERAL
        (
            SELECT v.query_text
            FROM v_query_stats AS v
            WHERE v.server_id = $1
            AND   v.database_name = k.database_name
            AND   v.query_hash = k.query_hash
            AND   v.query_text IS NOT NULL
            ORDER BY v.collection_time DESC
            LIMIT 1
        ) AS t
        """;

    /// <summary>One <see cref="HourlyTextBatchSql"/> round trip: the text per ranked row, in the same order, "" where none.</summary>
    internal async Task<string[]> ReadHourlyQueryTextsAsync(int serverId, string[] databases, string[] hashes, CancellationToken cancellationToken)
    {
        var texts = new string[databases.Length];
        Array.Fill(texts, "");
        if (databases.Length == 0)
        {
            return texts;
        }

        await using var command = _dataSource.CreateCommand(HourlyTextBatchSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = databases });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = hashes });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (!reader.IsDBNull(1))
            {
                texts[(int)reader.GetInt64(0) - 1] = reader.GetString(1);
            }
        }

        return texts;
    }

    /// <summary>#5329: the three columns the io hourly rollups add, appended to the Top Procedures hourly arm's select list
    /// (positions 5, 6 and 7) when the io view is the relation: logical reads, physical reads and logical writes. The Top Queries
    /// arm appends <see cref="QueryIoFloatSumsSelectSql"/>.</summary>
    internal const string IoSumsSelectSql = """
        ,
            CAST(SUM(logical_reads_sum) AS bigint) AS total_logical_reads,
            CAST(SUM(physical_reads_sum) AS bigint) AS total_physical_reads,
            CAST(SUM(logical_writes_sum) AS bigint) AS total_logical_writes
        """;

    /// <summary>#10111: <see cref="IoSumsSelectSql"/>'s three columns for the Top Queries hourly arm, at the same positions and under
    /// the same names, added up in double precision as <see cref="BuildTopQueriesHourlySql"/>'s other sums are.</summary>
    internal const string QueryIoFloatSumsSelectSql = """
        ,
            CAST(SUM(CAST(logical_reads_sum AS double precision)) AS bigint) AS total_logical_reads,
            CAST(SUM(CAST(physical_reads_sum AS double precision)) AS bigint) AS total_physical_reads,
            CAST(SUM(CAST(logical_writes_sum AS double precision)) AS bigint) AS total_logical_writes
        """;

    /// <summary>The hourly-rollup arm's SQL over <paramref name="fromClause"/>. A rollup bucket is stamped at
    /// its START, so the window end is EXCLUSIVE (<c>bucket &lt; $3</c>), and (#5329) a known materialization
    /// <paramref name="ceiling"/> adds <c>bucket &lt; $7</c> (see <see cref="HourlyCeilingSql"/>; $6 is the dropped-database exclusion, #7725): a range whose To is 14:00 sums the
    /// hours up to 13:00-14:00 and does not add the 14:00-15:00 hour that only begins at the end. (The raw arm
    /// stamps a sample when it was taken, so it keeps <c>&lt;=</c> on <c>collection_time</c>.) Split out so a
    /// test can read the text.
    /// <para>#10111: the rollup's sum columns are numeric, and every sum here adds them as double precision. A wide window groups
    /// hundreds of thousands of (database, query hash) pairs, and a float sum is one machine addition per row into eight bytes of
    /// state where a numeric sum is arbitrary-precision arithmetic. A double holds every whole number up to 2^53 (9,007,199,254,740,992) exactly, so a
    /// group whose total is at or under 2^53 gets the numeric sum's own value, in whatever order its rows are added: that is about 285
    /// years of microseconds. A total above 2^53 is rounded to the nearest double, 15 to 16 significant digits. The casts back to
    /// bigint keep the reader's column types.</para>
    /// <para>#10111: the order ends in <c>database_name, query_hash</c>, as the raw routes' orders do, so a tie on the boundary of the page
    /// picks the same rows on every run and under any plan (the NULL hash sorts last).</para></summary>
    internal static string BuildTopQueriesHourlySql(string fromClause, bool withIo = false, DateTime? ceiling = null) => $"""
        SELECT
            database_name,
            query_hash,
            CAST(SUM(CAST(execution_count_sum AS double precision)) AS bigint) AS total_executions,
            CAST(SUM(CAST(worker_time_sum AS double precision)) AS bigint) AS total_cpu_us,
            CAST(SUM(CAST(elapsed_time_sum AS double precision)) AS bigint) AS total_elapsed_us{(withIo ? QueryIoFloatSumsSelectSql : "")}
        FROM {fromClause}
        WHERE server_id = $1
        AND   bucket >= $2
        AND   bucket < $3{HourlyCeilingSql(ceiling, 7)}
        AND   ($5::text[] IS NULL OR database_name = ANY($5)){DatabaseFilter.ExcludeClause("database_name", 6)}
        /*TAG:hash:query_hash*/
        GROUP BY database_name, query_hash
        HAVING (SUM(CAST(execution_count_sum AS double precision)) > 0 OR SUM(CAST(elapsed_time_sum AS double precision)) > 0)
        ORDER BY SUM(CAST(elapsed_time_sum AS double precision)) DESC, database_name, query_hash
        LIMIT $4
        """;

    /// <summary>The Raw-tier read, unchanged — what <see cref="GetTopQueriesByCpuAsync"/> ran before #4231
    /// stage 3 added the hourly arm.</summary>
    private async Task<List<ViewerQueryStatsRow>> GetTopQueriesByCpuRawAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top, IReadOnlyList<string>? databaseNames, DatabaseFilter databases, QueryTagFilter? tags, CancellationToken cancellationToken)
    {
        /* #9164: a window with whole hours the hourly host rollup holds ranks them from the rollup (pass 1 only) and reads raw for
           the edges. The answer is the raw answer, row for row; a hole in the rollup, or a store below V287, reads the statement below. */
        if (QueryStatsHostHourly.PlanMid(startUtc, endUtc, DateTime.UtcNow) is var (midStart, midEnd))
        {
            var routed = await TryReadTopQueriesHostHourlyAsync(serverId, startUtc, endUtc, top, databaseNames, databases, tags, midStart, midEnd, cancellationToken);
            if (routed is not null)
            {
                return routed;
            }
        }

        /* #5313: the WAITFOR trim can leave the page short; TopFill asks again with a larger candidate limit ($6)
           while more candidates exist, under its bound. */
        return await TopFill.RunAsync(top, async candidates =>
        {
        await using var command = _dataSource.CreateCommand(QueryTagReadJoin.Apply(TopQueriesSql, serverId, tags));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = candidates });
        command.Parameters.Add(databases.ExcludeParameter());
        return await ReadTopQueriesPageAsync(command, cancellationToken);
        });
    }

    /// <summary>
    /// #9164: the Raw-tier read for a window with whole hours the hourly host rollup holds, or null when the read must run
    /// <see cref="TopQueriesSql"/>: a store without the rollup (below V287), or an hour of the mid the rollup does not hold whole anywhere but at
    /// the end (<see cref="QueryStatsHostHourly.UsableMidEndAsync"/>). Hours at the end that the tick has not built yet move to the raw edge. The
    /// coverage check and the statement run in one repeatable-read transaction, so a build or a late row between them cannot change what the check
    /// answered.
    /// </summary>
    private async Task<List<ViewerQueryStatsRow>?> TryReadTopQueriesHostHourlyAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int top, IReadOnlyList<string>? databaseNames, DatabaseFilter databases, QueryTagFilter? tags,
        DateTime midStart, DateTime midEnd, CancellationToken cancellationToken)
    {
        await using var connection = await _dataSource.OpenConnectionAsync(ViewerReadScope.Effective(cancellationToken));
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        if (await QueryStatsHostHourly.UsableMidEndAsync(connection, transaction, serverId, midStart, midEnd, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken) is not DateTime usableEnd)
        {
            return null;
        }

        var sql = QueryTagReadJoin.Apply(TopQueriesHostHourlySql, serverId, tags);
        return await TopFill.RunAsync(top, async candidates =>
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds };
            AddServerWindowParameters(command, serverId, startUtc, endUtc);
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = candidates });
            command.Parameters.Add(databases.ExcludeParameter());
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(midStart, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(usableEnd, DateTimeKind.Unspecified) });
            return await ReadTopQueriesPageAsync(command, cancellationToken);
        });
    }

    /// <summary>Reads the rows of a <see cref="TopQueriesSql"/> page, or of its host-hourly twin (the same columns), and the candidate count that rides on a row of its own.</summary>
    private static async Task<(List<ViewerQueryStatsRow> Rows, int CandidateCount)> ReadTopQueriesPageAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var rows = new List<ViewerQueryStatsRow>();
        var candidateCount = 0;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            /* #5313: the count rides on a row of its own too; page_ord (46) is NULL on that one, so it is not a page row. */
            candidateCount = reader.IsDBNull(47) ? 0 : Convert.ToInt32(reader.GetValue(47), System.Globalization.CultureInfo.InvariantCulture);
            if (reader.IsDBNull(46))
            {
                continue;
            }

            rows.Add(new ViewerQueryStatsRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryHash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                LastExecutionTime = reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                CreationTime = reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                TotalExecutions = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TotalCpuUs = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                TotalElapsedUs = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                TotalLogicalReads = reader.IsDBNull(7) ? 0 : reader.GetInt64(7),
                TotalRows = reader.IsDBNull(8) ? 0 : reader.GetInt64(8),
                TotalLogicalWrites = reader.IsDBNull(9) ? 0 : reader.GetInt64(9),
                TotalPhysicalReads = reader.IsDBNull(10) ? 0 : reader.GetInt64(10),
                TotalSpills = reader.IsDBNull(11) ? 0 : reader.GetInt64(11),
                MinDop = reader.IsDBNull(12) ? 0 : (int)reader.GetInt64(12),
                MaxDop = reader.IsDBNull(13) ? 0 : (int)reader.GetInt64(13),
                MinCpuUs = reader.IsDBNull(14) ? 0 : reader.GetInt64(14),
                MaxCpuUs = reader.IsDBNull(15) ? 0 : reader.GetInt64(15),
                MinElapsedUs = reader.IsDBNull(16) ? 0 : reader.GetInt64(16),
                MaxElapsedUs = reader.IsDBNull(17) ? 0 : reader.GetInt64(17),
                MinPhysicalReads = reader.IsDBNull(18) ? 0 : reader.GetInt64(18),
                MaxPhysicalReads = reader.IsDBNull(19) ? 0 : reader.GetInt64(19),
                MinRows = reader.IsDBNull(20) ? 0 : reader.GetInt64(20),
                MaxRows = reader.IsDBNull(21) ? 0 : reader.GetInt64(21),
                MinGrantKb = reader.IsDBNull(22) ? 0 : reader.GetInt64(22),
                MaxGrantKb = reader.IsDBNull(23) ? 0 : reader.GetInt64(23),
                MinSpills = reader.IsDBNull(24) ? 0 : reader.GetInt64(24),
                MaxSpills = reader.IsDBNull(25) ? 0 : reader.GetInt64(25),
                QueryPlanHash = reader.IsDBNull(26) ? "" : reader.GetString(26),
                SqlHandle = reader.IsDBNull(27) ? "" : reader.GetString(27),
                PlanHandle = reader.IsDBNull(28) ? "" : reader.GetString(28),
                MinUsedGrantKb = reader.IsDBNull(29) ? 0 : reader.GetInt64(29),
                MaxUsedGrantKb = reader.IsDBNull(30) ? 0 : reader.GetInt64(30),
                MinIdealGrantKb = reader.IsDBNull(31) ? 0 : reader.GetInt64(31),
                MaxIdealGrantKb = reader.IsDBNull(32) ? 0 : reader.GetInt64(32),
                MinReservedThreads = reader.IsDBNull(33) ? 0 : reader.GetInt64(33),
                MaxReservedThreads = reader.IsDBNull(34) ? 0 : reader.GetInt64(34),
                MinUsedThreads = reader.IsDBNull(35) ? 0 : reader.GetInt64(35),
                MaxUsedThreads = reader.IsDBNull(36) ? 0 : reader.GetInt64(36),
                TotalClrUs = reader.IsDBNull(37) ? 0 : reader.GetInt64(37),
                PlanGenerationNum = reader.IsDBNull(38) ? 0 : reader.GetInt64(38),
                WorkerTimePerSecond = reader.IsDBNull(39) ? 0 : reader.GetDouble(39),
                QueryText = reader.IsDBNull(40) ? "" : reader.GetString(40),
                HasQueryPlan = !reader.IsDBNull(41) && reader.GetBoolean(41),
                ModuleObjectName = reader.IsDBNull(42) ? "" : reader.GetString(42),
                ModuleSchemaName = reader.IsDBNull(43) ? "" : reader.GetString(43),
                ModuleDatabaseName = reader.IsDBNull(44) ? "" : reader.GetString(44),
                HostObjectName = reader.IsDBNull(45) ? null : reader.GetString(45),
            });
        }

        return (rows, candidateCount);
    }

    /// <summary>
    /// #4231: the raw floor for <c>query_stats</c> over [<paramref name="startUtc"/>, <paramref name="endUtc"/>]
    /// — the shared probe (<see cref="RawWindowFloor"/>), never a second, hand-copied floor query. The
    /// Queries tab's <c>LoadTopQueriesAsync</c> reads this beside
    /// <see cref="GetTopQueriesByCpuAsync"/> so the grid header can disclose a window the raw tier no longer
    /// fully holds, the same fact <c>get_top_queries_by_cpu</c> reports over MCP. A window no longer than
    /// <see cref="DurationTrendRouting.TruncationSlack"/> answers null without a store read (#4966): no banner can show for one.
    /// </summary>
    public Task<DateTime?> GetQueryStatsWindowFloorAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        /* #4966: a window no longer than the truncation slack can never get a coverage note. The answer is at or before the window's
           end, and RawWindowFloor.IsTruncated needs it MORE than the slack after the window's start, so the tab's banner could not
           show it. The probe would read the store for nothing: it starts no query, as DataWindowFloor.GetForServerAsync's does not.
           The skip is here, in the viewer's methods, and not in RawWindowFloor.GetAsync: Darling's MCP tools share that probe and
           read its null as "nothing was read" (see its remarks). */
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return Task.FromResult<DateTime?>(null);
        }

        return RawWindowFloor.GetAsync(_dataSource, RawWindowFloor.Table.QueryStats, serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
    }

    /// <summary>
    /// Top-Queries comparison — Lite's <c>GetQueryStatsComparisonAsync</c> ported. Unions the top-100
    /// (by summed executions) hashes of the current and baseline windows, aggregates each period's
    /// per-execution averages, and FULL OUTER JOINs the two so NEW / GONE queries surface. Returns the
    /// shared <see cref="QueryStatsComparisonItem"/> the .Ui comparison grid binds (delta % + badges).
    /// PG dialect deviations from Lite's DuckDB: <c>::double precision</c> casts on the summed bigints
    /// before the per-execution division; the period joins are null-safe like Lite's
    /// <c>IS NOT DISTINCT FROM</c> but written as <c>COALESCE(key,'') = COALESCE(key,'')</c> plus an
    /// <c>IS NULL</c> pair (#5420), and the outer FULL JOIN uses the same pair — Postgres only joins on
    /// merge/hash-joinable conditions and <c>IS NOT DISTINCT FROM</c> is neither, so it ran as a nested
    /// loop over every window row. The <c>IS NULL</c> half of the pair keeps a NULL key and an
    /// empty-string key apart in the outer join too (#5420): the <c>COALESCE</c> alone would merge
    /// the two groups and fan a row out.
    /// $1 server_id, $2/$3 current window, $4/$5 baseline window (naive UTC).
    /// </summary>
    public const string QueryStatsComparisonSql = """
        WITH top_current AS (
            SELECT query_hash, database_name
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2 AND collection_time <= $3
            AND   ($6::text[] IS NULL OR database_name = ANY($6))
            AND   delta_execution_count > 0
            GROUP BY query_hash, database_name
            ORDER BY SUM(delta_execution_count) DESC
            LIMIT 100
        ),
        top_baseline AS (
            SELECT query_hash, database_name
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $4 AND collection_time <= $5
            AND   ($6::text[] IS NULL OR database_name = ANY($6))
            AND   delta_execution_count > 0
            GROUP BY query_hash, database_name
            ORDER BY SUM(delta_execution_count) DESC
            LIMIT 100
        ),
        top_hashes AS (
            SELECT DISTINCT query_hash, database_name
            FROM (
                SELECT * FROM top_current
                UNION ALL
                SELECT * FROM top_baseline
            ) AS combined
        ),
        /* #5420: each period aggregates its window ONCE (the derived table w) and the top list joins to that, on the
           null-safe pair COALESCE(x,'') = COALESCE(y,'') AND (x IS NULL) = (y IS NULL). The old form joined the top list
           (at most 200 hashes) to the window's rows with IS NOT DISTINCT FROM, which PostgreSQL can only run as a
           nested loop that filters every window row against every hash: seconds on a 24 hour window, 10 to 24 s on 7 days. */
        current_period AS (
            SELECT th.database_name, th.query_hash,
                   w.exec_count, w.avg_duration_ms, w.avg_cpu_ms, w.avg_reads, w.query_text
            FROM top_hashes th
            INNER JOIN (
                SELECT qs.database_name, qs.query_hash,
                       SUM(qs.delta_execution_count) AS exec_count,
                       SUM(qs.delta_elapsed_time)::double precision / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
                       SUM(qs.delta_worker_time)::double precision / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
                       SUM(qs.delta_physical_reads)::double precision / NULLIF(SUM(qs.delta_execution_count), 0) AS avg_reads,
                       MAX(qs.query_text) AS query_text
                FROM v_query_stats qs
                WHERE qs.server_id = $1
                AND   qs.collection_time > $2 AND qs.collection_time <= $3
                AND   ($6::text[] IS NULL OR qs.database_name = ANY($6))
                AND   qs.delta_execution_count > 0
                GROUP BY qs.database_name, qs.query_hash
            ) w
              ON  COALESCE(w.query_hash, '') = COALESCE(th.query_hash, '')
              AND (w.query_hash IS NULL) = (th.query_hash IS NULL)
              AND COALESCE(w.database_name, '') = COALESCE(th.database_name, '')
              AND (w.database_name IS NULL) = (th.database_name IS NULL)
        ),
        baseline_period AS (
            SELECT th.database_name, th.query_hash,
                   w.exec_count, w.avg_duration_ms, w.avg_cpu_ms, w.avg_reads, w.query_text
            FROM top_hashes th
            INNER JOIN (
                SELECT qs.database_name, qs.query_hash,
                       SUM(qs.delta_execution_count) AS exec_count,
                       SUM(qs.delta_elapsed_time)::double precision / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_duration_ms,
                       SUM(qs.delta_worker_time)::double precision / NULLIF(SUM(qs.delta_execution_count), 0) / 1000.0 AS avg_cpu_ms,
                       SUM(qs.delta_physical_reads)::double precision / NULLIF(SUM(qs.delta_execution_count), 0) AS avg_reads,
                       MAX(qs.query_text) AS query_text
                FROM v_query_stats qs
                WHERE qs.server_id = $1
                AND   qs.collection_time > $4 AND qs.collection_time <= $5
                AND   ($6::text[] IS NULL OR qs.database_name = ANY($6))
                AND   qs.delta_execution_count > 0
                GROUP BY qs.database_name, qs.query_hash
            ) w
              ON  COALESCE(w.query_hash, '') = COALESCE(th.query_hash, '')
              AND (w.query_hash IS NULL) = (th.query_hash IS NULL)
              AND COALESCE(w.database_name, '') = COALESCE(th.database_name, '')
              AND (w.database_name IS NULL) = (th.database_name IS NULL)
        )
        SELECT COALESCE(c.database_name, b.database_name) AS database_name,
               COALESCE(c.query_hash, b.query_hash) AS query_hash,
               COALESCE(c.query_text, b.query_text) AS query_text,
               c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
               b.exec_count AS baseline_exec_count,
               b.avg_duration_ms AS baseline_avg_duration_ms,
               b.avg_cpu_ms AS baseline_avg_cpu_ms,
               b.avg_reads AS baseline_avg_reads
        FROM current_period c
        FULL OUTER JOIN baseline_period b
          ON  COALESCE(c.database_name, '') = COALESCE(b.database_name, '')
          AND COALESCE(c.query_hash, '') = COALESCE(b.query_hash, '')
          AND (c.database_name IS NULL) = (b.database_name IS NULL)
          AND (c.query_hash IS NULL) = (b.query_hash IS NULL)
        """;

    /// <summary>
    /// #11952: how one comparison window is read, for Top Queries and (#11963) Top Procedures. <see cref="FromClause"/> and <see cref="Whole"/> are set when the
    /// io hourly rollup answers the window's whole hours (the rule the slicer and the grid use) and null when the window is read from raw rows alone.
    /// </summary>
    internal sealed record ComparisonWindow(DateTime Start, DateTime End, string? FromClause, (DateTime Start, DateTime End)? Whole)
    {
        internal bool UsesRollup => Whole is not null;

        /// <summary>The window in the words the slow-load line carries.</summary>
        internal string Describe() => Whole is { } w ? $"hourly rollup {(int)(w.End - w.Start).TotalHours} h + raw edges" : "raw";
    }

    /// <summary>#11952: the route one Top Queries comparison window takes (<see cref="PlanComparisonWindow"/>).</summary>
    internal async Task<ComparisonWindow> PlanQueryStatsComparisonWindowAsync(
        DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var (rollups, coverage, tier) = await ResolveQueryStatsTierAsync(DateTime.UtcNow, startUtc, cancellationToken);
        return PlanComparisonWindow(rollups, coverage, tier, TimescaleSupport.QueryStatsIoHourlyView, startUtc, endUtc);
    }

    /// <summary>
    /// #11952: the route of one comparison window over the io hourly rollup <paramref name="ioView"/>. The whole hours come from the rollup when it reaches
    /// the window's start (<see cref="IoHourlyCoversWindow"/>) and holds whole hours the raw read's bounds allow (<see cref="ProcSlicerWholeHours"/>: the raw read
    /// is <c>&gt; start AND &lt;= end</c>), and, for a window the raw tier still holds, at least <see cref="RankedFromRollupMinWholeHours"/>
    /// of them, the rule of the slicer (#10434). A window the raw tier no longer holds takes any whole hour from the rollup. Anything else reads raw.
    /// <para>#11963: for that older window the hour the start falls in is taken whole from the rollup too: the raw tier cannot hold its early minutes, so
    /// the partial hour would drop them. The window then covers up to 59 more minutes at its start than the asked-for start. The tier is the one the
    /// grid routes on (age past raw retention), so no probe of raw's floor is added.</para>
    /// </summary>
    internal static ComparisonWindow PlanComparisonWindow(
        RollupAvailability rollups, RollupCoverage coverage, RetentionTier tier, string ioView, DateTime startUtc, DateTime endUtc)
    {
        if (IoHourlyCoversWindow(rollups, coverage, ioView, startUtc)
            && ProcSlicerWholeHours(startUtc, endUtc, coverage.HourlyEndCeiling(ioView, startUtc)) is { } whole
            && (tier == RetentionTier.Hourly || (whole.End - whole.Start).TotalHours >= RankedFromRollupMinWholeHours))
        {
            if (tier == RetentionTier.Hourly)
            {
                whole = (SlicerBuckets.Floor(startUtc, SlicerHourlyMinutes), whole.End);
            }

            return new ComparisonWindow(startUtc, endUtc,
                coverage.StitchedRelationSql(ioView, "f", startUtc, RollupCoverage.StitchTier.Hourly), whole);
        }

        return new ComparisonWindow(startUtc, endUtc, null, null);
    }

    /// <summary>The key columns of the Top Queries comparison, in the order the statement returns them.</summary>
    private static readonly string[] QueryComparisonKeys = ["database_name", "query_hash"];

    /// <summary>
    /// #11952: the comparison statement for windows of which at least one reads the rollup. Each window is aggregated ONCE per (database, query
    /// hash): its whole hours from the io hourly rollup ([whole start, whole end)), and raw rows only for the partial hour at the start
    /// (<c>&gt; start AND &lt; whole start</c>) and from the last whole hour to the end (<c>&gt;= whole end AND &lt;= end</c>, which also holds the
    /// hours past the rollup's ceiling), so every row is in exactly one part and the window's bounds are the raw read's. A window that reads
    /// raw alone is one part. The top 100 by executions of each aggregate are unioned and joined, as <see cref="QueryStatsComparisonSql"/> does.
    /// The rollup leaves out restart rows (<c>sample_interval_seconds = 0</c>), which carry zero deltas, so the raw read's
    /// <c>delta_execution_count &gt; 0</c> leaves them out too and the sums are equal. The statement returns no text: the shown hashes take
    /// theirs from <see cref="HourlyTextBatchSql"/>, the grid's hourly route. $1 server_id, $2/$3 current window, $4/$5 baseline window,
    /// $6 database names, then the whole hours of each window that reads the rollup (current's pair first), as naive UTC.
    /// </summary>
    internal static string BuildQueryStatsComparisonSql(ComparisonWindow current, ComparisonWindow baseline) =>
        BuildComparisonSql("query_stats", QueryComparisonKeys, current, baseline);

    /// <summary>
    /// The shared body of <see cref="BuildQueryStatsComparisonSql"/> and <see cref="BuildProcedureStatsComparisonSql"/> (#11963): the same aggregate, top-100 union and
    /// outer join over the key columns <paramref name="keys"/> of <paramref name="table"/>. Every key pairs <c>COALESCE(key,'') = COALESCE(key,'')</c> with an
    /// <c>IS NULL</c> pair, so a NULL key and an empty one stay apart (#5420).
    /// </summary>
    private static string BuildComparisonSql(string table, string[] keys, ComparisonWindow current, ComparisonWindow baseline)
    {
        var next = 7;
        var currentSql = ComparisonWindowAggregateSql(table, keys, current, 2, 3, ref next);
        var baselineSql = ComparisonWindowAggregateSql(table, keys, baseline, 4, 5, ref next);
        var keyList = string.Join(", ", keys);
        string Match(string l, string r) => string.Join("\n                  AND ", keys.Select(k =>
            $"COALESCE({l}.{k}, '') = COALESCE({r}.{k}, '')\n                  AND ({l}.{k} IS NULL) = ({r}.{k} IS NULL)"));
        var selectKeys = string.Join(",\n                   ", keys.Select(k => $"COALESCE(c.{k}, b.{k}) AS {k}"));
        return $"""
            WITH cur AS (
                {currentSql}
            ),
            base AS (
                {baselineSql}
            ),
            top_keys AS (
                (SELECT {keyList} FROM cur ORDER BY exec_count DESC, {keyList} LIMIT 100)
                UNION
                (SELECT {keyList} FROM base ORDER BY exec_count DESC, {keyList} LIMIT 100)
            ),
            current_period AS (
                SELECT w.*
                FROM top_keys th
                INNER JOIN cur w
                  ON  {Match("w", "th")}
            ),
            baseline_period AS (
                SELECT w.*
                FROM top_keys th
                INNER JOIN base w
                  ON  {Match("w", "th")}
            )
            SELECT {selectKeys},
                   c.exec_count, c.avg_duration_ms, c.avg_cpu_ms, c.avg_reads,
                   b.exec_count AS baseline_exec_count,
                   b.avg_duration_ms AS baseline_avg_duration_ms,
                   b.avg_cpu_ms AS baseline_avg_cpu_ms,
                   b.avg_reads AS baseline_avg_reads
            FROM current_period c
            FULL OUTER JOIN baseline_period b
              ON  {Match("c", "b")}
            """;
    }

    /// <summary>One window's aggregate for <see cref="BuildComparisonSql"/>: the same averages the raw statement computes, from the parts.</summary>
    private static string ComparisonWindowAggregateSql(string table, string[] keys, ComparisonWindow window, int startParam, int endParam, ref int next)
    {
        var keyList = string.Join(", ", keys);
        var rawColumns = $"{keyList}, delta_execution_count AS execs, delta_worker_time AS cpu, delta_elapsed_time AS elapsed, delta_physical_reads AS physical";
        string parts;
        if (window.Whole is null)
        {
            parts = $"""
                SELECT {rawColumns}
                FROM {table}
                WHERE server_id = $1
                AND   collection_time > ${startParam} AND collection_time <= ${endParam}
                AND   ($6::text[] IS NULL OR database_name = ANY($6))
                AND   delta_execution_count > 0
                """;
        }
        else
        {
            var wholeStart = next++;
            var wholeEnd = next++;
            parts = $"""
                SELECT {rawColumns}
                FROM {table}
                WHERE server_id = $1
                AND   collection_time > ${startParam} AND collection_time < ${wholeStart}
                AND   ($6::text[] IS NULL OR database_name = ANY($6))
                AND   delta_execution_count > 0
                UNION ALL
                SELECT {keyList}, execution_count_sum, worker_time_sum, elapsed_time_sum, physical_reads_sum
                FROM {window.FromClause}
                WHERE server_id = $1
                AND   bucket >= ${wholeStart} AND bucket < ${wholeEnd}
                AND   ($6::text[] IS NULL OR database_name = ANY($6))
                UNION ALL
                SELECT {rawColumns}
                FROM {table}
                WHERE server_id = $1
                AND   collection_time >= ${wholeEnd} AND collection_time <= ${endParam}
                AND   ($6::text[] IS NULL OR database_name = ANY($6))
                AND   delta_execution_count > 0
                """;
        }

        return $"""
            SELECT {keyList},
                   exec_count,
                   elapsed_sum::double precision / NULLIF(exec_count, 0) / 1000.0 AS avg_duration_ms,
                   cpu_sum::double precision / NULLIF(exec_count, 0) / 1000.0 AS avg_cpu_ms,
                   physical_sum::double precision / NULLIF(exec_count, 0) AS avg_reads
            FROM (
                SELECT {keyList},
                       SUM(execs) AS exec_count, SUM(elapsed) AS elapsed_sum, SUM(cpu) AS cpu_sum, SUM(physical) AS physical_sum
                FROM (
                    {parts}
                ) AS p
                GROUP BY {keyList}
                HAVING SUM(execs) > 0
            ) AS g
            """;
    }

    /// <summary>
    /// Top-Queries current-vs-baseline comparison rows (shared .Ui item; delta % + NEW/GONE badges).
    /// <para>#11952: each window reads the io hourly rollup for its whole hours when it can (<see cref="PlanQueryStatsComparisonWindowAsync"/>),
    /// so a busy server's read no longer takes every raw row of both windows, twice. When neither window can, the raw statement
    /// (<see cref="QueryStatsComparisonSql"/>) answers as it always did. <paramref name="sourceNote"/> receives what served the read, for the
    /// slow-load line.</para>
    /// </summary>
    public async Task<List<QueryStatsComparisonItem>> GetQueryStatsComparisonAsync(
        int serverId,
        DateTime currentStart, DateTime currentEnd,
        DateTime baselineStart, DateTime baselineEnd,
        IReadOnlyList<string>? databaseNames = null,
        Action<string>? sourceNote = null,
        CancellationToken cancellationToken = default)
    {
        var current = await PlanQueryStatsComparisonWindowAsync(currentStart, currentEnd, cancellationToken);
        var baseline = await PlanQueryStatsComparisonWindowAsync(baselineStart, baselineEnd, cancellationToken);
        var routed = current.UsesRollup || baseline.UsesRollup;
        sourceNote?.Invoke($"current {current.Describe()}, baseline {baseline.Describe()}");

        var items = new List<QueryStatsComparisonItem>();
        /* The text lookup matches on the stored key, so a NULL stays NULL here and is never read as an empty name. */
        var databaseKeys = new List<string?>();
        var hashKeys = new List<string?>();
        await using (var command = _dataSource.CreateCommand(routed ? BuildQueryStatsComparisonSql(current, baseline) : QueryStatsComparisonSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            AddComparisonParameters(command, serverId, currentStart, currentEnd, baselineStart, baselineEnd);
            command.Parameters.Add(DatabaseFilterParameter(databaseNames));
            if (routed)
            {
                foreach (var window in new[] { current, baseline })
                {
                    if (window.Whole is { } whole)
                    {
                        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
                        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
                    }
                }
            }

            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            /* The routed statement has no text column, so its measures start one column earlier. */
            var m = routed ? 2 : 3;
            while (await reader.ReadAsync(cancellationToken))
            {
                databaseKeys.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
                hashKeys.Add(reader.IsDBNull(1) ? null : reader.GetString(1));
                items.Add(new QueryStatsComparisonItem
                {
                    DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                    QueryHash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    QueryText = !routed && !reader.IsDBNull(2) ? reader.GetString(2) : "",
                    ExecutionCount = reader.IsDBNull(m) ? 0 : Convert.ToInt64(reader.GetValue(m)),
                    AvgDurationMs = reader.IsDBNull(m + 1) ? 0 : Convert.ToDouble(reader.GetValue(m + 1)),
                    AvgCpuMs = reader.IsDBNull(m + 2) ? 0 : Convert.ToDouble(reader.GetValue(m + 2)),
                    AvgReads = reader.IsDBNull(m + 3) ? 0 : Convert.ToDouble(reader.GetValue(m + 3)),
                    BaselineExecutionCount = reader.IsDBNull(m + 4) ? 0 : Convert.ToInt64(reader.GetValue(m + 4)),
                    BaselineAvgDurationMs = reader.IsDBNull(m + 5) ? 0 : Convert.ToDouble(reader.GetValue(m + 5)),
                    BaselineAvgCpuMs = reader.IsDBNull(m + 6) ? 0 : Convert.ToDouble(reader.GetValue(m + 6)),
                    BaselineAvgReads = reader.IsDBNull(m + 7) ? 0 : Convert.ToDouble(reader.GetValue(m + 7)),
                });
            }
        }

        if (routed && items.Count > 0)
        {
            /* #11952: the text of the shown hashes only, from where the grid's hourly route takes it (HourlyTextBatchSql). */
            var texts = await ReadHourlyQueryTextsAsync(serverId,
                databaseKeys.Select(k => k!).ToArray(), hashKeys.Select(k => k!).ToArray(), cancellationToken);
            for (var i = 0; i < items.Count; i++)
            {
                items[i].QueryText = texts[i];
            }
        }

        return items;
    }

    /// <summary>
    /// Query-stats buckets for the Top-Queries slicer — Lite's <c>GetQueryStatsSlicerDataAsync</c>
    /// ported. Buckets at the width <see cref="SlicerBuckets"/> picks for the window ($5 minutes, on the grid every
    /// width of it divides: a minute over a short window, an hour over a day) into the shared
    /// <see cref="TimeSliceBucket"/>; the columns feed the slicer's sort-driven metric overlay
    /// (CPU / duration / reads / writes / physical reads). PG dialect: <c>COUNT(DISTINCT …)</c> is bigint
    /// and <c>SUM(…)/1000.0</c> is numeric, so the reads go through <c>Convert</c> tolerantly.
    /// A restart row (<c>sample_interval_seconds = 0</c>) is left out, as the hourly rollup leaves it out, so a bucket reads the same
    /// whichever route draws it (<see cref="BuildQueryStatsSlicerHourlySql"/>).
    /// $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    public const string QueryStatsSlicerSql = $"""
        SELECT
            date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}) AS bucket,
            COUNT(DISTINCT query_hash) AS query_count,
            COALESCE(SUM(delta_worker_time), 0) / 1000.0 AS total_cpu_ms,
            COALESCE(SUM(delta_elapsed_time), 0) / 1000.0 AS total_elapsed_ms,
            COALESCE(SUM(delta_logical_reads), 0) AS total_reads,
            COALESCE(SUM(delta_logical_writes), 0) AS total_writes,
            COALESCE(SUM(delta_physical_reads), 0) AS total_physical_reads
        FROM query_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   sample_interval_seconds IS DISTINCT FROM 0
        AND   ($4::text[] IS NULL OR database_name = ANY($4))
        GROUP BY 1
        ORDER BY bucket
        """;

    /// <summary>
    /// Query-stats slicer buckets over [<paramref name="startUtc"/>, <paramref name="endUtc"/>], at the width <see cref="SlicerBuckets"/> picks for it.
    ///
    /// <para>#8549: the slicer reads the tier the grid below it reads (<see cref="ResolveQueryStatsTierAsync"/>). A window the grid
    /// routes to the hourly rollup reads the io hourly rollup here too, when that rollup covers the window (<see cref="IoHourlyCoversWindow"/>):
    /// it keeps every column the strip shows (query count, CPU, duration, reads, writes, physical reads). When it does not cover the
    /// window, or the window holds no whole hour the rollup could answer, the strip keeps the raw read, never a blank column. The
    /// hourly route buckets by the hour (60 minutes), even for a window of two hours or less, where <see cref="SlicerBuckets"/> says a minute:
    /// a rollup has no finer grain.</para>
    /// </summary>
    public async Task<List<TimeSliceBucket>> GetQueryStatsSlicerDataAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var (rollups, coverage, tier) = await ResolveQueryStatsTierAsync(DateTime.UtcNow, startUtc, cancellationToken);
        if (IoHourlyCoversWindow(rollups, coverage, TimescaleSupport.QueryStatsIoHourlyView, startUtc))
        {
            var fromClause = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsIoHourlyView, "f", startUtc, RollupCoverage.StitchTier.Hourly);
            var ceiling = coverage.HourlyEndCeiling(TimescaleSupport.QueryStatsIoHourlyView, startUtc);
            if (tier == RetentionTier.Hourly && SlicerWholeHours(startUtc, endUtc, ceiling) is { } whole)
            {
                return await ReadQueryStatsSlicerHourlyAsync(fromClause, serverId, startUtc, endUtc, whole, databaseNames, cancellationToken);
            }

            /* #10434: a window the raw tier answers (a one-day pick) reads its whole hours from the rollup too, once it holds
               RankedFromRollupMinWholeHours of them, the route #10177 gave the procedure slicer: a one-day strip read every raw row of
               the server in the window, which cold took seconds. The whole hours start after the first hour boundary past the start
               (ProcSlicerWholeHours), because the raw read leaves out a row stamped on the start itself. */
            if (tier != RetentionTier.Hourly
                && SlicerBuckets.MinutesFor(startUtc, endUtc) == SlicerHourlyMinutes
                && ProcSlicerWholeHours(startUtc, endUtc, ceiling) is { } rawTierWhole
                && (rawTierWhole.End - rawTierWhole.Start).TotalHours >= RankedFromRollupMinWholeHours)
            {
                return await ReadQueryStatsSlicerHourlyAsync(fromClause, serverId, startUtc, endUtc, rawTierWhole, databaseNames, cancellationToken);
            }
        }

        return await ReadQueryStatsSlicerAsync(QueryStatsSlicerSql, serverId, startUtc, endUtc, databaseNames, cancellationToken);
    }

    /// <summary>
    /// #10111: whether <see cref="GetQueryStatsSlicerDataAsync"/> reads the hourly rollup over this window, told from what the grid's
    /// read of the same window reports (its tier and whether the io hourly rollup covers the window), so the banner knows the
    /// slicer's source without waiting for the slicer's read. The rollup's ceiling is not known here: a ceiling that leaves no whole
    /// hour leaves the grid no bucket either, and the banner then names raw's floor.
    /// </summary>
    internal static bool QueryStatsSlicerReadsRollup(string tier, bool ioRoute, DateTime startUtc, DateTime endUtc) =>
        tier == "hourly" && ioRoute && SlicerWholeHours(startUtc, endUtc, ceiling: null) is not null;

    /// <summary>
    /// #8549: the whole hours of [<paramref name="startUtc"/>, <paramref name="endUtc"/>] the hourly rollup can answer exactly:
    /// from the first hour boundary at or after the start to the last boundary at or before the end, and no later than the
    /// rollup's materialization <paramref name="ceiling"/> (an hour the rollup has not finished is read from raw). The partial hours
    /// at either side are the strip's raw edges. Null when no whole hour is left, so the strip reads the window from raw.
    /// </summary>
    internal static (DateTime Start, DateTime End)? SlicerWholeHours(DateTime startUtc, DateTime endUtc, DateTime? ceiling)
    {
        var start = SlicerBuckets.Ceiling(startUtc, SlicerHourlyMinutes);
        var end = SlicerBuckets.Floor(endUtc, SlicerHourlyMinutes);
        if (ceiling is { } c && c < end)
        {
            end = c;
        }

        return end > start ? (start, end) : null;
    }

    /// <summary>The bucket width of the slicer on the hourly route: an hour, the rollup's own grain.</summary>
    internal const int SlicerHourlyMinutes = 60;

    /// <summary>
    /// #8549: the slicer's hourly-route statement over <paramref name="fromClause"/> (the io hourly rollup, spliced through
    /// <see cref="RollupCoverage.StitchedRelationSql"/>). Three parts, each row in exactly one: raw rows in the partial hour at the
    /// window's start (($2, $6)), rollup buckets in the whole hours ([$6, $7)), and raw rows from the last whole hour to the window's end
    /// ([$7, $3], which also holds the hours past the rollup's ceiling). The raw parts keep the rollup's own row rule
    /// (<c>sample_interval_seconds IS DISTINCT FROM 0</c>) so a bucket reads the same whichever part it comes from. The columns are the
    /// ones <see cref="QueryStatsSlicerSql"/> answers, in the same order. $1 server_id, $4 database names, $5 bucket minutes.
    /// </summary>
    internal static string BuildQueryStatsSlicerHourlySql(string fromClause) => $"""
        WITH parts AS
        (
            {QueryStatsSlicerHourlyParts(fromClause, narrow: false)}
        ),
        /* #10111: the query count reads a narrow copy of the same three parts. COUNT(DISTINCT query_hash) beside the sums forced
           one sort of every part row on (bucket, query_hash) at full width (about 800 thousand rows on a 30 day window, spilled to
           disk). The sums now group by the bucket alone, and the hashes are de-duplicated per bucket over two columns, then counted.
           It must stay COUNT(query_hash): the grouping gives a NULL hash a row of its own, and COUNT(DISTINCT) never counted it. */
        hashes AS
        (
            {QueryStatsSlicerHourlyParts(fromClause, narrow: true)}
        ),
        sums AS
        (
            SELECT
                date_bin(CAST($5 AS integer) * INTERVAL '1 minute', t, {TrendBucketSql.OriginSql}) AS bucket,
                COALESCE(SUM(cpu), 0) / 1000.0 AS total_cpu_ms,
                COALESCE(SUM(elapsed), 0) / 1000.0 AS total_elapsed_ms,
                COALESCE(SUM(reads), 0) AS total_reads,
                COALESCE(SUM(writes), 0) AS total_writes,
                COALESCE(SUM(physical), 0) AS total_physical_reads
            FROM parts
            GROUP BY 1
        ),
        counts AS
        (
            SELECT bucket, COUNT(query_hash) AS query_count
            FROM
            (
                SELECT date_bin(CAST($5 AS integer) * INTERVAL '1 minute', t, {TrendBucketSql.OriginSql}) AS bucket, query_hash
                FROM hashes
                GROUP BY 1, 2
            ) AS per_hash
            GROUP BY bucket
        )
        SELECT
            s.bucket,
            COALESCE(c.query_count, 0) AS query_count,
            s.total_cpu_ms, s.total_elapsed_ms, s.total_reads, s.total_writes, s.total_physical_reads
        FROM sums AS s
        LEFT JOIN counts AS c ON c.bucket = s.bucket
        ORDER BY s.bucket
        """;

    /// <summary>
    /// The three parts of <see cref="BuildQueryStatsSlicerHourlySql"/>, as one UNION ALL. <paramref name="narrow"/> keeps only the
    /// time and the hash, for the count, so the count's grouping carries no measure columns.
    /// </summary>
    private static string QueryStatsSlicerHourlyParts(string fromClause, bool narrow)
    {
        var raw = narrow ? "collection_time AS t, query_hash"
            : "collection_time AS t, query_hash, delta_worker_time AS cpu, delta_elapsed_time AS elapsed, delta_logical_reads AS reads, delta_logical_writes AS writes, delta_physical_reads AS physical";
        var rollup = narrow ? "bucket, query_hash"
            : "bucket, query_hash, worker_time_sum, elapsed_time_sum, logical_reads_sum, logical_writes_sum, physical_reads_sum";
        var rawEnd = narrow ? "collection_time, query_hash"
            : "collection_time, query_hash, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads";
        return $"""
            SELECT {raw}
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time < $6
            AND   sample_interval_seconds IS DISTINCT FROM 0
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT {rollup}
            FROM {fromClause}
            WHERE server_id = $1
            AND   bucket >= $6
            AND   bucket < $7
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            UNION ALL
            SELECT {rawEnd}
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time >= $7
            AND   collection_time <= $3
            AND   sample_interval_seconds IS DISTINCT FROM 0
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
            """;
    }

    /// <summary>#8549: <see cref="BuildQueryStatsSlicerHourlySql"/> read with the whole hours <paramref name="whole"/> and an hourly bucket.</summary>
    internal async Task<List<TimeSliceBucket>> ReadQueryStatsSlicerHourlyAsync(
        string fromClause, int serverId, DateTime startUtc, DateTime endUtc, (DateTime Start, DateTime End) whole,
        IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(BuildQueryStatsSlicerHourlySql(fromClause));
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerHourlyMinutes });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.Start, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(whole.End, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        return await ReadSlicerBucketsAsync(reader, cancellationToken);
    }

    /// <summary>
    /// Shared reader for the query-stats / procedure-stats / Query Store slicer buckets (same column shape:
    /// bucket, count, cpu_ms, elapsed_ms, reads, writes, physical_reads). $5 is the bucket width in minutes,
    /// <see cref="SlicerBuckets.MinutesFor(DateTime, DateTime)"/> for the window. The default slicer metric is
    /// total CPU (Value = TotalCpu), matching Lite's initial "Total CPU (ms)" label.
    /// </summary>
    internal async Task<List<TimeSliceBucket>> ReadQueryStatsSlicerAsync(
        string sql, int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddServerWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = SlicerBuckets.MinutesFor(startUtc, endUtc) });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        return await ReadSlicerBucketsAsync(reader, cancellationToken);
    }

    /// <summary>The 7-column slicer rows (bucket, count, cpu_ms, elapsed_ms, reads, writes, physical_reads) as buckets. Shared by
    /// <see cref="ReadQueryStatsSlicerAsync"/> and the Query Store slicer's interval-table read (#8549).</summary>
    internal static async Task<List<TimeSliceBucket>> ReadSlicerBucketsAsync(System.Data.Common.DbDataReader reader, CancellationToken cancellationToken)
    {
        var items = new List<TimeSliceBucket>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var cpu = reader.IsDBNull(2) ? 0 : Convert.ToDouble(reader.GetValue(2));
            items.Add(new TimeSliceBucket
            {
                BucketTime = reader.GetDateTime(0),
                SessionCount = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1)),
                TotalCpu = cpu,
                TotalElapsed = reader.IsDBNull(3) ? 0 : Convert.ToDouble(reader.GetValue(3)),
                TotalReads = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                TotalLogicalReads = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                TotalWrites = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                TotalPhysicalReads = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                Value = cpu,
            });
        }

        return items;
    }

    // ── Shared parameter helpers for the Queries reads (serverId + naive-UTC window) ──

    /// <summary>$1 server_id, $2 start, $3 end (naive UTC — Kind=Unspecified maps to the timestamp columns).</summary>
    internal static void AddServerWindowParameters(NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
    }

    /// <summary>$1 server_id, $2/$3 current window, $4/$5 baseline window (all naive UTC).</summary>
    internal static void AddComparisonParameters(
        NpgsqlCommand command, int serverId,
        DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(currentStart, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(currentEnd, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(baselineStart, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(baselineEnd, DateTimeKind.Unspecified) });
    }

    // ── Query / SQL text display helpers (shared by the Queries + Blocking grids) ──

    /// <summary>
    /// Formats a SQL-server-local wall-clock time (dm_exec_* last_execution_time / creation_time /
    /// cached_time, msdb Agent's job start time, the blocked-process report's transaction and batch
    /// stamps — NOT naive UTC) for the grid, in the current display mode. Empty when null.
    ///
    /// <para>The counterpart to <see cref="FormatStoredUtc"/>. Exactly one of the pair applies the
    /// collected offset, and which one depends only on the column's frame; picking the wrong one is
    /// silent, because both return a plausible timestamp and they differ by the server's whole offset.
    /// Both honour the Server / Local / UTC preference, so the choice is about the FRAME and never about
    /// whether the user's selection is respected.</para>
    /// </summary>
    public static string FormatServerClock(DateTime? serverLocal)
        => serverLocal.HasValue
            ? ViewerTimeHelper.ForServerClockDisplay(serverLocal.Value).ToString("yyyy-MM-dd HH:mm:ss")
            : "";

    /// <summary>
    /// Renders a STORED naive-UTC timestamp in the current display mode — the counterpart to
    /// <see cref="FormatServerClock"/>, which renders a value that is already the monitored server's own
    /// clock. Named for the frame it takes rather than for what it does, because picking the wrong one of
    /// the pair is silent: both return a plausible timestamp and they differ by the server's whole offset,
    /// four hours on the production fleet's measured -240.
    ///
    /// <para>#3207 added this because five sites had no honest way to say "this column is UTC" and reached
    /// for <see cref="FormatServerClock"/> instead — <c>query_store_stats</c>' first- and last-execution
    /// times, which Query Store returns as <c>datetimeoffset</c> and <c>QueryStoreCollector</c> normalises
    /// through <c>DateTimeOffset.UtcDateTime</c>. Inlining
    /// <c>ViewerTimeHelper.FormatForDisplay(x, ...)</c> would work identically; a named method beside its
    /// opposite is what makes the choice reviewable. A time in the repeated autumn hour carries its UTC offset
    /// (<see cref="ViewerTimeHelper.FormatForDisplay(DateTime, string)"/>).</para>
    /// </summary>
    public static string FormatStoredUtc(DateTime? naiveUtc)
        => naiveUtc.HasValue
            ? ViewerTimeHelper.FormatForDisplay(naiveUtc.Value, "yyyy-MM-dd HH:mm:ss")
            : "";

    /// <summary>
    /// Collapses whitespace runs (query text arrives with its original formatting) to a single
    /// space and caps at <see cref="CellTextCap"/> with an ellipsis — the one-line grid preview.
    /// </summary>
    public static string TruncateForCell(string? text)
        => Truncate(CollapseWhitespace(text), CellTextCap);

    /// <summary>Caps the raw text at <see cref="TooltipTextCap"/> with an ellipsis, keeping line breaks.</summary>
    public static string TruncateForTooltip(string? text)
        => Truncate(text ?? "", TooltipTextCap);

    private static string Truncate(string text, int cap)
        => text.Length <= cap ? text : text.Substring(0, cap) + "…";

    private static string CollapseWhitespace(string? text)
    {
        if (string.IsNullOrEmpty(text))
        {
            return "";
        }

        var sb = new System.Text.StringBuilder(Math.Min(text.Length, CellTextCap + 16));
        var inWhitespace = false;
        foreach (var c in text)
        {
            if (char.IsWhiteSpace(c))
            {
                inWhitespace = true;
                continue;
            }

            if (inWhitespace && sb.Length > 0)
            {
                sb.Append(' ');
            }

            inWhitespace = false;
            sb.Append(c);

            if (sb.Length > CellTextCap)
            {
                break; /* preview cap — no need to walk a multi-KB statement */
            }
        }

        return sb.ToString();
    }
}
