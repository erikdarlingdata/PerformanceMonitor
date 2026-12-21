/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>#11334: the Query Store plan fetch's pending set from a collection_log row. Each figure is null when the row recorded none (every row written before V356), never zero.</summary>
internal sealed record PlanFetchPendingFigures(int? Pending, int? OldestSeconds, int? LeftOut);

/// <summary>
/// Service-side reads for the core data-read MCP tools (<see cref="DarlingMcpDataTools"/>), the same
/// collected data the viewer's <c>ViewerDataService.*</c> reads, result shapes mirroring Lite's. Windows are on naive-UTC <c>collection_time</c>, sent
/// <c>Kind=Unspecified</c> because a <c>Kind=Utc</c> DateTime maps to timestamptz and throws (Npgsql 6.0).
/// <para>Every SQL string is a public const so Darling.Tests pin it without Postgres. <c>server_properties</c> and
/// <c>procedure_stats</c> have no <c>v_*</c> view (<see cref="Storage.PgSchemaGenerator.AllPassthroughViews"/>). A read of
/// <c>query_text</c> or <c>query_plan_xml</c> uses <c>v_query_stats</c> (#1767): the base table's inline columns are NULL.</para>
/// </summary>
internal static partial class DarlingDataReader
{
    /// <summary>
    /// The worst tempdb log-pressure sample in the window (#10350, #10369), gated by the #9247 predicate so a reusable log with no
    /// holder invents no noise. A NULL wait is not reusable (<c>AlertEngine.IsTempDbLogReusableWithNoHolder</c>). Ranks by
    /// <c>log_used_percent DESC</c> first so a spike with no holder columns is the peak. $1 server_id, $2/$3 window (naive UTC).
    /// </summary>
    public static readonly string TempDbPeakLogHolderSql = $$"""
        SELECT
            collection_time,
            holder_session_id,
            holder_login_name,
            holder_program_name,
            holder_begin_time,
            holder_log_bytes_used,
            log_truncation_holdup_reason,
            log_total_mb,
            log_reuse_wait_desc,
            log_used_percent
        FROM v_tempdb_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND (
            holder_session_id IS NOT NULL
            OR holder_begin_time IS NOT NULL
            OR holder_log_bytes_used IS NOT NULL
            OR (log_used_percent >= {{TempDbLogHolderLine.MinLogUsedPercent}} AND UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING')
        )
        ORDER BY
            COALESCE(log_used_percent, -1) DESC,
            CASE WHEN holder_session_id IS NOT NULL OR holder_begin_time IS NOT NULL OR holder_log_bytes_used IS NOT NULL THEN 0 ELSE 1 END,
            COALESCE(holder_log_bytes_used, -1) DESC,
            collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// Top query-stats groups over the window, a projection of the viewer's <c>TopQueriesSql</c>: group by (database, query_hash), rank
    /// by summed <c>delta_worker_time</c> (#3523), over-fetch (top + 5, refilled by <c>TopFill</c>, #5313) to drop WAITFOR shells via the
    /// latest-text lookup (#5309). The aggregate reads base <c>query_stats</c>, the text lookup adds <c>query_text_dim</c> (#1767).
    /// $1 server_id, $2/$3 window (naive UTC), $4 top, $5 database filter (NULL = all), $6 lifetime max_dop floor (0 = none, #3541),
    /// $7 the pass 1 candidate limit, $8 databases to leave out (#7725: dropped ones, ranked after by a second read).
    /// </summary>
    public static readonly string TopQueriesSql = $"""
        WITH winners AS MATERIALIZED (
            /* #5226 pass 1 of 2: rank every group of the window on NARROW columns. The wide row (forty
               aggregates and the distinct-text count) forces a sort of wide rows when it shares the
               GROUP BY that ranks, so the ranking runs here without it and pass 2 builds the wide row for the
               winners only. Everything that decides which groups exist or survive is repeated from the shipped
               statement unchanged: the window, the database filter and the interval filter, the grouping key,
               both HAVING predicates and the parallelism floor below. The rank anchor below is the chosen ranking's sum (the
               anchor TopRankings.Apply replaces, exactly once), rank_cpu the CPU tie-break. Both sort NULLS LAST
               (PostgreSQL leads a DESC sort with NULL), and the group key ends the ORDER BY so the order is
               total: ties no longer fall to plan order. */
            SELECT
                database_name AS win_database_name,
                query_hash AS win_query_hash,
                host_object_name AS win_host_object_name,
                $RANK$ AS rank_metric,
                SUM(delta_worker_time) AS rank_cpu
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 8)}
            /*TAG:hash:query_hash*/
            /* #4394: excludes zero-interval rows (sample_interval_seconds = 0) through
               TimescaleSupport.IntervalHonestSourceFilter, the same filter the hourly successors
               bake into their CREATE, so a raw-served and an hourly-served read of the same window
               agree by construction. The collector writes a zero-interval row with zero deltas
               (CollectorDeltaCalculator's first-sighting, reset and gap cases), so this changes no
               total in practice. It keeps the two tiers from disagreeing if that ever stops holding. */
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            /* #2012 stage 2: host_object_name splits INSERT...EXEC callers that share a query_hash
               (each proc-hosted statement groups under its own host object), while ad-hoc rows carry
               NULL and keep collapsing into one group per hash exactly as before. */
            GROUP BY database_name, query_hash, host_object_name
            HAVING (SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0)
            /* #3541 A13: the parallelism filter is part of the QUERY, applied to the grouped population
               BEFORE the CPU ranking and the cap. It used to run in C# over the returned top-N page, so
               parallel_only=true on a box whose twenty hottest plans were serial answered an empty page while
               the window held parallel plans further down — and the engine's own CXPACKET advice sends agents
               to exactly that call. $6 is the group's lifetime max_dop floor: 0 admits every group (the
               unfiltered read, byte-identical in result to before), 2 is parallel_only, min_dop is itself. The
               COALESCE keeps a group whose max_dop was never captured (NULL) out of a filtered page, which is
               what the C# arm did too (null read as 0, and 0 > 1 is false). */
            AND COALESCE(MAX(max_dop), 0) >= $6
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_query_hash, win_host_object_name
            /* #5313: $7 is the candidate limit, not a fixed over-fetch of five. The caller starts at top plus five and, when the
               WAITFOR trim below leaves fewer than top rows while more candidates exist, asks again with a larger
               $7 (TopFill, at most three rounds). The final LIMIT stays $4. */
            LIMIT $7
        ),
        ranked AS (
            /* #5226 pass 2 of 2: the wide row, built only for pass 1's winners. It re-scans the SAME window
               with the SAME server, database and interval filters, or the distinct counts, the MAX handles and
               the min/max extremes would change. The key match is NULL-safe: host_object_name is NULL on every
               ad-hoc row (the majority), and a plain equality or IN would silently drop those groups. The
               COALESCE equality is only a hashable pre-filter (PostgreSQL cannot hash or merge an IS NOT
               DISTINCT FROM, so alone it would nested-loop every window row against every winner); the IS NOT
               DISTINCT FROM terms make the match exact. A winner is unique per key, so no row repeats. */
            /* #4394 and #8139: the interval filter sits on each measure, not on the pass, so the text pick below sees
               every row of the group as the lookup it replaced did, a first-sighting, reset or gap row (interval 0)
               included, while no measure takes such a row into a sum, an extreme, a handle or a count;
               last_execution_time is an observation and stays over every row. */
            SELECT
                database_name,
                query_hash,
                host_object_name,
                CAST(SUM(delta_execution_count) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_executions,
                CAST(SUM(delta_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_cpu_us,
                CAST(SUM(delta_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_elapsed_us,
                CAST(SUM(delta_logical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_reads,
                CAST(SUM(delta_logical_writes) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_writes,
                CAST(SUM(delta_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_physical_reads,
                CAST(SUM(delta_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_rows,
                CAST(SUM(delta_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_spills,
                MIN(min_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_dop,
                MAX(max_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_dop,
                MIN(min_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_worker_time,
                MAX(max_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_worker_time,
                MIN(min_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_elapsed_time,
                MAX(max_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_elapsed_time,
                MAX(query_plan_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS query_plan_hash,
                MAX(sql_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS sql_handle,
                MAX(plan_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_handle,
                /* An observation, not a measure: the newest time the plan ran, read over every row of the group, a
                   zero-interval row included, as the Viewer reads it. */
                MAX(last_execution_time) AS last_execution_time,
                MAX(creation_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS creation_time,
                MIN(min_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_physical_reads,
                MAX(max_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_physical_reads,
                MIN(min_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_rows,
                MAX(max_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_rows,
                MIN(min_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_grant_kb,
                MAX(max_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_grant_kb,
                MIN(min_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_grant_kb,
                MAX(max_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_grant_kb,
                MIN(min_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_ideal_grant_kb,
                MAX(max_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_ideal_grant_kb,
                MIN(min_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_spills,
                MAX(max_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_spills,
                MIN(min_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_reserved_threads,
                MAX(max_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_reserved_threads,
                MIN(min_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_threads,
                MAX(max_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_threads,
                MAX(total_clr_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS total_clr_time,
                MAX(plan_generation_num) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_generation_num,
                MAX(CAST(delta_worker_time AS double precision) / NULLIF(sample_interval_seconds, 0) / 1000.0) AS worker_time_per_second,
                /* #2012: how many DISTINCT statement texts this hash group merged. query_hash is a
                   SHAPE hash — INSERT...EXEC statements naming DIFFERENT callee procs share one
                   (reproduced live), and ad-hoc literal variants collapse too — so a group with
                   distinct_texts > 1 is a BLEND whose representative text below is one member, not
                   the statement. Counted over the #1767 content digest already on every row (~free);
                   COUNT(DISTINCT) skips NULLs, so 0 means only pre-dimension legacy rows, which age
                   out with raw retention. */
                COUNT(DISTINCT query_text_digest) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS distinct_texts,
                /* #8136: the group's newest text-bearing row, picked in this pass over the winners' rows so latest_text
                   below is a lookup on the capped rows and not a third read of the window. The pick is a MAX over a byte
                   key that sorts the way the lookup used to: collection_time first (timestamp_send is its microseconds,
                   big-endian, positive for any collection date), then collection_id (the row collected last wins a tie;
                   int8send of a positive id), then the row's text as a flag byte and payload: 0x00 and the inline text
                   when the row carries one (pre-dimension rows only; v_query_stats' COALESCE prefers it), else 0x01 and
                   the 32-byte digest. Only rows that carry a text or a digest take part, which is the row the view gives
                   a text for. A MAX keeps one value per group and has a combine step, so the aggregate stays partial and
                   parallel where the planner wants it; an ordered array aggregate loses both. ByteaMaxSql writes the MAX in the
                   form PostgreSQL 16 and 17 run too, which have no max(bytea) (#9802). */
                {ByteaMaxSql.LatestTextKey("q.")} AS latest_text_key,
                MAX(w.rank_metric) AS rank_metric,
                MAX(w.rank_cpu) AS rank_cpu
            FROM (
                /* #8570: the window's rows of the winners' query hashes only, through idx_query_stats_server_hash_time
                   (server_id, query_hash, collection_time) where a store has it. The join below used to be the only thing that
                   narrowed this pass to the winners, so a 24-hour window scanned every row it had a second time (360,000 rows
                   and 36,700 pages to build 25 wide rows; 37,700 pages in all against 73,100 here). The equality is plain (an
                   IN semi-join, so a hash shared by two winners is read once, not once a winner) and cannot match a NULL
                   hash, so the second arm reads the NULL-hash rows, and only when a winner has a NULL hash. The join below stays
                   the exact NULL-safe match, so the groups and every figure are unchanged. */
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
                ON  COALESCE(query_hash, '') = COALESCE(w.win_query_hash, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND query_hash IS NOT DISTINCT FROM w.win_query_hash
                AND host_object_name IS NOT DISTINCT FROM w.win_host_object_name
            GROUP BY database_name, query_hash, host_object_name
        ),
        latest_text AS MATERIALIZED (
            /* #5309, #8136: the representative text of EVERY ranked group, resolved for the capped rows only. Pass 2
               carries each group's newest text-bearing row out of its read of the winners' rows (latest_text_key: 8
               bytes of time, 8 of collection id, a flag byte at offset 16, then the payload from byte 18), so this reads
               at most $7 rows and the dimension: the inline text when that row has one (flag 0x00, pre-dimension rows
               only), else its digest (flag 0x01) resolved from query_text_dim, the rule v_query_stats' COALESCE gives.
               A digest resolves here unless its dimension row is missing, which the collector allows (#7419: a
               fact row is committed before its dimension row, and a failed dimension write is not retried);
               orphans and fallback_text below cover that key the way the lookup did. The group's own host object
               keeps one caller's text from labelling another's (#2012). MATERIALIZED, because the join to it below is
               NULL-safe (IS NOT DISTINCT FROM), which PostgreSQL cannot hash: left plain, it inlines this CTE into a
               nested loop and re-runs it per ranked row (a 120-candidate round scanned the 20,000-row query_text_dim
               10,000 times, 9,975 ms; materialized, 805 ms, same rows). The CTE is read once and the join probes its
               result. */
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
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.host_object_name,
            r.query_plan_hash,
            r.sql_handle,
            r.plan_handle,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_reads,
            r.total_writes,
            r.total_physical_reads,
            r.total_rows,
            r.total_spills,
            r.min_dop,
            r.max_dop,
            r.min_worker_time,
            r.max_worker_time,
            r.min_elapsed_time,
            r.max_elapsed_time,
            COALESCE(t.query_text, f.query_text) AS query_text,
            r.distinct_texts,
            CAST(1 AS bigint) AS distinct_query_hashes,
            r.last_execution_time,
            r.creation_time,
            r.min_physical_reads,
            r.max_physical_reads,
            r.min_rows,
            r.max_rows,
            r.min_grant_kb,
            r.max_grant_kb,
            r.min_used_grant_kb,
            r.max_used_grant_kb,
            r.min_ideal_grant_kb,
            r.max_ideal_grant_kb,
            r.min_spills,
            r.max_spills,
            r.min_reserved_threads,
            r.max_reserved_threads,
            r.min_used_threads,
            r.max_used_threads,
            r.total_clr_time,
            r.plan_generation_num,
            r.worker_time_per_second,
            /* #5313: how many candidates pass 1 produced, so the caller can tell a short page that has more
               candidates behind it from one that has run out. Last column: every earlier ordinal is unchanged. */
            ROW_NUMBER() OVER (ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash, r.host_object_name) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_text AS t
            ON  t.database_name IS NOT DISTINCT FROM r.database_name
            AND t.query_hash IS NOT DISTINCT FROM r.query_hash
            AND t.host_object_name IS NOT DISTINCT FROM r.host_object_name
        LEFT JOIN fallback_text AS f
            ON  f.database_name IS NOT DISTINCT FROM r.database_name
            AND f.query_hash IS NOT DISTINCT FROM r.query_hash
            AND f.host_object_name IS NOT DISTINCT FROM r.host_object_name
        WHERE COALESCE(t.query_text, f.query_text) IS NULL OR COALESCE(t.query_text, f.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash, r.host_object_name
        LIMIT $4
        )
        /* The candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed still reports it (an empty page used to read as exhausted). page_ord is NULL on that
           row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM winners) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>
    /// The top-queries read rolled up so proc-hosted dynamic SQL ranks as its parent (#2235): <c>query_hash</c> is a shape hash, so
    /// per-value literals fragment one statement across many hashes. A sibling const because Postgres cannot parameterize
    /// <c>GROUP BY</c>.
    /// <para>Ad-hoc rows have <c>host_object_name = NULL</c>, which a bare <c>GROUP BY</c> would pool into one row per database, so the
    /// <c>CASE</c> keys them on their own <c>query_hash</c> (#2012). <c>query_hash</c> in a rolled-up row is one member of the group,
    /// as <c>query_text</c> is when <c>distinct_texts &gt; 1</c>.</para>
    /// </summary>
    public static readonly string TopQueriesByHostObjectSql = $"""
        WITH winners AS MATERIALIZED (
            /* #5226 pass 1 of 2: rank every group of the window on NARROW columns. The wide row (forty
               aggregates and the distinct-text count) forces a sort of wide rows when it shares the
               GROUP BY that ranks, so the ranking runs here without it and pass 2 builds the wide row for the
               winners only. Everything that decides which groups exist or survive is repeated from the shipped
               statement unchanged: the window, the database filter and the interval filter, the grouping key,
               both HAVING predicates and the parallelism floor below. The rank anchor below is the chosen ranking's sum (the
               anchor TopRankings.Apply replaces, exactly once), rank_cpu the CPU tie-break. Both sort NULLS LAST
               (PostgreSQL leads a DESC sort with NULL), and the group key (database, host object, then the CASE key below) ends the ORDER BY so the order is
               total: ties no longer fall to plan order. */
            SELECT
                database_name AS win_database_name,
                host_object_name AS win_host_object_name,
                CASE WHEN host_object_name IS NULL THEN query_hash END AS win_group_hash,
                $RANK$ AS rank_metric,
                SUM(delta_worker_time) AS rank_cpu
            FROM query_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 8)}
            /*TAG:hash:query_hash*/
            /* #4394: same first-collection exclusion as TopQueriesSql — see its note. */
            AND   {TimescaleSupport.IntervalHonestSourceFilter}
            /* #2235: proc-hosted rows collapse to one row per (database, host object) — every literal
               fragment of one statement lands together. Ad-hoc rows (host_object_name NULL) fall to the
               CASE and stay keyed on their OWN query_hash, so they group exactly as the default read does;
               without that arm every unrelated ad-hoc statement in a database would pool into one row. */
            GROUP BY database_name, host_object_name,
                     CASE WHEN host_object_name IS NULL THEN query_hash END
            HAVING (SUM(delta_execution_count) > 0 OR SUM(delta_elapsed_time) > 0)
            /* #3541 A13: same in-query parallelism floor as TopQueriesSql — see its note. Under the rollup
               the group's max_dop is the max across every fragment, so a procedure whose dynamic SQL went
               parallel in ANY fragment passes parallel_only, which is the question being asked. */
            AND COALESCE(MAX(max_dop), 0) >= $6
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, win_database_name, win_host_object_name, win_group_hash
            /* #5313: $7 is the candidate limit — see TopQueriesSql. The final LIMIT stays $4. */
            LIMIT $7
        ),
        ranked AS (
            /* #5226 pass 2 of 2: the wide row for pass 1's winners, over the same window and filters. The match
               is on the grouping key, NULL-safe, with the CASE key computed the way pass 1 grouped it: a proc-hosted
               group matches on (database, host object) and EVERY fragment hash, an ad-hoc group on its own hash
               (NULL host object and NULL hash included). The COALESCE equalities are only the hashable pre-filter
               (see TopQueriesSql); the IS NOT DISTINCT FROM terms make the match exact. */
            /* #4394 and #8138: the interval filter sits on each measure, not on the pass, so the text pick below sees
               every row of the group as the lookup it replaced did, a first-sighting, reset or gap row (interval 0)
               included, while no measure takes such a row into a sum, an extreme, a handle or a count;
               last_execution_time is an observation and stays over every row. */
            SELECT
                database_name,
                MAX(query_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS query_hash,
                host_object_name,
                CAST(SUM(delta_execution_count) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_executions,
                CAST(SUM(delta_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_cpu_us,
                CAST(SUM(delta_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_elapsed_us,
                CAST(SUM(delta_logical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_reads,
                CAST(SUM(delta_logical_writes) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_writes,
                CAST(SUM(delta_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_physical_reads,
                CAST(SUM(delta_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_rows,
                CAST(SUM(delta_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS bigint) AS total_spills,
                MIN(min_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_dop,
                MAX(max_dop) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_dop,
                MIN(min_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_worker_time,
                MAX(max_worker_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_worker_time,
                MIN(min_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_elapsed_time,
                MAX(max_elapsed_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_elapsed_time,
                MAX(query_plan_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS query_plan_hash,
                MAX(sql_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS sql_handle,
                MAX(plan_handle) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_handle,
                /* An observation, not a measure: the newest time the plan ran, read over every row of the group, a
                   zero-interval row included, as the Viewer reads it. */
                MAX(last_execution_time) AS last_execution_time,
                MAX(creation_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS creation_time,
                MIN(min_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_physical_reads,
                MAX(max_physical_reads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_physical_reads,
                MIN(min_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_rows,
                MAX(max_rows) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_rows,
                MIN(min_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_grant_kb,
                MAX(max_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_grant_kb,
                MIN(min_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_grant_kb,
                MAX(max_used_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_grant_kb,
                MIN(min_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_ideal_grant_kb,
                MAX(max_ideal_grant_kb) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_ideal_grant_kb,
                MIN(min_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_spills,
                MAX(max_spills) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_spills,
                MIN(min_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_reserved_threads,
                MAX(max_reserved_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_reserved_threads,
                MIN(min_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS min_used_threads,
                MAX(max_used_threads) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS max_used_threads,
                MAX(total_clr_time) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS total_clr_time,
                MAX(plan_generation_num) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS plan_generation_num,
                MAX(CAST(delta_worker_time AS double precision) / NULLIF(sample_interval_seconds, 0) / 1000.0) AS worker_time_per_second,
                COUNT(DISTINCT query_text_digest) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS distinct_texts,
                /* #2235: the fragment count IS the finding — 21 here is why a per-hash ranking missed it. */
                COUNT(DISTINCT query_hash) FILTER (WHERE {TimescaleSupport.IntervalHonestSourceFilter}) AS distinct_query_hashes,
                /* #8138: the group's newest text-bearing row, picked in this pass over the winners' rows so latest_text
                   below is a lookup on the capped rows and not a third read of the window: the same byte-key MAX as
                   TopQueriesSql's pass 2 (collection time, collection id, then a flag byte and the inline text or the
                   digest; see its note). This pass groups by the lens's key, so a proc-hosted group's pick is the newest
                   text of ANY of its fragments and an ad-hoc group's the newest of its own hash. The pick sits inside
                   this pass's tag filter (#5984), so under a tag it is the newest text of the group's TAGGED fragments,
                   the rows the row's measures come from; fallback_text below carries the same token. */
                {ByteaMaxSql.LatestTextKey("q.")} AS latest_text_key,
                MAX(w.rank_metric) AS rank_metric,
                MAX(w.rank_cpu) AS rank_cpu
            FROM query_stats AS q
            JOIN winners AS w
                ON  COALESCE(host_object_name, '') = COALESCE(w.win_host_object_name, '')
                AND COALESCE(CASE WHEN host_object_name IS NULL THEN query_hash END, '') = COALESCE(w.win_group_hash, '')
                AND database_name IS NOT DISTINCT FROM w.win_database_name
                AND host_object_name IS NOT DISTINCT FROM w.win_host_object_name
                AND CASE WHEN host_object_name IS NULL THEN query_hash END IS NOT DISTINCT FROM w.win_group_hash
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
            /*TAG:hash:query_hash*/
            GROUP BY database_name, host_object_name,
                     CASE WHEN host_object_name IS NULL THEN query_hash END
        ),
        latest_text AS MATERIALIZED (
            /* #5309, #8138: the representative text of EVERY ranked group, resolved for the capped rows only, as in
               TopQueriesSql. Pass 2 carries each group's newest text-bearing row (latest_text_key: 8 bytes of time, 8 of
               collection id, a flag byte at offset 16, then the payload from byte 18), so this reads at most $7 rows and
               the dimension: the inline text when that row has one (flag 0x00), else its digest (flag 0x01) resolved from
               query_text_dim. The key is the grouping key: a proc-hosted group carries its host object and a NULL group
               hash, an ad-hoc group its own hash, so the page's NULL-safe join below finds each. */
            SELECT
                k.database_name,
                k.host_object_name,
                CASE WHEN k.host_object_name IS NULL THEN k.query_hash END AS group_hash,
                COALESCE(CASE WHEN get_byte(k.latest_text_key, 16) = 0 THEN convert_from(substring(k.latest_text_key FROM 18), 'UTF8') END, d.query_text) AS query_text
            FROM ranked AS k
            LEFT JOIN query_text_dim AS d ON d.digest = CASE WHEN get_byte(k.latest_text_key, 16) = 1 THEN substring(k.latest_text_key FROM 18) END
        ),
        orphans AS MATERIALIZED (
            /* #7419: the collector commits a fact row whose text digest has no dimension row (the dimension write follows
               the facts, and a failed one is not retried), so a pick can carry a digest the dimension cannot resolve.
               These are the capped rows whose pick did not resolve: a key that has a pick but no text. */
            SELECT k.database_name, k.host_object_name, CASE WHEN k.host_object_name IS NULL THEN k.query_hash END AS group_hash
            FROM ranked AS k
            JOIN latest_text AS t
                ON  t.database_name IS NOT DISTINCT FROM k.database_name
                AND t.host_object_name IS NOT DISTINCT FROM k.host_object_name
                AND t.group_hash IS NOT DISTINCT FROM CASE WHEN k.host_object_name IS NULL THEN k.query_hash END
            WHERE k.latest_text_key IS NOT NULL
            AND   t.query_text IS NULL
        ),
        fallback_text AS MATERIALIZED (
            /* The lookup latest_text replaced, run for the orphan keys only: the newest row of each whose inline text or
               dimension row exists, the rule v_query_stats' COALESCE gives, keyed as the lens groups (a proc-hosted group
               takes the newest text of ANY of its fragments). It carries the tag token pass 2 carries, so under a tag it
               reads the group's tagged fragments only, the rows the pick and the measures read. The EXISTS over orphans is
               an init plan that gates the window scan (a one-time filter in the plan), so with no orphans the window is not
               read at all; with one, this reads the window for that key's rows, as every read did before #8138.
               MATERIALIZED for the same reason latest_text is. */
            SELECT
                l.database_name,
                l.host_object_name,
                l.group_hash,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM
            (
                SELECT DISTINCT ON (q.database_name, q.host_object_name, CASE WHEN q.host_object_name IS NULL THEN q.query_hash END)
                    q.database_name,
                    q.host_object_name,
                    CASE WHEN q.host_object_name IS NULL THEN q.query_hash END AS group_hash,
                    q.query_text,
                    q.query_text_digest
                FROM query_stats AS q
                JOIN orphans AS o
                    ON  COALESCE(q.host_object_name, '') = COALESCE(o.host_object_name, '')
                    AND COALESCE(CASE WHEN q.host_object_name IS NULL THEN q.query_hash END, '') = COALESCE(o.group_hash, '')
                    AND q.database_name IS NOT DISTINCT FROM o.database_name
                    AND q.host_object_name IS NOT DISTINCT FROM o.host_object_name
                    AND CASE WHEN q.host_object_name IS NULL THEN q.query_hash END IS NOT DISTINCT FROM o.group_hash
                WHERE q.server_id = $1
                AND   q.collection_time > $2
                AND   q.collection_time <= $3
                /*TAG:hash:q.query_hash*/
                AND   EXISTS (SELECT 1 FROM orphans)
                AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                ORDER BY q.database_name, q.host_object_name, CASE WHEN q.host_object_name IS NULL THEN q.query_hash END, q.collection_time DESC, q.collection_id DESC
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.host_object_name,
            r.query_plan_hash,
            r.sql_handle,
            r.plan_handle,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.total_reads,
            r.total_writes,
            r.total_physical_reads,
            r.total_rows,
            r.total_spills,
            r.min_dop,
            r.max_dop,
            r.min_worker_time,
            r.max_worker_time,
            r.min_elapsed_time,
            r.max_elapsed_time,
            COALESCE(t.query_text, f.query_text) AS query_text,
            r.distinct_texts,
            r.distinct_query_hashes,
            r.last_execution_time,
            r.creation_time,
            r.min_physical_reads,
            r.max_physical_reads,
            r.min_rows,
            r.max_rows,
            r.min_grant_kb,
            r.max_grant_kb,
            r.min_used_grant_kb,
            r.max_used_grant_kb,
            r.min_ideal_grant_kb,
            r.max_ideal_grant_kb,
            r.min_spills,
            r.max_spills,
            r.min_reserved_threads,
            r.max_reserved_threads,
            r.min_used_threads,
            r.max_used_threads,
            r.total_clr_time,
            r.plan_generation_num,
            r.worker_time_per_second,
            /* #5313: candidates pass 1 produced (last column) - see TopQueriesSql. */
            ROW_NUMBER() OVER (ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.host_object_name, r.query_hash) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_text AS t
            ON  t.database_name IS NOT DISTINCT FROM r.database_name
            AND t.host_object_name IS NOT DISTINCT FROM r.host_object_name
            AND t.group_hash IS NOT DISTINCT FROM CASE WHEN r.host_object_name IS NULL THEN r.query_hash END
        LEFT JOIN fallback_text AS f
            ON  f.database_name IS NOT DISTINCT FROM r.database_name
            AND f.host_object_name IS NOT DISTINCT FROM r.host_object_name
            AND f.group_hash IS NOT DISTINCT FROM CASE WHEN r.host_object_name IS NULL THEN r.query_hash END
        WHERE COALESCE(t.query_text, f.query_text) IS NULL OR COALESCE(t.query_text, f.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.host_object_name, r.query_hash
        LIMIT $4
        )
        /* The candidate count rides on its own row, joined to the page, so a round whose candidates were
           ALL trimmed still reports it (an empty page used to read as exhausted). page_ord is NULL on that
           row, which is how the caller tells it from a page row. */
        SELECT p.*, c.candidate_count
        FROM (SELECT COUNT(*) AS candidate_count FROM winners) AS c
        LEFT JOIN page AS p ON TRUE
        ORDER BY p.page_ord
        """;

    /// <summary>
    /// The hourly-tier twin of <see cref="TopQueriesSql"/> (#4231), over <c>query_stats_hourly</c> / <c>query_stats_interval_hourly</c>,
    /// routed through <see cref="RollupCoverage.StitchedRelationSql"/>. The rollup has no <c>host_object_name</c> or <c>query_text</c>,
    /// so it groups by <c>(database_name, query_hash)</c> and a proc-hosted statement collapses (the tool's <c>precision_note</c>).
    /// <c>query_text</c> comes from one lookup over the raw rows (#5309), WAITFOR shells drop after the over-fetch (#5313), and the
    /// rollup's per-collection min/max columns are not selected. $1 server_id, $2/$3 window (naive UTC, $3 exclusive), $4 top,
    /// $5 database filter (NULL = all), $6 candidate limit (#5313), $7 databases to leave out (#7725), $8 materialization ceiling
    /// (naive UTC), bound only when known.
    /// <para>Placeholders: <c>$FROM$</c> is the stitched relation's answer (string.Replace, the SQL holds braces), <c>$CEIL$</c> becomes
    /// <c>AND f.bucket &lt; $8</c> or nothing, <c>$IOSUMS$</c> (#5329) the three reads/writes sums on <c>query_stats_io_hourly</c>
    /// or typed NULLs on the stitched relation. <c>min_dop</c> and host-object grouping need raw columns and never reach this const.</para>
    /// <para>#10111: ranking sums are double precision, as in <c>ViewerDataService.BuildTopQueriesHourlySql</c>, because numeric states
    /// made the aggregate rows wide enough to spill. A double is exact to 2^53 and casts back to bigint. The reader passes
    /// <c>floatSums: true</c> to <see cref="TopRankings.Apply"/> and <see cref="TopRankings.HourlyIoFloatSums"/>.</para>
    /// </summary>
    public static readonly string TopQueriesHourlySql = $"""
        WITH ranked AS MATERIALIZED (
            SELECT
                database_name,
                query_hash,
                CAST(SUM(CAST(execution_count_sum AS double precision)) AS bigint) AS total_executions,
                CAST(SUM(CAST(worker_time_sum AS double precision)) AS bigint) AS total_cpu_us,
                CAST(SUM(CAST(elapsed_time_sum AS double precision)) AS bigint) AS total_elapsed_us,
                MAX(sql_handle) AS sql_handle,
                $IOSUMS$,
                $RANK$ AS rank_metric,
                SUM(CAST(worker_time_sum AS double precision)) AS rank_cpu
            FROM $FROM$
            WHERE server_id = $1
            AND   bucket >= $2
            AND   bucket < $3$CEIL$
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
           {DatabaseFilter.ExcludeClause("database_name", 7)}
            /*TAG:hash:query_hash*/
            GROUP BY database_name, query_hash
            HAVING (SUM(CAST(execution_count_sum AS double precision)) > 0 OR SUM(CAST(elapsed_time_sum AS double precision)) > 0)
            ORDER BY rank_metric DESC NULLS LAST, rank_cpu DESC NULLS LAST, database_name, query_hash
            /* #5313: $6 is the candidate limit (top plus five on the first round, larger when the WAITFOR trim left
               the page short) - see TopQueriesSql. The final LIMIT stays $4. */
            LIMIT $6
        ),
        latest_in_window AS (
            /* #5309: the representative text of EVERY ranked hash, one index probe per ranked key. This used
               to read every raw row of the window and hash join it to the ranked keys (1,439,400 rows at 168 h
               to find 25 texts, 3.7 of 4.4 seconds), which puts the raw scan back into the tier whose point is
               not to touch raw. Now each ranked key takes its newest row in the window from
               idx_query_stats_server_hash_time (server_id, query_hash, collection_time DESC), stopping at the
               first row that has a text, so the rows read are bounded by the ranked keys, not by the window. The
               hash match is the indexable equality; the NULL-hash key (IS NOT DISTINCT FROM, as before) has its
               own arm, so a NULL-keyed group still gets its text. The text is resolved from query_text_dim for
               that one row afterwards (see TopQueriesSql). Raw collection_time is stamped per collection, the
               rollup's bucket at its start, so the window is [$2, $3) as the rollup reads it. */
            SELECT
                rk.database_name,
                rk.query_hash,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM ranked AS rk
            CROSS JOIN LATERAL
            (
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE rk.query_hash IS NOT NULL
                    AND   q.server_id = $1
                    AND   q.query_hash = rk.query_hash
                    AND   q.database_name IS NOT DISTINCT FROM rk.database_name
                    AND   q.collection_time >= $2
                    AND   q.collection_time < $3
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                UNION ALL
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE rk.query_hash IS NULL
                    AND   q.server_id = $1
                    AND   q.query_hash IS NULL
                    AND   q.database_name IS NOT DISTINCT FROM rk.database_name
                    AND   q.collection_time >= $2
                    AND   q.collection_time < $3
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                ORDER BY collection_time DESC, collection_id DESC
                LIMIT 1
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        missing AS MATERIALIZED (
            /* The rollup outlives raw, so a window past raw retention holds no raw row of its own. The old
               lookup was not bounded by the window and still found a text from raw's newer rows; this keeps
               that, for the ranked keys the window pass found nothing for. When none are missing the next CTE
               joins an empty set and reads nothing. */
            SELECT rk.database_name, rk.query_hash
            FROM ranked AS rk
            WHERE NOT EXISTS
            (
                SELECT 1
                FROM latest_in_window AS lw
                WHERE lw.database_name IS NOT DISTINCT FROM rk.database_name
                AND   lw.query_hash IS NOT DISTINCT FROM rk.query_hash
            )
        ),
        latest_any AS MATERIALIZED (
            /* #5299 round 2 (N1): the same per-key probe as latest_in_window, with no window bound - the newest row
               of the key that has a text, wherever it lies. This used to be one scan of every raw row of the
               server, joined to the missing keys, which no index can serve (1,440,000 rows at 168 h to find a few
               texts, once per round, and the refill rounds of #5313 make a missing key near-certain on a window past
               raw retention). Now each missing key is one probe of idx_query_stats_server_hash_time, so the rows read
               are bounded by the missing keys, not by the table. MATERIALIZED for the reason latest_text is: the
               NULL-safe join to the ranked rows cannot hash, and an inlined lookup re-runs once per ranked row. */
            SELECT
                m.database_name,
                m.query_hash,
                COALESCE(l.query_text, d.query_text) AS query_text
            FROM missing AS m
            CROSS JOIN LATERAL
            (
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE m.query_hash IS NOT NULL
                    AND   q.server_id = $1
                    AND   q.query_hash = m.query_hash
                    AND   q.database_name IS NOT DISTINCT FROM m.database_name
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                UNION ALL
                (
                    SELECT q.query_text, q.query_text_digest, q.collection_time, q.collection_id
                    FROM query_stats AS q
                    WHERE m.query_hash IS NULL
                    AND   q.server_id = $1
                    AND   q.query_hash IS NULL
                    AND   q.database_name IS NOT DISTINCT FROM m.database_name
                    AND   (q.query_text IS NOT NULL OR EXISTS (SELECT 1 FROM query_text_dim AS d0 WHERE d0.digest = q.query_text_digest))
                    ORDER BY q.collection_time DESC, q.collection_id DESC
                    LIMIT 1
                )
                ORDER BY collection_time DESC, collection_id DESC
                LIMIT 1
            ) AS l
            LEFT JOIN query_text_dim AS d ON d.digest = l.query_text_digest
        ),
        page AS (
        SELECT
            r.database_name,
            r.query_hash,
            r.total_executions,
            r.total_cpu_us,
            r.total_elapsed_us,
            r.sql_handle,
            COALESCE(w.query_text, a.query_text) AS query_text,
            /* #5329: the three sums only query_stats_io_hourly keeps (typed NULLs on the stitched shape, so the
               page has one layout). */
            r.total_logical_reads,
            r.total_physical_reads,
            r.total_logical_writes,
            /* #5313: candidates pass 1 produced (last column) - see TopQueriesSql. */
            ROW_NUMBER() OVER (ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash) AS page_ord
        FROM ranked AS r
        LEFT JOIN latest_in_window AS w
            ON  w.database_name IS NOT DISTINCT FROM r.database_name
            AND w.query_hash IS NOT DISTINCT FROM r.query_hash
        LEFT JOIN latest_any AS a
            ON  a.database_name IS NOT DISTINCT FROM r.database_name
            AND a.query_hash IS NOT DISTINCT FROM r.query_hash
        WHERE COALESCE(w.query_text, a.query_text) IS NULL OR COALESCE(w.query_text, a.query_text) NOT LIKE 'WAITFOR%'
        ORDER BY r.rank_metric DESC NULLS LAST, r.rank_cpu DESC NULLS LAST, r.database_name, r.query_hash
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

    /// <summary>#9147: the fewest whole hours worth reading from the rollup. A shorter mid saves little.</summary>
    internal static readonly TimeSpan MinHourlyMid = QueryTagRollupIoMid.MinMid;

    /// <summary>
    /// The oldest <c>collection_time</c> this server has inside the window (#2364). A separate probe because
    /// <see cref="QueryStoreTopSql"/> returns the top N by cost, not by time. Bounded on both sides, so it prunes chunks and stops at
    /// the first row. $1 server_id, $2/$3 window (naive UTC). This is <see cref="RawWindowFloor.FloorSql"/> for
    /// <see cref="RawWindowFloor.Table.QueryStoreStats"/>, kept under its name because <c>DarlingMcpQueryStoreClutterTools</c> reaches it.
    /// </summary>
    public static readonly string QueryStoreWindowFloorSql = RawWindowFloor.FloorSql(RawWindowFloor.Table.QueryStoreStats);

    /// <summary>
    /// The interval-table read's window, <c>first_execution_time</c> range and database predicates, shared by
    /// <see cref="QueryStoreTopTablePrefix"/> and <see cref="QueryStoreWindowProbeTableRowsSql"/>. The floor carries
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>, which <see cref="QueryStoreIntervalWide.WithEdgeMargin"/> narrows in
    /// both. $2 the gate's <c>ReadStart</c>, $3 window end (exclusive), $5 databases. Declared above its users because static
    /// initializers run in textual order.
    /// </summary>
    private static readonly string QueryStoreTopTableWindowSql = $$"""
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} >= $2
            AND   {{QueryStoreIntervalWide.IntervalStartExpressionSql}} < $3
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.IntervalStartFirstExecMarginSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// The table read's head (#3953): <c>query_store_interval_wide</c> already holds the latest snapshot per interval, so this reads it
    /// directly with <c>rn</c> a literal 1. $2 is the gate's <c>ReadStart</c>, the window start clamped to raw's chunk floor. The
    /// clamp is a <c>collection_time</c> while the window is placed by the interval's start (#7814), so at the floor this read omits
    /// the one interval that started before it and was collected after it, which raw still holds. $3 is a plain lower bound, never
    /// NULL. $6 is repeated because <c>execution_type_desc</c> is a <c>ranked</c> GROUP BY key and is not filtered again there.
    /// <para>Floor (#4605): neither the unique key nor <c>idx_query_store_interval_wide_first_exec</c> serves <c>collection_time</c>.
    /// <c>first_execution_time</c> is a key column, so <c>first_execution_time &gt;= $2 - </c>
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> filters index entries before the heap and drops no row (argument in
    /// that member's summary). A static readonly because the interval literal derives from a TimeSpan, and <c>$$"""</c> keeps
    /// <c>$1</c> literal.</para>
    /// <para>Upper bound (#5523, #7814): <c>first_execution_time &lt;= $3 + </c>
    /// <see cref="QueryStoreIntervalWide.IntervalStartFirstExecMarginSql"/> closes the index range, as a window that ended days ago
    /// otherwise walked every newer row. The window is placed by the interval's start, so the margin is the start-placed one the
    /// duration trend's arm 1 uses: an interval that starts before $3 can hold a first execution up to its own length after it.</para>
    /// </summary>
    private static readonly string QueryStoreTopTablePrefix = $$"""
        WITH deduped AS (
            SELECT
                *,
                1 AS rn
            FROM query_store_interval_wide
            WHERE server_id = $1
            /* #7814: placed by the interval's start, as the raw read is (QueryStoreTopRawPrefix). The first_execution_time range
               below is what ix_query_store_interval_wide_server_first_exec serves; this is a residual filter, and no collection_time
               bound is added because none could drop a row here (an interval is collected after it starts). */
        {{QueryStoreTopTableWindowSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
        ),
        """;

    /// <summary>
    /// <see cref="QueryStoreTopTablePrefix"/> with the window as two arms (#9276), for a store whose
    /// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/> is built: rows with an interval start take the one hour
    /// <c>first_execution_time</c> floor, rows without one keep the <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/> floor
    /// and read through the partial index (<see cref="QueryStoreIntervalWide.IntervalStartSplitSql"/>). Same rows, columns and parameters.
    /// </summary>
    private static readonly string QueryStoreTopTableSplitPrefix = $$"""
        WITH deduped AS (
        {{QueryStoreIntervalWide.IntervalStartSplitSql(QueryStoreTopTableSplitSelect, QueryStoreTopTableSplitTrailing)}}
        ),
        """;

    /// <summary>
    /// <see cref="QueryStoreTopTableSql"/> over <see cref="QueryStoreTopTableSplitPrefix"/>, chosen per call when
    /// <see cref="QueryStoreBackgroundIndexes.WideNullStartFirstExec"/> is built (#9276); same parameters, rows and order.
    /// </summary>
    public static readonly string QueryStoreTopTableSplitSql = QueryStoreTopTableSplitPrefix + QueryStoreTopSuffix;

    /// <summary>
    /// The table twin of <see cref="QueryStoreTopSql"/> (#3953): reads <c>query_store_interval_wide</c> instead of the raw dedupe and
    /// shares <see cref="QueryStoreTopSuffix"/>. Chosen per call by <see cref="QueryStoreIntervalWide.ReadsTableAsync"/>, and every
    /// filter combination must agree with <see cref="QueryStoreTopSql"/>. $1 server_id, $2 the gate's <c>ReadStart</c>, $3 window end
    /// (naive UTC), $4 top, $5 database, $6 execution outcome. Declared after <see cref="QueryStoreTopTablePrefix"/> because static
    /// initializers run in textual order.
    /// </summary>
    public static readonly string QueryStoreTopTableSql = QueryStoreTopTablePrefix + QueryStoreTopSuffix;

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s leading edge, <c>[$2, S)</c> of the wide table by <c>collection_time</c> with the
    /// <c>first_execution_time</c> range, shared with <see cref="QueryStoreWindowProbeDailyRowsSql"/>. $1 server_id, $2 the gate's
    /// <c>ReadStart</c>, $5 databases, $8 <c>S</c>. Declared above its users.
    /// </summary>
    internal static readonly string QueryStoreTopDailyLeadingEdgeSql = $$"""
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time < $8::date
            AND   first_execution_time >= $2 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time < $8::date + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// <see cref="QueryStoreTopDailyTableSql"/>'s trailing edge, <c>[E, $3)</c> of the wide table, as
    /// <see cref="QueryStoreTopDailyLeadingEdgeSql"/> is for the leading one. $3 window end, $9 <c>E</c>.
    /// </summary>
    internal static readonly string QueryStoreTopDailyTrailingEdgeSql = $$"""
            FROM query_store_interval_wide
            WHERE server_id = $1
            AND   collection_time >= $9::date
            AND   collection_time < $3
            AND   first_execution_time >= $9::date - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   first_execution_time <= $3 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   ($5::text[] IS NULL OR database_name = ANY($5))
        """;

    /// <summary>
    /// The long-window read (#5094): <see cref="QueryStoreTopTableSql"/>'s answer with a run of whole UTC days taken from
    /// <c>collect.query_store_top_daily</c>. $1 server_id, $2 the gate's <c>ReadStart</c>, $3 window end (exclusive), $4 top, $5
    /// database, $6 execution outcome, $7 module, $8 <c>S</c> and $9 <c>E</c> (dates): days <c>[S, E)</c> come from the summary and the
    /// edges <c>[$2, S)</c> and <c>[E, $3)</c> from the wide table by <c>collection_time</c> with the table read's predicates. Each edge
    /// ends at its own window end plus <see cref="QueryStoreIntervalWide.FirstExecUpperSlack"/> (#5523), so an edge reads about a day
    /// of rows, not every newer one. A partial first or last day, and any day without a built row, is exact.
    /// <para>Every arm is projected as recombinable parts: the execution count and, per averaged column, <c>avg * execution_count</c>
    /// as <c>numeric</c> (the summary stores it as <c>&lt;col&gt;_wsum</c>, V240, #7169). <c>ranked</c> groups the unioned rows by the
    /// table read's keys, computes <c>SUM(wsum) / NULLIF(SUM(ec), 0)</c> and ranks on <c>SUM(duration_wsum)</c>
    /// (<see cref="QueryStoreTopDailyRankedSql"/>). In the clean case it equals the table read bit for bit: the weighted sum is exact
    /// in a double below 2^53, and here it is an exact <c>numeric</c> sum converted once, so both are one rounded division of the same
    /// two numbers. $7 filters before the GROUP BY, as the table read does. The text join, WAITFOR exclusion and ordering are
    /// <see cref="QueryStoreTopTail"/>.</para>
    /// <para>Window placement (#7814): the raw and table reads place a window by the interval's start. This read keeps its edge arms
    /// and the days summary on <c>collection_time</c> and whole UTC days, because a continuous aggregate buckets on one column. It
    /// only runs with at least one whole built day in <c>[ReadStart, end)</c>, so the offset is at the two outer edges and under one
    /// interval.</para>
    /// <para>Approximate only through the summary's staleness: a row written into a day after it was built is missed, and a row whose
    /// <c>collection_time</c> moves into the next day is counted twice until the second pass (V161 comment in <c>PgMigrations</c>, the
    /// <see cref="QueryStoreTopDaily"/> header). A static readonly like <see cref="QueryStoreTopTableSql"/>.</para>
    /// </summary>
    public static readonly string QueryStoreTopDailyTableSql = $$"""
        WITH parts AS NOT MATERIALIZED (
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                CAST(execution_count AS numeric) AS ec,
                CAST(avg_duration_us AS numeric) * execution_count AS duration_wsum,
                CAST(avg_cpu_time_us AS numeric) * execution_count AS cpu_wsum,
                CAST(avg_logical_io_reads AS numeric) * execution_count AS reads_wsum,
                CAST(avg_logical_io_writes AS numeric) * execution_count AS writes_wsum,
                CAST(avg_physical_io_reads AS numeric) * execution_count AS physical_wsum,
                CAST(avg_rowcount AS numeric) * execution_count AS rowcount_wsum,
                last_execution_time, query_plan_hash
        {{QueryStoreTopDailyLeadingEdgeSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
            UNION ALL
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                CAST(execution_count AS numeric) AS ec,
                CAST(avg_duration_us AS numeric) * execution_count,
                CAST(avg_cpu_time_us AS numeric) * execution_count,
                CAST(avg_logical_io_reads AS numeric) * execution_count,
                CAST(avg_logical_io_writes AS numeric) * execution_count,
                CAST(avg_physical_io_reads AS numeric) * execution_count,
                CAST(avg_rowcount AS numeric) * execution_count,
                last_execution_time, query_plan_hash
        {{QueryStoreTopDailyTrailingEdgeSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
            UNION ALL
            SELECT
                database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, module_name,
                execution_count_sum,
                avg_duration_us_wsum,
                avg_cpu_time_us_wsum,
                avg_logical_io_reads_wsum,
                avg_logical_io_writes_wsum,
                avg_physical_io_reads_wsum,
                avg_rowcount_wsum,
                last_execution_time_max, query_plan_hash_max
        {{QueryStoreTopDailyDaysSql}}
            AND   ($6::text IS NULL OR execution_type_desc = $6)
        ),

        """ + QueryStoreTopDailyRankedSql + QueryStoreTopTail;

    /// <summary>#3953: below this window the table's extra round trips cost more than they save, so the gate reads raw.
    /// Shared with the by-tag rollup (#5971), not <see cref="QueryStoreIntervalWide.GridWideMinWindow"/>.</summary>
    public static readonly TimeSpan QueryStoreTopMinWindow = QueryStoreIntervalWide.TopMinWindow;

    /// <summary>Test-only fault injection: when set, <see cref="TryGetQueryStoreTopFromTableAsync"/>, the gated probe's table tier
    /// (<see cref="TryQueryStoreWindowHasRowsFromTableAsync"/>) and the aborts reader's table read (<c>DarlingQueryStoreAbortsReader</c>) throw
    /// the returned exception right after the gate chose the interval table. <see cref="QueryStoreWindowHasRowsOnTierAsync"/> runs no gate and
    /// does not read it. Never set by product code.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<Exception>?> TestOnlyTableReadFault = new();

    /// <summary>Test seam (#10929): the clock the interval-start-hour read compares the current hour against, so a live test can read a window
    /// that reaches "now" (the open last wide run) over seeded rows in the past. Null reads <see cref="DateTime.UtcNow"/>. Never set by product code.</summary>
    internal static readonly System.Threading.AsyncLocal<Func<DateTime>?> TestOnlyStartHoursNow = new();

    /// <summary>
    /// Interval-table rows for <see cref="QueryStoreWindowHasRowsAsync"/> (<see cref="QueryStoreTopTableWindowSql"/>), with the edge
    /// margin narrowed by <see cref="QueryStoreIntervalWide.WithEdgeMargin"/> as in the top read. $1 server_id, $2 the gate's
    /// <c>ReadStart</c>, $3 window end, $4 sample size, $5 databases.
    /// </summary>
    internal static readonly string QueryStoreWindowProbeTableRowsSql = $$"""
        SELECT database_name, query_id
        FROM query_store_interval_wide
        WHERE server_id = $1
        {{QueryStoreTopTableWindowSql}}
        """;

    /// <summary>
    /// Daily-tier rows for <see cref="QueryStoreWindowHasRowsAsync"/>: the three arms of <see cref="QueryStoreTopDailyTableSql"/>
    /// (<see cref="QueryStoreTopDailyLeadingEdgeSql"/>, <see cref="QueryStoreTopDailyTrailingEdgeSql"/>,
    /// <see cref="QueryStoreTopDailyDaysSql"/>). $1 server_id, $2 <c>ReadStart</c>, $3 window end, $4 sample size, $5 databases,
    /// $6 and $7 unused, $8 <c>S</c> and $9 <c>E</c> (dates).
    /// </summary>
    internal static readonly string QueryStoreWindowProbeDailyRowsSql = $$"""
        SELECT database_name, query_id
        {{QueryStoreTopDailyLeadingEdgeSql}}
        UNION ALL
        SELECT database_name, query_id
        {{QueryStoreTopDailyTrailingEdgeSql}}
        UNION ALL
        SELECT database_name, query_id
        {{QueryStoreTopDailyDaysSql}}
        """;

    /// <summary>The 7-day health read served from the hourly rollup (V186, #5810): the production statement behind
    /// <see cref="GetCollectionHealthAsync"/>. Its text moved to <see cref="CollectionHealthStatements.ComposedSql"/> (#6384) so the viewer
    /// reads the same statement; same parameters, columns, order and types as <see cref="CollectionHealthSql"/>, every column but
    /// <c>p95_duration_ms</c> (the upper bound of a duration bucket here) with the same value.</summary>
    public static readonly string CollectionHealthComposedSql = CollectionHealthStatements.ComposedSql;

    /// <summary>One <see cref="PerServerCollectionHealthMemo"/> per <see cref="NpgsqlDataSource"/>, weakly keyed so a
    /// disposed data source takes its memo with it. The MCP and web hosts each build their own data source, and gated-live tests
    /// run several stores in one process, which a bare static would bleed together.</summary>
    private static readonly ConditionalWeakTable<NpgsqlDataSource, PerServerCollectionHealthMemo> s_collectionHealthMemos = new();

    /// <summary>#11474: the idle waits the trend leaves out, bound as one <c>text[]</c> (upper case, as the clean wait names are stored). It is
    /// <see cref="IgnoredWaitDefaults.All"/>, the list wait statistics ignores at collection, so a row stored before an entry was added is
    /// still hidden, and the two reads cannot drift. The sp_server_diagnostics match is in the SQL text.</summary>
    private static readonly string[] TrendIgnoredWaitTypes = IgnoredWaitDefaults.All.Select(w => w.ToUpperInvariant()).ToArray();

    /// <summary>
    /// Blocked-session count per database per collection, for one server over an explicit window.
    /// <para>A session is blocked when a waiting task of it has <c>blocking_session_id > 0</c> AND <c>blocking_session_id &lt;> session_id</c>,
    /// since a parallel query's exchange threads wait on their OWN session (<c>intra_query_parallelism</c>, #7577). The count is DISTINCT
    /// sessions, not tasks. $1 server_id, $2/$3 window (naive UTC), $4 the databases as one <c>text[]</c> (#5244, NULL is every
    /// database, see <see cref="DatabaseFilter.Clause"/>).</para>
    /// <para>#7974: bucketed, the figure is the database's blocked sessions summed over the bucket and divided by EVERY collection that
    /// ran in it (nothing blocked counts 0), by the run count <see cref="WaitingTaskTrendSql"/> uses. $5 is the bucket width in minutes.</para>
    /// </summary>
    public static readonly string BlockedSessionTrendSql = $$"""
        WITH per_collection AS
        (
            SELECT
                collection_time,
                database_name,
                COUNT(DISTINCT session_id) AS blocked_count
            FROM waiting_tasks
            WHERE server_id = $1
            AND   blocking_session_id > 0
            AND   blocking_session_id <> session_id
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   database_name IS NOT NULL
            {{DatabaseFilter.All.Clause("database_name", 4)}}
            GROUP BY
                collection_time,
                database_name
        ),
        bucketed AS
        (
            SELECT
                GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                database_name,
                SUM(blocked_count) AS sum_blocked_count,
                MAX(blocked_count) AS peak_blocked_count,
                COUNT(*) AS present_count
            FROM per_collection
            GROUP BY
                1, database_name
        ),
        runs AS
        (
            SELECT
                GREATEST(date_bin(CAST($5 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
                COUNT(*) AS run_count
            FROM v_collection_log
            WHERE server_id = $1
            AND   collector_name = 'waiting_tasks'
            AND   status = 'SUCCESS'
            AND   collection_time > $2
            AND   collection_time <= $3
            GROUP BY
                1
        )
        SELECT
            b.bucket_start,
            b.database_name,
            CAST(b.sum_blocked_count AS double precision) / GREATEST(COALESCE(r.run_count, 0), b.present_count) AS avg_blocked_count,
            b.peak_blocked_count,
            CAST(GREATEST(COALESCE(r.run_count, 0), b.present_count) AS bigint) AS collection_count
        FROM bucketed AS b
        LEFT JOIN runs AS r
            ON r.bucket_start = b.bucket_start
        ORDER BY
            b.bucket_start, b.database_name
        """;

    /// <summary>How many databases have blocked sessions in the window under the same filter: the blocked series' share of the series count the
    /// bucket width is sized for (#7904). $1 server_id, $2 start, $3 end (naive UTC), $4 the databases.</summary>
    public static readonly string BlockedSessionSeriesCountSql = $$"""
        SELECT COUNT(DISTINCT database_name)
        FROM waiting_tasks
        WHERE server_id = $1
        AND   blocking_session_id > 0
        AND   blocking_session_id <> session_id
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   database_name IS NOT NULL
        {{DatabaseFilter.All.Clause("database_name", 4)}}
        """;

    /// <summary>
    /// Blocking-duration aggregate per minute, the viewer's Blocking Stats read.
    /// <para>XE blocked-process reports are the primary source. The DMV snapshot contributes ONLY when the XE source has no rows in the
    /// window (for the chosen databases), since a union would double-count one incident from two captures. $1 server_id, $2/$3 window
    /// (naive UTC), $4 the <see cref="EventWindowFloor"/> for $2: both tables are hypertables on <c>collection_time</c>, so the
    /// event-time window alone gives the planner nothing to exclude a chunk on (#4229). The floor cannot drop a row, because an event is
    /// collected after it happens.</para>
    /// <para>$5 is the databases as one <c>text[]</c> (#5244, <see cref="DatabaseFilter.Clause"/>): both arms count only the named
    /// databases, and the DMV fallback is taken only when the FILTERED <c>bpr</c> is empty, as <c>get_blocking_trend</c> does.</para>
    /// <para>Both arms leave out a parallel query waiting on itself (<see cref="BlockingWaits.NotSelfWaitSql"/>, #6645, #6705) so the
    /// count and the severity reconcile with <c>get_blocking_trend</c>.</para>
    /// </summary>
    public static readonly string BlockingDurationStatsSql = $$"""
        WITH bpr AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                COUNT(*) AS event_count,
                CAST(SUM(wait_time_ms) AS bigint) AS total_duration_ms,
                MAX(wait_time_ms) AS max_duration_ms,
                CAST(AVG(wait_time_ms) AS double precision) AS avg_duration_ms,
                'blocked-process-report' AS source
            FROM v_blocked_process_reports
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            {{DatabaseFilter.All.Clause("database_name", 5)}}
            AND   {{BlockingWaits.NotSelfWaitSql}}
            GROUP BY DATE_TRUNC('minute', event_time)
        ),
        dmv AS (
            SELECT
                DATE_TRUNC('minute', event_time) AS bucket,
                COUNT(*) AS event_count,
                CAST(SUM(wait_time_ms) AS bigint) AS total_duration_ms,
                MAX(wait_time_ms) AS max_duration_ms,
                CAST(AVG(wait_time_ms) AS double precision) AS avg_duration_ms,
                'DMV snapshot' AS source
            FROM v_dmv_blocking_snapshots
            WHERE server_id = $1 AND event_time > $2 AND event_time <= $3
            AND   collection_time >= $4
            {{DatabaseFilter.All.Clause("database_name", 5)}}
            AND   {{BlockingWaits.NotSelfWaitSql}}
            GROUP BY DATE_TRUNC('minute', event_time)
        )
        SELECT bucket, event_count, total_duration_ms, max_duration_ms, avg_duration_ms, source FROM bpr
        UNION ALL
        SELECT bucket, event_count, total_duration_ms, max_duration_ms, avg_duration_ms, source FROM dmv WHERE NOT EXISTS (SELECT 1 FROM bpr)
        ORDER BY bucket
        """;

    /* ─────────────────────────── parameter helpers ─────────────────────────── */

    private static void AddWindow(NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc)
    {
        AddInt(command, serverId);
        AddTimestamp(command, startUtc);
        AddTimestamp(command, endUtc);
    }

    private static void AddInt(NpgsqlCommand command, int value) =>
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = value });

    private static void AddText(NpgsqlCommand command, string value) =>
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = value ?? "" });

    /// <summary>#5245: binds the chosen databases as the ONE <c>text[]</c> parameter the list predicate
    /// (<c>$n::text[] IS NULL OR database_name = ANY($n)</c>) reads: SQL NULL for every database.</summary>
    private static void AddDatabases(NpgsqlCommand command, DatabaseFilter databases) =>
        command.Parameters.Add(databases.Parameter());

    /// <summary>Binds a nullable text filter (a null value binds SQL NULL, activating the read's
    /// <c>$N::text IS NULL OR ...</c> "no filter" branch).</summary>
    private static void AddNullableText(NpgsqlCommand command, string? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)value ?? DBNull.Value });

    /// <summary>Binds a nullable numeric floor (a null value binds SQL NULL, activating the read's
    /// <c>$N::double precision IS NULL OR ...</c> "no filter" branch).</summary>
    private static void AddNullableDouble(NpgsqlCommand command, double? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Double, Value = (object?)value ?? DBNull.Value });

    /// <summary>Binds a naive-UTC timestamp: Kind=Unspecified maps to the store's <c>timestamp without
    /// time zone</c> columns (a Kind=Utc DateTime maps to timestamptz and throws since Npgsql 6.0).</summary>
    private static void AddTimestamp(NpgsqlCommand command, DateTime value) =>
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });
}

/// <summary>
/// One collector's 7-day health roll-up with its health band, a service-side port of the viewer's <c>CollectorHealthRow</c> with the
/// fields the MCP get_collection_health tool surfaces. <see cref="HealthStatus"/> delegates to <see cref="CollectorHealthClassifier"/>
/// (#1573) and resolves cadence from <see cref="CollectorScheduleDefaults"/>, so this service, Lite and the viewer band identically.
/// <see cref="DateTime.UtcNow"/> arithmetic against the store's naive-UTC timestamps is correct because tick subtraction ignores Kind.
/// </summary>
internal sealed class CollectorHealth
{
    public string CollectorName { get; set; } = "";
    public long TotalRuns { get; set; }
    public long SuccessCount { get; set; }
    public long ErrorCount { get; set; }
    public double AvgDurationMs { get; set; }

    /// <summary>
    /// The single worst run in the window (#2460). A FACT, never a decision input, since one pathological cycle would
    /// make a collector read as terrible for seven days. It sits beside <see cref="P95DurationMs"/> to show whether the max was a one-off.
    /// </summary>
    public double MaxDurationMs { get; set; }

    /// <summary>
    /// The 95th-percentile run in the window (#2460), what a HEAVY run costs. The sweep's peak-cycle arithmetic is built
    /// from it (<see cref="SweepPressureClassifier.PeakRunMs"/>), because a mean over a bimodal collector describes neither population.
    /// </summary>
    public double P95DurationMs { get; set; }

    /// <summary>
    /// #5810: true when <see cref="P95DurationMs"/> is the upper bound of a log-spaced duration bucket (the rollup read's histogram, up
    /// to about 47% above the exact p95). The peak-cycle arithmetic then charges the bucket's lower bound
    /// (<see cref="CollectionLogHourly.P95FloorMs"/>).
    /// </summary>
    public bool P95Bucketed { get; set; }

    /// <summary>#5810 review: the p95 the sweep's peak-cycle arithmetic charges: <see cref="P95DurationMs"/> when exact,
    /// its bucket's lower bound when <see cref="P95Bucketed"/>.</summary>
    public double P95ChargedMs => P95Bucketed ? CollectionLogHourly.P95FloorMs(P95DurationMs) : P95DurationMs;

    public DateTime? LastSuccessTime { get; set; }
    public DateTime? LastRunTime { get; set; }
    public string? LastError { get; set; }
    public DateTime? LastErrorTime { get; set; }
    public long PermissionDeniedCount { get; set; }

    /// <summary>
    /// The newest PERMISSIONS instant in the window (#3010), what dates <see cref="LastError"/>. Distinct from
    /// <see cref="LastErrorTime"/>, a MAX over ERROR and PERMISSIONS together. Null when the window holds no denial.
    /// </summary>
    public DateTime? LastDeniedTime { get; set; }
    /// <summary>1s lock-timeout yields (#1805) — deliberate, benign, counted apart from errors.</summary>
    public long YieldCount { get; set; }

    /// <summary>
    /// Runs skipped because a PostgreSQL extension the collector declares is not installed (#3240): <c>EXTENSION_MISSING</c>, split out
    /// of PERMISSIONS. NOT part of <see cref="PermissionDeniedCount"/> or <see cref="LastDeniedTime"/>, which feed
    /// <see cref="DeniedSinceLastSuccess"/>, a sentence about grants. Always 0 for SQL Server collectors.
    /// </summary>
    public long ExtensionMissingCount { get; set; }

    /// <summary>
    /// Runs recorded <c>SESSION_MISSING</c> (#3754): the XE session the collector reads was missing or could not be created. Not an
    /// input to <see cref="HealthStatus"/> (the self-alert covers capture-down) and not a grant problem, so it is counted apart from
    /// <see cref="ErrorCount"/> and <see cref="PermissionDeniedCount"/>. Fed with the error count to <see cref="OutputFinding"/>.
    /// </summary>
    public long SessionMissingCount { get; set; }

    /* ── Regressed from productive (#3819) ────────────────────────────────────────────────────────
       A named skip on a collector that had been producing is a different fact from the same status on
       one that never has. These three columns are what tells them apart; the predicate and the
       sentence below are composed from the shared classifier so no surface can answer differently. */

    /// <summary>
    /// The status of the collector's newest run (<c>current_status</c>), display text for <see cref="RegressedFinding"/> only
    /// (<see cref="HealthStatus"/> reads the window's COUNTS). Null on a surface that does not project it, so the finding is null
    /// rather than a sentence with a hole.
    /// </summary>
    public string? CurrentStatus { get; set; }

    /// <summary>
    /// The newest run whose status was NOT one of <c>CollectorRuntimePrecondition.NamedSkipStatuses</c>
    /// (<c>last_non_skip_time</c>), the instant the current skip streak began after. Null when every run in the window was a skip.
    /// </summary>
    public DateTime? LastNonSkipTime { get; set; }

    /// <summary>
    /// The newest run that stored anything (<c>last_productive_time</c>), off the same <c>rows_collected > 0</c> test as
    /// <see cref="RunsWithRows"/>. Its ORDER against <see cref="LastNonSkipTime"/> is what makes a regression.
    /// </summary>
    public DateTime? LastProductiveTime { get; set; }

    /// <summary>
    /// Whether this collector WAS producing rows and now reports a named skip every cycle (#3819). <see cref="HealthStatus"/> cannot
    /// tell, because the benign skip bands are gated on the window holding no success. Uses the shared predicate, as
    /// <see cref="DeniedSinceLastSuccess"/> does.
    /// </summary>
    public bool RegressedFromProductive => CollectorHealthClassifier.RegressedFromProductive(
        LastRunTime, LastNonSkipTime, LastProductiveTime);

    /// <summary>
    /// The sentence a regressed collector carries, or null when it is not one (#3819), from the shared formatter.
    /// <see cref="RowsStored"/> is entirely pre-regression on a regressed row, because a named skip stores nothing.
    /// </summary>
    public string? RegressedFinding => RegressedFromProductive
        ? CollectorHealthClassifier.FormatRegressedFromProductiveFinding(
            RowsStored, LastNonSkipTime, CurrentStatus)
        : null;

    /* ── Produced then stopped (#3885) ────────────────────────────────────────────────────────────
       The second regression class, and the one #3819 could not see: not a skip word but a SUCCESS
       storing nothing, run after run, on a collector that had been productive. job_history sat
       HEALTHY like that on 41 of 43 servers of the largest production store for up to a fortnight. */

    /// <summary>
    /// How many runs, counting back from the newest, were SUCCESS with zero rows and nothing else (<c>trailing_zero_row_success_runs</c>).
    /// EXACT on this per-server read. The fleet twin sets it from <see cref="CollectorHealthClassifier.EstimateTrailingZeroRowSuccessRuns"/>
    /// to keep #3735's statement-timeout headroom. 0 on a surface that does not project it, which keeps <see cref="ProducedThenStopped"/> false.
    /// </summary>
    public long TrailingZeroRowSuccessRuns { get; set; }

    /// <summary>
    /// #7242: the newest run that was NOT a zero-row SUCCESS (<c>last_zero_row_streak_break_time</c>). Set by the fleet read only, as the
    /// lower bound of the exact run count for an activity collector whose last productive run is older than the quiet bar
    /// (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>).
    /// </summary>
    internal DateTime? LastZeroRowStreakBreakTime { get; set; }

    /// <summary>
    /// #7242: the gaps between the runs of the trailing zero-row streak, set for the rows the activity quiet bar turns on
    /// (<see cref="CollectorHealthClassifier.NeedsObservedQuietRuns"/>), null for every other. The quiet time is read off it at the
    /// cadence the row is banded against, so a schedule edit changes it without another read.
    /// </summary>
    internal ObservedQuietGaps? ObservedQuietGaps { get; set; }

    /// <summary>
    /// Whether this collector WAS producing rows and is now recording SUCCESS with zero rows every cycle (#3885). Event and on-load
    /// collectors are excluded inside the shared predicate, so zeros from a deadlock capture at rest stay HEALTHY.
    /// </summary>
    public bool ProducedThenStopped => CollectorHealthClassifier.ProducedThenStopped(
        CollectorName, TrailingZeroRowSuccessRuns, LastProductiveTime, FrequencyMinutes,
        ObservedQuietGaps?.Minutes(FrequencyMinutes));

    /// <summary>
    /// The sentence a produced-then-stopped collector carries, or null when it is not one (#3885).
    /// Composed from the shared formatter for the same reason <see cref="RegressedFinding"/> is.
    /// </summary>
    public string? ProducedThenStoppedFinding => ProducedThenStopped
        ? CollectorHealthClassifier.FormatProducedThenStoppedFinding(
            RowsStored, LastProductiveTime, TrailingZeroRowSuccessRuns)
        : null;

    /// <summary>
    /// EITHER regression class: stopped skipping (#3819) or stopped producing (#3885). The band floor, the
    /// <c>regressed_from_productive</c> field and the fleet's regressed count read it. The predicates are disjoint: one needs the newest
    /// run to be a named skip, the other needs successes.
    /// </summary>
    public bool AnyRegression => RegressedFromProductive || ProducedThenStopped;

    /// <summary>
    /// Whichever regression sentence applies, or null on a row that is neither (#3885). One slot, because the classes are disjoint.
    /// </summary>
    public string? AnyRegressionFinding => RegressedFinding ?? ProducedThenStoppedFinding;

    /// <summary>
    /// Runs the #2673 whole-server wall-clock budget gave up on (#2804). Unlike <see cref="YieldCount"/> it is data LOSS: the cycle
    /// stored nothing and advanced no watermark. Feeds <see cref="CollectorHealthClassifier.WarningAbandonRatePercent"/>.
    /// </summary>
    public long AbandonedCount { get; set; }

    /// <summary>
    /// The note a non-failing run left behind (#1837), such as an enumeration that yielded 0 items. Null for the ordinary run.
    /// Informational, never an input to <see cref="HealthStatus"/>.
    /// </summary>
    public string? LastNote { get; set; }

    /// <summary>How many of <see cref="TotalRuns"/> carried a <see cref="LastNote"/>.</summary>
    public long NoteCount { get; set; }

    /// <summary>
    /// The note the collector's NEWEST run left (#4748), or null when that run left none. Unlike <see cref="LastNote"/>, a clean run
    /// after a partial-failure cycle clears it. The band reads it (<see cref="CollectorHealthClassifier.Classify"/>), because a cycle
    /// that lost half or more of its databases still records SUCCESS and the note is the only record.
    /// </summary>
    public string? LatestRunNote { get; set; }

    /// <summary>
    /// #5646: how many of the collector's newest runs in a row succeeded, counted to
    /// <see cref="CollectorHealthClassifier.RecoveryTrailingSuccessRuns"/> and no further. The per-server read sets it from the newest
    /// runs (full timestamp precision, then the unique log id). The fleet roll-up sets it (#5666) only for rows whose band it could change.
    /// </summary>
    public long TrailingSuccessRuns { get; set; }

    /// <summary>#5666: whether the newest-runs streak could move this row's band
    /// (<see cref="CollectorHealthClassifier.RecoveryCouldChangeBand"/>), over the same inputs <see cref="HealthStatus"/> reads.</summary>
    internal bool RecoveryCouldChangeBand => CollectorHealthClassifier.RecoveryCouldChangeBand(
        TotalRuns, LadderSuccessCount, LadderErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
        HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote);

    /// <summary>#5646: the "recovered" sentence for a collector the recovery rule kept off WARNING, or null. Only
    /// a row whose displayed <see cref="HealthStatus"/> is HEALTHY carries it, so a row another rung bands
    /// (abandon rate, lost databases, stopped, regression) never does. Display text only; it carries the last
    /// failure time.</summary>
    public string? RecoveredNote => CollectorHealthClassifier.FormatRecoveredNote(
        HealthStatus, TotalRuns, ErrorCount, TrailingSuccessRuns, LastErrorTime, FrequencyMinutes);

    /// <summary>
    /// #1852: whether the store saw user databases on this target inside the health window (<c>has_user_databases</c>), telling a
    /// legitimately empty server from one enumerating nothing. False also covers "no inventory to go on". Informational.
    /// </summary>
    public bool TargetHasUserDatabases { get; set; }

    /* ── The per-database fan-out rollup (#2472) ─────────────────────────────────────────────────────
       Four parts of ONE run — the window's dearest single item and the run that carried it. NULL on
       every collector that does not fan out, which is 36 of the 41: the columns are only written by a
       productive per-database run.

       They exist because the tail statistics above cannot answer this. MaxDurationMs and P95DurationMs
       aggregate over RUNS, and each run is one blended row, so the two shapes an operator has to tell
       apart — an even fan-out and one dominated by a single database — produce identical values in
       both. Worse on this fleet: query_store's runs are 84% empty enumerations on a busy shard and
       100% on a quiet one, so its p95/avg ratio is already saturated by empty-versus-productive and
       says nothing at all about which database is expensive. */

    /// <summary>How many items that run fanned out over, or null when it did not fan out. The
    /// denominator of <see cref="FanoutDominance"/>: without it a slowest-item duration is a number with
    /// no baseline, because "62 seconds" means something different across 2 databases and across 12.</summary>
    public int? FanoutItems { get; set; }

    /// <summary>The dearest item in the window — a database name, for every fan-out that exists today.</summary>
    public string? SlowestItem { get; set; }

    /// <summary>What that item cost, SQL plus storage.</summary>
    public int? SlowestItemMs { get; set; }

    /// <summary>The whole run that item came from, so the share is against the number the operator sees
    /// on the collection_log row rather than against a sum of item slices.</summary>
    public int? SlowestRunDurationMs { get; set; }

    /// <summary>
    /// The slowest item against the MEAN item: 1.0 is a perfectly even fan-out. NOT a concentration verdict (#3502): its ceiling is
    /// <see cref="FanoutItems"/>, so at width it reads high with no concentration behind it. That decision belongs to
    /// <see cref="FanoutSlowestSharePercent"/>. Null when the collector does not fan out and when the run's duration is zero.
    /// </summary>
    public double? FanoutDominance =>
        FanoutItems is > 0 && SlowestItemMs.HasValue && SlowestRunDurationMs is > 0
            ? (double)SlowestItemMs.Value * FanoutItems.Value / SlowestRunDurationMs.Value
            : null;

    /// <summary>
    /// The slowest item's share of its whole pass, as a percentage (#3502). Dominance depends on width: 3.58 over 72 items is a 4.97%
    /// share, 4.20 over 15 items is 27.98%. Derived from <see cref="FanoutDominance"/> so the two cannot describe different runs. Null
    /// exactly when dominance is null.
    /// </summary>
    public double? FanoutSlowestSharePercent => FanoutDominance / FanoutItems * 100;

    public double FailureRatePercent => TotalRuns > 0 ? (double)ErrorCount / TotalRuns * 100 : 0;

    /// <summary>
    /// Whether <see cref="LastError"/> describes the collector's CURRENT state or a fault from a code path it no longer takes
    /// (#3010), from the one shared predicate. Reported, never banded: <see cref="HealthStatus"/> does not read it.
    /// </summary>
    public bool DeniedSinceLastSuccess => CollectorHealthClassifier.DeniedSinceLastSuccess(
        PermissionDeniedCount, ErrorCount, LastSuccessTime, LastDeniedTime);

    /* ── What the spend bought (#3017) ──────────────────────────────────────────────────────────────
       Populated by the per-server health read ALONE. The fleet rollup builds its own CollectorHealth
       from FleetCollectionHealthSql to band it, and deliberately leaves these at their default 0 —
       which is why nothing but get_collection_health's own tool row is allowed to render them. A
       defaulted zero reaching a surface as "stored nothing" is the #2804 hazard exactly. */

    /// <summary>
    /// Rows the window's runs stored (<c>rows_stored</c>), over the SAME window as <see cref="TotalRuns"/>. Not
    /// <c>get_collector_cost</c>'s <c>total_rows</c>, a separate hourly series across every server (see
    /// <see cref="CollectorHealthClassifier.OutputWindowNote"/>).
    /// </summary>
    public long RowsStored { get; set; }

    /// <summary>
    /// How many of <see cref="TotalRuns"/> stored anything (<c>runs_with_rows</c>). A rows total with no run count cannot tell
    /// an occasionally productive collector from one productive throughout.
    /// </summary>
    public long RunsWithRows { get; set; }

    /// <summary>Share of runs that stored anything. 0 with a large <see cref="TotalRuns"/> is the reading
    /// #3017 exists to surface; 0 runs gives 0 rather than a divide, matching every sibling rate here.</summary>
    public double ProductiveRunPercent => TotalRuns > 0 ? (double)RunsWithRows / TotalRuns * 100 : 0;

    /// <summary>
    /// The sentence a collector that spent and stored NOTHING gets, or null when it stored something (#3017), from the shared formatter.
    /// <para>Zero output with a current denial is a collector that could not read. With faulted runs (<see cref="ErrorCount"/> plus
    /// <see cref="SessionMissingCount"/>, #3754) the finding says it could not read on those runs. With a note it defers to
    /// <see cref="LastNote"/> (#3160). A newest run whose own note says it never asked its source (<see cref="LatestRunNote"/>, #12153)
    /// gets its own sentence first. Otherwise it is the event collector at rest (<see cref="CollectorHealthClassifier.IsEventCollector"/>)
    /// or a snapshot whose source came back empty. Read here, never banded.</para>
    /// </summary>
    public string? OutputFinding =>
        /* #3240: an all-extension-missing window read NOTHING, so both of the formatter's zero-output
           readings would be false for it — "being refused NOW" points at a grant, and "read and found
           nothing" claims a read that never happened. The band plus the last_error sentence already
           carry the whole story, extension named. */
        string.Equals(HealthStatus, CollectorHealthClassifier.ExtensionMissing, StringComparison.Ordinal)
            ? null
            : CollectorHealthClassifier.FormatOutputFindingForCollector(
                    CollectorName,
                    RowsStored, TotalRuns, DeniedSinceLastSuccess, NoteCount,
                    faultedRuns: ErrorCount + SessionMissingCount,
                    bandedNoPermissions: string.Equals(HealthStatus, CollectorHealthClassifier.NoPermissions, StringComparison.Ordinal),
                    newestRunDidNotLook: CollectorHealthClassifier.IsDidNotLookNote(LatestRunNote))
                is { Length: > 0 } finding
                ? finding
                : null;

    /// <summary>
    /// Share of runs the #2673 budget abandoned (#2804). Its own rate, not part of <see cref="FailureRatePercent"/>, because the
    /// thresholds differ (0.5 against 20) and merging would report a 2%-abandoning collector as 2%-erroring.
    /// </summary>
    public double AbandonRatePercent => TotalRuns > 0 ? (double)AbandonedCount / TotalRuns * 100 : 0;

    public double HoursSinceLastSuccess => LastSuccessTime.HasValue
        ? (DateTime.UtcNow - LastSuccessTime.Value).TotalHours
        : 999;

    /// <summary>Hours since the newest run of ANY status, the input of <see cref="CollectorHealthClassifier"/>'s STOPPED band.
    /// Distinct from <see cref="HoursSinceLastSuccess"/>: a collector still invoked and failing has a small value here, one whose
    /// gate flipped off has a large one. Falls back to <see cref="HoursSinceLastSuccess"/> when unset, so it never reads more
    /// dormant than the success clock says.</summary>
    public double HoursSinceLastRun => LastRunTime.HasValue
        ? (DateTime.UtcNow - LastRunTime.Value).TotalHours
        : HoursSinceLastSuccess;

    /// <summary>The collector's cadence through <c>EffectiveRecurringIntervalMinutes</c> (#4000), so an on-load collector's catalog 0
    /// reads as the daily recapture interval and bands on the same ladder. An unknown name keeps 0 and the classifier's floor
    /// thresholds, since daily would leave a dark collector HEALTHY for a day and a half. Internal because the sweep-pressure roll-up
    /// amortizes each collector's average duration by this cadence (#2296).
    /// <para>#4999: the cadence the collector RUNS at on this server when the read stamped it (<see cref="EffectiveFrequencyMinutes"/>):
    /// per-server override, else fleet-wide, else shipped default, as the worker's dispatch orders them. The fleet roll-up stamps its rows
    /// the same way (<c>DarlingFleetReader.MapFleetHealthRow</c>), an unstamped row keeps the shipped default.</para></summary>
    internal int FrequencyMinutes =>
        EffectiveFrequencyMinutes
        ?? (CollectorScheduleDefaults.All.TryGetValue(CollectorName, out var schedule)
            ? CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes)
            : 0);

    /// <summary>
    /// #4999: the interval, in minutes, this collector is scheduled at on the server the row was read for, as
    /// <see cref="DarlingDataReader.ApplyScheduledFrequencies"/> resolves it, or null when nothing resolved one. Set inside the read that
    /// builds the row, because that read is memoized and its rows are shared between callers.
    /// </summary>
    internal int? EffectiveFrequencyMinutes { get; set; }

    /// <summary>
    /// #9101: the success count the ladder reads (<see cref="CollectorHealthClassifier.SuccessCountForLadder"/>): zero when the
    /// window's successes all stored nothing and every run since is EXTENSION_MISSING, else <see cref="SuccessCount"/>.
    /// </summary>
    internal long LadderSuccessCount => CollectorHealthClassifier.SuccessCountForLadder(
        TotalRuns, SuccessCount, ExtensionMissingCount, LastRunTime, LastNonSkipTime, LastProductiveTime,
        CollectorName, HoursSinceLastSuccess, FrequencyMinutes, ErrorCount, HoursSinceLastNonSkip);

    /// <summary>#12407: hours since the newest run that was not a named skip (an error or a success), 999 when there is none.</summary>
    internal double HoursSinceLastNonSkip => LastNonSkipTime.HasValue
        ? (DateTime.UtcNow - LastNonSkipTime.Value).TotalHours
        : 999;

    /// <summary>#12407: the error count the ladder reads (<see cref="CollectorHealthClassifier.ErrorCountForLadder"/>): zero for a
    /// Performance Insights collector whose window ends in the setup state, else <see cref="ErrorCount"/>.</summary>
    internal long LadderErrorCount => CollectorHealthClassifier.ErrorCountForLadder(
        TotalRuns, SuccessCount, ErrorCount, ExtensionMissingCount, LastRunTime, LastNonSkipTime,
        CollectorName, HoursSinceLastNonSkip, FrequencyMinutes);

    /// <summary>
    /// The row's band: the shared ladder's verdict with #3819's regression FLOOR applied over it, WARNING where the ladder said HEALTHY
    /// and this collector stopped producing. The floor sits outside <c>Classify</c>, which takes only RUN-CLASS COUNTS (and the newest
    /// run's note, #4748): a regression is a fact about rows stored and the order of two instants.
    /// </summary>
    public string HealthStatus => CollectorHealthClassifier.BandWithRegression(
        CollectorHealthClassifier.Classify(
            TotalRuns, LadderSuccessCount, LadderErrorCount, PermissionDeniedCount, ExtensionMissingCount, AbandonedCount,
            HoursSinceLastSuccess, HoursSinceLastRun, FrequencyMinutes, LatestRunNote, TrailingSuccessRuns),
        /* #3885: both regression classes reach the floor. A produced-then-stopped collector is the one
           that most needs it — its successes are FRESH, so the staleness ladder has nothing to say and
           would return HEALTHY forever. */
        AnyRegression);
}
