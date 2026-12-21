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
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side stored-plan reads for the plan-analysis MCP tools: the stored plan XML the collectors persist
/// (query_stats.query_plan_xml, query_store_stats.query_plan_text, procedure_stats.query_plan_xml, captured when
/// <c>CollectorContext.CapturePlanXml</c> is set). It mirrors the viewer's <c>ViewerDataService.Plans.cs</c> reads against Postgres so
/// the MCP host never touches the WPF project, and reads the STORE only, never the live server (contrast <c>PgPlanFetcher</c>). If a
/// change here alters a stored column, the viewer's twin read must move with it.
///
/// <para>Each read keys on server_id plus the identity the Dashboard's McpPlanTools use (query_hash, sql_handle, query_id). The
/// query-stats read accepts an optional database_name and the query-store read an optional plan_id. When null the read returns the most
/// recently collected plan for the coarse key (<c>ORDER BY collection_time DESC LIMIT 1</c>), when supplied it pins the exact row.
/// The <c>IS NOT NULL</c> guard skips rows where no plan was captured.</para>
///
/// <para><b>Oversized plans (#3392).</b> A plan over <c>QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes</c> ships NULL content and
/// no plan-dimension row, so the guards skip it. The plan is then in <c>collect.oversized_plan_backlog</c>, fetched later by the backlog
/// sweep. Each read tries the collected content first and the backlog second.</para>
///
/// <para><b>Statement filter (#4348).</b> Every public read returns its plan through <see cref="SensitiveStatements.Xml(string?, int)"/>
/// at this one seam, so a caller gets the filtered plan whatever it does next. Each public method has a private <c>...RawAsync</c>
/// twin holding the read, and nothing outside this file reads a plan column (the source scan pins that). The optional
/// <c>maxOutputChars</c> lets the filter stop at the length a caller will cut to, instead of walking a 20 MB plan.</para>
/// </summary>
internal static class DarlingStoredPlanReader
{
    /// <summary>
    /// The latest captured query_stats plan for a query by (server, query_hash). The $3 null-guard adds the viewer's (database, query_hash)
    /// precision when the caller knows the database, where the Dashboard keys on query_hash alone. $1 server_id, $2 query_hash,
    /// $3 database_name (NULL = no filter).
    /// </summary>
    public const string QueryStatsPlanXmlByHashSql = """
        SELECT query_plan_xml, query_plan_gz
        FROM v_query_stats
        WHERE server_id = $1
        AND   query_hash = $2
        AND   ($3::text IS NULL OR database_name = $3)
        /* #2069: plans written since V54 live as gzip bytes (query_plan_gz) with the text column
           NULL, so the presence guard and the projection must carry BOTH forms — the C# side
           resolves text-else-gz (PayloadDimensions.ResolveContent). */
        AND   (query_plan_xml IS NOT NULL OR query_plan_gz IS NOT NULL)
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The latest captured procedure_stats plan by (server, sql_handle), the Dashboard's key. procedure_stats stores sql_handle as the
    /// '0x...' hex string, so the match is a direct text compare. There is no v_procedure_stats to resolve the #1767 plan dimension, so
    /// this read joins it itself. $1 server_id, $2 sql_handle.
    /// </summary>
    public static readonly string ProcedurePlanXmlBySqlHandleSql = $"""
        SELECT COALESCE(ps.query_plan_xml, qpd.query_plan_xml), qpd.query_plan_gz
        FROM procedure_stats AS ps{PayloadDimensions.RoutedPlanContentLateral("pds", "ps.query_plan_digest", "qpd")}
        WHERE ps.server_id = $1
        AND   ps.sql_handle = $2
        /* The guard rides the COALESCED expression, not the bare inline column: rows written since
           #1767 leave query_plan_xml NULL and carry the plan in the dimension, so testing the inline
           column would discard every new row before the join could resolve it. The gz arm (#2069)
           extends the same reasoning one step: dim rows written since V54 carry gzip bytes with the
           dim TEXT column NULL too, so the coalesced text alone would discard every post-V54 plan. */
        AND   (COALESCE(ps.query_plan_xml, qpd.query_plan_xml) IS NOT NULL OR qpd.query_plan_gz IS NOT NULL)
        ORDER BY ps.collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The latest captured query_store_stats plan by (server, database, query_id). The $4 null-guard adds the viewer's (query_id, plan_id)
    /// precision, since a plan_id names one compiled plan. $1 server_id, $2 database_name, $3 query_id, $4 plan_id (NULL = latest plan).
    /// </summary>
    public const string QueryStorePlanTextSql = """
        SELECT query_plan_text
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   ($4::bigint IS NULL OR plan_id = $4)
        AND   query_plan_text IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The stored estimated plan for one Active Queries snapshot row by its natural key. BYTE-EQUAL to the Viewer's
    /// <c>ViewerDataService.QuerySnapshotEstimatedPlanSql</c> (a test pins it). <c>COALESCE(request_id, 0)</c> matches a row collected with
    /// no request_id, which the grids carry as 0. $1 server_id, $2 collection_time (naive UTC, microsecond-exact), $3 session_id,
    /// $4 request_id.
    /// </summary>
    public const string QuerySnapshotPlanSql = """
        SELECT query_plan
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = $2
        AND   session_id = $3
        AND   COALESCE(request_id, 0) = $4
        AND   query_plan IS NOT NULL
        LIMIT 1
        """;

    /// <summary>The stored plan of each (capture, session, request) key given, in one statement (#9055): <see cref="QuerySnapshotPlanSql"/> for
    /// many rows at once. The key is the active-query row's own natural key; a NULL request_id matches 0, as the single read does.
    /// $1 server_id, $2 collection times, $3 session ids, $4 request ids (three parallel arrays).</summary>
    public const string QuerySnapshotPlansBatchSql = """
        SELECT q.collection_time, q.session_id, COALESCE(q.request_id, 0), q.query_plan
        FROM unnest($2::timestamp[], $3::int[], $4::int[]) AS k(collection_time, session_id, request_id)
        JOIN query_snapshots q
          ON  q.server_id = $1
          AND q.collection_time = k.collection_time
          AND q.session_id = k.session_id
          AND COALESCE(q.request_id, 0) = k.request_id
        WHERE q.query_plan IS NOT NULL
        """;

    /// <summary>The live/actual plan twin of <see cref="QuerySnapshotPlanSql"/>; byte-equal to the Viewer's
    /// <c>ViewerDataService.QuerySnapshotLivePlanSql</c>.</summary>
    public const string QuerySnapshotLivePlanSql = """
        SELECT live_query_plan
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = $2
        AND   session_id = $3
        AND   COALESCE(request_id, 0) = $4
        AND   live_query_plan IS NOT NULL
        LIMIT 1
        """;

    /// <summary>
    /// The plan the BLOCKED process of one blocked-process report ran under (#5236), by the report's key as get_blocking lists it:
    /// (server, event_time, both spids, both ecids). The plan is the V7 inline text column, best-effort (NULL when it had left the cache).
    /// The presence predicate <c>IS NOT NULL AND &lt;&gt; ''</c> is the SAME one the list's <c>has_blocked_plan</c> flag uses, so a flagged
    /// row never answers "no plan".
    /// <para>
    /// No key makes the report unique, and only some stored copies carry a plan. This takes the EARLIEST copy that has one, ties broken by
    /// <c>blocked_report_id</c>, because the collector resolves the plan from the live cache when it collects the report, so the copy
    /// nearest the event most likely still had it cached. $7 is the <see cref="EventWindowFloor"/>, a partition-column bound with no upper
    /// limit, so a late-collected report is found while older chunks are never opened.
    /// </para>
    /// <para>
    /// The answer is per EVENT, the list's flag per stored copy. Two copies with different plans (a recompile between collections) both
    /// open the earlier copy's plan, and the web page gives them one panel key. Accepted, since nothing tells the copies apart.
    /// </para>
    /// <para>
    /// An Azure master target collects several databases under one server_id, and each numbers its own sessions, so the optional $8 narrows
    /// to the row's database in the NULL-or-equal form of the class's other database filters.
    /// </para>
    /// $1 server_id, $2 event_time (naive UTC, microsecond-exact), $3 blocked_spid, $4 blocked_ecid, $5 blocking_spid, $6 blocking_ecid,
    /// $7 collection_time floor, $8 database_name (NULL = no filter). Byte-equal to <see cref="BlockingPlanSql"/> except for the column.
    /// </summary>
    public const string BlockedPlanSql = """
        SELECT blocked_query_plan_xml
        FROM blocked_process_reports
        WHERE server_id = $1
        AND   event_time = $2
        AND   blocked_spid = $3
        AND   blocked_ecid = $4
        AND   blocking_spid = $5
        AND   blocking_ecid = $6
        AND   collection_time >= $7
        AND   ($8::text IS NULL OR database_name = $8)
        AND   blocked_query_plan_xml IS NOT NULL
        AND   blocked_query_plan_xml <> ''
        ORDER BY collection_time, blocked_report_id
        LIMIT 1
        """;

    /// <summary>The BLOCKING process's plan for the same report key: <see cref="BlockedPlanSql"/> over
    /// <c>blocking_query_plan_xml</c> (a test pins that the two differ only in the column).</summary>
    public const string BlockingPlanSql = """
        SELECT blocking_query_plan_xml
        FROM blocked_process_reports
        WHERE server_id = $1
        AND   event_time = $2
        AND   blocked_spid = $3
        AND   blocked_ecid = $4
        AND   blocking_spid = $5
        AND   blocking_ecid = $6
        AND   collection_time >= $7
        AND   ($8::text IS NULL OR database_name = $8)
        AND   blocking_query_plan_xml IS NOT NULL
        AND   blocking_query_plan_xml <> ''
        ORDER BY collection_time, blocked_report_id
        LIMIT 1
        """;

    /// <summary>
    /// The victim's plan for one deadlock (#5236), by the row's (collection_time, deadlock_time) as get_deadlocks lists them. That pair is
    /// NOT unique (one pass can report two deadlocks with equal stamps), so the optional <c>victim_process_id</c> narrows it and the
    /// optional <c>database_name</c> narrows to the row's database (as <see cref="BlockedPlanSql"/>'s $8). The presence predicate matches
    /// the list's <c>has_victim_plan</c> flag. A NULL deadlock_time never lists.
    /// <para>
    /// One row, two columns. <c>victim_plan_xml</c> is the plan of the lowest <c>deadlock_id</c> among matching deadlocks that captured one.
    /// <c>victim_count</c> counts distinct victims among ALL matching deadlocks. With no victim sent and a count above one, the stamps do
    /// not say which deadlock was meant and a wrong plan is worse than none, so <see cref="GetDeadlockVictimPlanXmlAsync"/> reports the
    /// read as ambiguous. Copies of one deadlock name the same victim (count 1).
    /// </para>
    /// $1 server_id, $2 collection_time, $3 deadlock_time (both naive UTC, microsecond-exact), $4 victim_process_id (NULL = no filter),
    /// $5 database_name (NULL = no filter).
    /// </summary>
    public const string DeadlockVictimPlanSql = """
        WITH twins AS
        (
            SELECT deadlock_id, victim_process_id, victim_query_plan_xml
            FROM deadlocks
            WHERE server_id = $1
            AND   collection_time = $2
            AND   deadlock_time = $3
            AND   ($4::text IS NULL OR victim_process_id = $4)
            AND   ($5::text IS NULL OR database_name = $5)
        )
        SELECT
            (
                SELECT victim_query_plan_xml
                FROM twins
                WHERE victim_query_plan_xml IS NOT NULL
                AND   victim_query_plan_xml <> ''
                ORDER BY deadlock_id
                LIMIT 1
            ) AS victim_plan_xml,
            (
                SELECT count(DISTINCT coalesce(victim_process_id, ''))
                FROM twins
            ) AS victim_count
        """;

    /// <summary>
    /// The Query Store plan for ONE plan_id as stored since #2210: fact rows carry no plan text, and a plan lives once in
    /// <c>query_plan_dim</c>, reached through <c>collect.query_store_plan_map</c> on its primary key. Two index lookups, no fact scan.
    /// <para>
    /// The dimension join is LEFT so the read tells the two empty cases apart. NO row means the map never heard of the plan (pre-cutover or
    /// not yet fetched) and the caller falls back to the inline column. A row with NULL columns means the map knows the plan and has
    /// nothing to show (a NULL digest, or one the dimension GC removed), so the plan is absent and the inline column is not asked.
    /// </para>
    /// Both text and gzip columns come back and the C# side resolves text-else-gz. $1 server_id, $2 database_name, $3 plan_id.
    /// </summary>
    public static readonly string QueryStorePlanViaMapSql = $"""
        SELECT d.query_plan_xml, d.query_plan_gz
        FROM collect.query_store_plan_map AS m{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}
        WHERE m.server_id = $1
        AND   m.database_name = $2
        AND   m.plan_id = $3
        """;

    /// <summary>
    /// #11220: how far back from the window end the recent-plan pick looks first, as a Postgres interval literal. The newest chunks are
    /// uncompressed (<c>TimescaleSupport.CompressAfterDays</c> plus the heavy-table offset), so the last day is answered from the index
    /// without touching a compressed chunk.
    /// </summary>
    public const string RecentSliceSql = "interval '24 hours'";

    /// <summary>
    /// #11220: how far a snapshot's <c>last_execution_time</c> may sit AFTER its <c>collection_time</c> (collector and server clocks differ
    /// by seconds). The slice settles a group only when its newest <c>last_execution_time</c> is at least this far past the slice start,
    /// so no snapshot collected before the slice start can carry a later one.
    /// </summary>
    public const string RecentSliceClockSlackSql = "interval '1 hour'";

    /// <summary>
    /// #11333: the first store migration a build containing #2210 applies (the Query Store plan map, V72). #2210 moved plan XML out of
    /// <c>query_store_stats.query_plan_text</c>, so snapshots collected after this rung carry no inline text. The inline read stops at
    /// this rung's <c>darling_schema_version.applied_at</c> plus <see cref="RecentSliceClockSlackSql"/>.
    /// <para>Every rung writes its own <c>darling_schema_version</c> row in its own transaction (<c>PgMigrations.MigrateAsync</c>), and no
    /// baseline script stamps rungs it did not apply. When the row is missing anyway, <see cref="InlineTextBoundSql"/> answers no row and
    /// the read runs with NO bound.</para>
    /// <para>An older build can still run against a newer store (<c>PgMigrations.WarnIfStoreNewerThanBuild</c>, #5773, only warns, so
    /// rollback works). A rollback past this rung could write inline text after the stamp, which the bound would not read, and plans that
    /// build never maps are lost from this read.</para>
    /// </summary>
    public const int InlineTextLastRung = 72;

    /// <summary>
    /// #11333: the upper bound of the <c>inline_text</c> read, passed as its $6: the stamp of <see cref="InlineTextLastRung"/> plus
    /// <see cref="RecentSliceClockSlackSql"/>. Both columns are naive UTC <c>timestamp</c>. No row means no bound.
    /// </summary>
    public static readonly string InlineTextBoundSql =
        $"SELECT applied_at + {RecentSliceClockSlackSql} FROM darling_schema_version WHERE version = {InlineTextLastRung}";

    /// <summary>#11333: the bound <see cref="InlineTextBoundSql"/> reads, or null when this store has no stamp for the rung (no bound).</summary>
    public static async Task<DateTime?> ReadInlineTextBoundAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(InlineTextBoundSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime at ? at : null;
    }

    /// <summary>
    /// #10842: the plan each of a page of (database, query_id) groups ran under LAST in the recent window, with its stored text, in ONE
    /// statement (get_query_store_regressions reads it for every returned row). The recent plan is the plan_id of the group's newest
    /// <c>last_execution_time</c> at or after the window start among snapshots in [window start, window end], ties to the higher plan_id.
    /// Text resolves as <see cref="ResolveQueryStorePlanAsync"/> does for a pinned plan (map and dimension, inline column only when the map
    /// has no row). A group with no snapshot in the window has no row. $1 server_id, $2 database names (text[]), $3 query ids (bigint[],
    /// paired by position), $4 window start, $5 window end.
    /// <para>
    /// The raw pick reads in two steps (#11220). First the slice, the last <see cref="RecentSliceSql"/> of the window, on uncompressed
    /// chunks where the (server_id, database_name, query_id) index takes the page's pairs. A group whose newest <c>last_execution_time</c>
    /// there is at least <see cref="RecentSliceClockSlackSql"/> past the slice start is settled. Only for the unsettled groups does the
    /// second step read the rest of the window, with the same two filters the join implies, which a compressed chunk applies in one
    /// vectorized pass. Those filters take the OPEN groups' arrays (<c>= ANY((SELECT array_agg(...) FROM open_groups)::bigint[])</c>), not
    /// the page's: a compressed scan checks each batch's query_id bloom filter against the array, and the few open ids drop most batches
    /// where the page's 50 let most through. The cast is required, or <c>= ANY((SELECT ...))</c> parses as the subquery form and compares a
    /// bigint with a bigint[]. With no open group the array is NULL and no row passes. A LATERAL top-1 probe per group reads fewer rows
    /// but decompresses every chunk once per group, which loses at the default page of 30 groups.
    /// <para>
    /// The older step reads the interval table for the open groups it may, and compressed raw for the rest (#11220). A compressed scan
    /// decompresses every batch of the server whose bloom check passes, and a query id repeats across databases while the segment is
    /// server_id only, so the pair filter discarded almost every row it decompressed. $7 and $8 are the gate's answer
    /// (<see cref="QueryStoreIntervalWide.ResolveReadAsync"/>'s <c>UseTable</c> and <c>ClampedStart</c>, max(window start, raw's chunk
    /// floor)), taken in the read's own snapshot (<see cref="ReadRecentQueryStorePlansAsync"/>). An open group is answered from the table
    /// (<c>older_tab</c>) only when all of these hold, else it stays on <c>older_raw</c>:
    /// <list type="number">
    /// <item>The gate said table: coverage reaches back to max(window start, raw floor), no batch of the server is pending apply (the gate
    /// refuses the whole server on any pending row), and the purge edge is below the window.</item>
    /// <item>No interval row of the group, among those the first_execution_time bounds keep, was collected after $5. The table keeps only an
    /// interval's NEWEST snapshot, so a later row hides the snapshots at or before it that raw counts (#11340,
    /// <see cref="QueryStoreIntervalWide.WideReadPlan.SplitAtEnd"/>). A row with no last_execution_time collected in the window routes the
    /// same way.</item>
    /// <item>The table read takes <c>collection_time &gt;= $8</c> and <c>last_execution_time &gt;= $4</c>, the lower bounds raw takes.</item>
    /// </list>
    /// The pick is then the same: each interval's table row is its newest snapshot, so the largest last_execution_time over the group's
    /// interval rows equals the largest over its raw snapshots in [$4, $5], and a tie names the higher plan_id because the plan is part of
    /// the interval's identity. A legacy interval (no <c>interval_start_time_utc</c>) is one identity with its newest snapshot too, hence
    /// <c>LegacyRows.Allow</c>. A group the table holds no row for has no older raw snapshot either, so it joins <c>raw_missing</c>.
    /// </para>
    /// A group with NO raw snapshot in the window (an <c>as_of</c> older than raw retention, or a long window) takes the same pick from
    /// <c>query_store_interval_wide</c> (#10848), or both fields would be null, which reads as "the plan has no parameter list". The pick
    /// keeps the read's own first/last execution bounds (<see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>,
    /// <see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/>) to stay on the first_execution_time index.
    /// The inline text of groups with no map row is ONE set-based read (#11220), because a correlated lookup walked every compressed
    /// chunk per unmapped group. It joins the unmapped groups to the window's snapshots on (database, query_id, plan_id), carries the same
    /// <c>= ANY</c> filters, and takes the newest snapshot holding text. An EXISTS gate means a page whose groups all have a map row reads
    /// no snapshot. It is bounded above by $6 (#11333), the stamp of <see cref="InlineTextLastRung"/> from
    /// <see cref="ReadInlineTextBoundAsync"/>, since no later snapshot carries inline text. NULL means no bound.
    /// The interval pick joins <c>raw_missing</c> and not every wanted group (#11220), and sits behind an uncorrelated EXISTS over
    /// <c>raw_missing</c> that PostgreSQL evaluates once, so the default path never reads the interval table (#10861 item B).
    /// </para>
    /// </summary>
    public static readonly string QueryStoreRecentPlansSql = $$"""
        WITH wanted AS
        (
            SELECT DISTINCT w.database_name, w.query_id
            FROM unnest($2::text[], $3::bigint[]) AS w(database_name, query_id)
        ),
        slice_raw AS
        (
            SELECT DISTINCT ON (s.database_name, s.query_id)
                s.database_name, s.query_id, s.plan_id, s.last_execution_time
            FROM query_store_stats AS s
            JOIN wanted AS w
              ON  w.database_name = s.database_name
              AND w.query_id = s.query_id
            WHERE s.server_id = $1
            AND   s.collection_time >= $4
            AND   s.collection_time >= $5::timestamp - {{RecentSliceSql}}
            AND   s.collection_time <= $5
            AND   s.last_execution_time >= $4
            AND   s.plan_id IS NOT NULL
            AND   s.query_id = ANY($3::bigint[])
            AND   s.database_name = ANY($2::text[])
            ORDER BY s.database_name, s.query_id, s.last_execution_time DESC, s.plan_id DESC
        ),
        open_groups AS
        (
            SELECT w.database_name, w.query_id
            FROM wanted AS w
            LEFT JOIN slice_raw AS r
              ON  r.database_name = w.database_name
              AND r.query_id = w.query_id
            WHERE r.query_id IS NULL
            OR    r.last_execution_time < $5::timestamp - {{RecentSliceSql}} + {{RecentSliceClockSlackSql}}
        ),
        tab_rows AS
        (
            SELECT i.database_name, i.query_id, i.plan_id, i.last_execution_time, i.collection_time
            FROM collect.query_store_interval_wide AS i
            JOIN open_groups AS o
              ON  o.database_name = i.database_name
              AND o.query_id = i.query_id
            WHERE $7::boolean
            AND   i.server_id = $1
            AND   i.first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   i.first_execution_time <= $5 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
        ),
        tab_groups AS
        (
            SELECT o.database_name, o.query_id
            FROM open_groups AS o
            WHERE $7::boolean
            AND   NOT EXISTS
                  (
                      SELECT 1
                      FROM tab_rows AS t
                      WHERE t.database_name = o.database_name
                      AND   t.query_id = o.query_id
                      AND   (t.collection_time > $5 OR (t.last_execution_time IS NULL AND t.collection_time >= $8))
                  )
        ),
        raw_groups AS
        (
            SELECT o.database_name, o.query_id
            FROM open_groups AS o
            WHERE NOT EXISTS
                  (
                      SELECT 1
                      FROM tab_groups AS g
                      WHERE g.database_name = o.database_name
                      AND   g.query_id = o.query_id
                  )
        ),
        older_tab AS
        (
            SELECT t.database_name, t.query_id, t.plan_id, t.last_execution_time
            FROM tab_rows AS t
            JOIN tab_groups AS g
              ON  g.database_name = t.database_name
              AND g.query_id = t.query_id
            WHERE t.collection_time >= $8
            AND   t.collection_time <= $5
            AND   t.last_execution_time >= $4
            AND   t.plan_id IS NOT NULL
        ),
        older_raw AS
        (
            SELECT s.database_name, s.query_id, s.plan_id, s.last_execution_time
            FROM query_store_stats AS s
            JOIN raw_groups AS o
              ON  o.database_name = s.database_name
              AND o.query_id = s.query_id
            WHERE s.server_id = $1
            AND   s.collection_time >= $4
            AND   s.collection_time < $5::timestamp - {{RecentSliceSql}}
            AND   s.last_execution_time >= $4
            AND   s.plan_id IS NOT NULL
            AND   s.query_id = ANY((SELECT array_agg(o2.query_id) FROM raw_groups AS o2)::bigint[])
            AND   s.database_name = ANY((SELECT array_agg(o2.database_name) FROM raw_groups AS o2)::text[])
            AND   EXISTS (SELECT 1 FROM raw_groups)
        ),
        picked_raw AS
        (
            SELECT DISTINCT ON (c.database_name, c.query_id)
                c.database_name, c.query_id, c.plan_id
            FROM
            (
                SELECT database_name, query_id, plan_id, last_execution_time FROM slice_raw
                UNION ALL
                SELECT database_name, query_id, plan_id, last_execution_time FROM older_raw
                UNION ALL
                SELECT database_name, query_id, plan_id, last_execution_time FROM older_tab
            ) AS c
            ORDER BY c.database_name, c.query_id, c.last_execution_time DESC, c.plan_id DESC
        ),
        raw_missing AS
        (
            SELECT w.database_name, w.query_id
            FROM wanted AS w
            WHERE NOT EXISTS
                  (
                      SELECT 1
                      FROM picked_raw AS r
                      WHERE r.database_name = w.database_name
                      AND   r.query_id = w.query_id
                  )
        ),
        picked_interval AS
        (
            SELECT DISTINCT ON (i.database_name, i.query_id)
                i.database_name, i.query_id, i.plan_id
            FROM collect.query_store_interval_wide AS i
            JOIN raw_missing AS w
              ON  w.database_name = i.database_name
              AND w.query_id = i.query_id
            WHERE i.server_id = $1
            AND   i.first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   i.first_execution_time <= $5 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
            AND   i.last_execution_time >= $4
            AND   i.collection_time <= $5
            AND   i.plan_id IS NOT NULL
            AND   EXISTS (SELECT 1 FROM raw_missing)
            ORDER BY i.database_name, i.query_id, i.last_execution_time DESC, i.plan_id DESC
        ),
        picked AS
        (
            SELECT database_name, query_id, plan_id FROM picked_raw
            UNION ALL
            SELECT database_name, query_id, plan_id FROM picked_interval
        ),
        unmapped AS
        (
            SELECT p.database_name, p.query_id, p.plan_id
            FROM picked AS p
            WHERE NOT EXISTS
                  (
                      SELECT 1
                      FROM collect.query_store_plan_map AS m2
                      WHERE m2.server_id = $1
                      AND   m2.database_name = p.database_name
                      AND   m2.plan_id = p.plan_id
                  )
        ),
        inline_text AS
        (
            SELECT DISTINCT ON (t.database_name, t.query_id, t.plan_id)
                t.database_name, t.query_id, t.plan_id, t.query_plan_text
            FROM query_store_stats AS t
            JOIN unmapped AS u
              ON  u.database_name = t.database_name
              AND u.query_id = t.query_id
              AND u.plan_id = t.plan_id
            WHERE t.server_id = $1
            AND   t.collection_time >= $4
            AND   t.collection_time <= $5
            AND   t.collection_time <= COALESCE($6::timestamp, 'infinity'::timestamp)
            AND   t.query_plan_text IS NOT NULL
            AND   t.query_id = ANY($3::bigint[])
            AND   t.database_name = ANY($2::text[])
            AND   EXISTS (SELECT 1 FROM unmapped)
            ORDER BY t.database_name, t.query_id, t.plan_id, t.collection_time DESC
        )
        SELECT
            p.database_name,
            p.query_id,
            p.plan_id,
            d.query_plan_xml,
            d.query_plan_gz,
            it.query_plan_text AS inline_plan_text
        FROM picked AS p
        LEFT JOIN collect.query_store_plan_map AS m
          ON  m.server_id = $1
          AND m.database_name = p.database_name
          AND m.plan_id = p.plan_id
        {{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}}
        LEFT JOIN inline_text AS it
          ON  it.database_name = p.database_name
          AND it.query_id = p.query_id
          AND it.plan_id = p.plan_id
        """;

    /// <summary>
    /// The plan_ids a query ran under in the last <see cref="UnpinnedLookbackDays"/> days, newest first (ties by plan_id). Used when the
    /// caller gave no plan_id, each candidate resolved through <see cref="QueryStorePlanViaMapSql"/>. The bound keeps the read on the
    /// newest chunks: <c>idx_query_store_stats_server_db_query_plan_time</c> covers uncompressed chunks only (a compressed chunk keeps an
    /// empty index shell, see PgTableTuning), so an unbounded read would decompress every batch of the server. $1 server_id,
    /// $2 database_name, $3 query_id, $4 lower bound on collection_time (first the newest <see cref="UnpinnedNewestSlice"/>, then
    /// <see cref="UnpinnedLookbackDays"/> days).
    /// </summary>
    public const string QueryStorePlanCandidatesSql = """
        SELECT plan_id, MAX(collection_time) AS last_collected
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   collection_time >= $4
        AND   plan_id IS NOT NULL
        GROUP BY plan_id
        ORDER BY last_collected DESC, plan_id DESC
        """;

    /// <summary>
    /// The same candidates with no time bound. Run ONCE, and only when the bounded pass resolved nothing, for a query that has not run in
    /// <see cref="UnpinnedLookbackDays"/> days. $1 server_id, $2 database_name, $3 query_id.
    /// </summary>
    public const string QueryStorePlanCandidatesUnboundedSql = """
        SELECT plan_id, MAX(collection_time) AS last_collected
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   plan_id IS NOT NULL
        GROUP BY plan_id
        ORDER BY last_collected DESC, plan_id DESC
        """;

    /// <summary>
    /// #6211: whether runtime statistics are stored for a Query Store (query_id, plan_id) in the last <see cref="UnpinnedLookbackDays"/> x 4
    /// days, proving a plan whose XML is missing was seen but not fetched. $1 server_id, $2 database_name, $3 query_id,
    /// $4 plan_id (NULL = any plan of the query), $5 lower bound on collection_time.
    /// </summary>
    public const string QueryStoreStatsExistSql = """
        SELECT 1
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   ($4::bigint IS NULL OR plan_id = $4)
        AND   collection_time >= $5
        LIMIT 1
        """;

    /// <summary>#6211: the live fetch top-N setting. Absent on a store below V209.</summary>
    public const string QueryStoreFetchTopNSql = "SELECT query_store_fetch_top_n FROM config.config_service WHERE id = 1";

    /// <summary>
    /// #6211: the answer for a Query Store plan or text that is not stored although its runtime statistics are: it was outside its
    /// database-hour's top N plans (<c>query_store_fetch_top_n</c>) when the collector last ran, or its fetch awaits a run budget. Returns
    /// <c>null</c> when no statistics are stored either, and when the read fails (a miss, not a wrong claim). The answer names the reason
    /// and the current setting.
    /// </summary>
    public static async Task<string?> QueryStoreNotCollectedReasonAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long? planId, string what, CancellationToken cancellationToken)
    {
        try
        {
            var since = DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-4 * UnpinnedLookbackDays), DateTimeKind.Unspecified);
            await using (var exists = postgres.CreateCommand(QueryStoreStatsExistSql))
            {
                exists.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                exists.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                exists.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
                exists.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
                exists.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (object?)planId ?? DBNull.Value });
                exists.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = since });
                if (await exists.ExecuteScalarAsync(cancellationToken) is null)
                {
                    return null;
                }
            }

            int? topN = null;
            try
            {
                await using var setting = postgres.CreateCommand(QueryStoreFetchTopNSql);
                setting.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                if (await setting.ExecuteScalarAsync(cancellationToken) is int value)
                {
                    topN = value;
                }
            }
            catch (PostgresException)
            {
                /* A store below V209 has no setting: every new plan was fetched, so the reason below does not apply. */
            }

            var where = planId is long p ? $"query_id {queryId}, plan_id {p}" : $"query_id {queryId}";
            if (topN is not int n || n <= 0)
            {
                return $"Runtime statistics are stored for {where} in database '{databaseName}', but its {what} has not been collected yet: the collector fetches "
                    + "new plans in budgeted passes and this one is still waiting for a pass, or it was purged from the monitored server before it was fetched.";
            }

            return $"Runtime statistics are stored for {where} in database '{databaseName}', but its {what} was not collected. The likely reason: the plan may not have "
                + $"ranked in the top {n} plans of its database-hour on CPU, duration, physical reads, writes, memory grant, tempdb or executions, and may not have been a forced plan "
                + "or one plan correction names when it was read (setting query_store_fetch_top_n; 0 fetches every new plan). Its fetch may also still be waiting on a run budget. "
                + "A later collection fetches it if it ranks then, or once it has run in at least 6 different Query Store intervals within 24 hours.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// How far back the unpinned Query Store plan read looks before it gives up on the newest chunks.
    /// </summary>
    public const int UnpinnedLookbackDays = 7;

    /// <summary>
    /// The newest stretch the unpinned Query Store plan read looks at first (#11556). Rows younger than this are on uncompressed chunks,
    /// so the candidate read is answered from the index. The <see cref="UnpinnedLookbackDays"/> read follows only when no plan in the
    /// stretch has content.
    /// </summary>
    public static readonly TimeSpan UnpinnedNewestSlice = TimeSpan.FromHours(24);

    /// <summary>
    /// The stored execution plan XML for a query (query_stats), or null when none was captured. No length cap here, the MCP tool
    /// truncates for transport.
    /// </summary>
    public static async Task<string?> GetQueryStatsPlanXmlByHashAsync(
        NpgsqlDataSource postgres, int serverId, string queryHash, string? databaseName,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            await GetQueryStatsPlanXmlByHashRawAsync(postgres, serverId, queryHash, databaseName, cancellationToken),
            maxOutputChars);

    private static async Task<string?> GetQueryStatsPlanXmlByHashRawAsync(
        NpgsqlDataSource postgres, int serverId, string queryHash, string? databaseName,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(queryHash))
        {
            return null;
        }

        await using (var command = postgres.CreateCommand(QueryStatsPlanXmlByHashSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queryHash });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)databaseName ?? DBNull.Value });

            var captured = await ReadPlanTextOrGzipAsync(command, cancellationToken);
            if (captured is not null)
            {
                return captured;
            }
        }

        /* #3392: nothing collected for this key carries a plan. That is also what an over-cap plan looks
           like from here, so ask the backlog — the same statement's plan, fetched later out of band. Second,
           never first: collected content is the fresher of the two, and the backlog is keyed on a handle
           that only ever held one document. */
        await using var backlog = postgres.CreateCommand(OversizedPlanBacklog.QueryStatsFallbackSql);
        backlog.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        backlog.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queryHash });
        backlog.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)databaseName ?? DBNull.Value });
        return await ReadBacklogPlanXmlAsync(backlog, cancellationToken);
    }

    /// <summary>
    /// The stored execution plan XML for a procedure (procedure_stats), or null when no plan was captured
    /// for the sql_handle.
    /// </summary>
    public static async Task<string?> GetProcedurePlanXmlBySqlHandleAsync(
        NpgsqlDataSource postgres, int serverId, string sqlHandle,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            await GetProcedurePlanXmlBySqlHandleRawAsync(postgres, serverId, sqlHandle, cancellationToken),
            maxOutputChars);

    private static async Task<string?> GetProcedurePlanXmlBySqlHandleRawAsync(
        NpgsqlDataSource postgres, int serverId, string sqlHandle,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(sqlHandle))
        {
            return null;
        }

        /* #10442: the locator answers once this process's catch-up has walked every slice, no locator write has been lost since it started,
           and the store's mark is set (IsCaughtUpAsync); until then rows an older build wrote, or a batch whose locator write failed, may have
           no locator row, and the walk answers. A handle it does not hold never carried a plan (or aged out with its rows), which is the walk's
           miss, and the backlog is asked as before. A row that cannot be resolved (its dimension row has no content, or its inline row is gone)
           takes the walk, so the answer always equals the walk's. */
        if (await ProcedurePlanLocator.IsCaughtUpAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken))
        {
            var located = await ReadProcedurePlanViaLocatorAsync(postgres, serverId, sqlHandle, cancellationToken);
            if (located.Found && located.Plan is not null)
            {
                return located.Plan;
            }

            if (!located.Found)
            {
                return await ReadProcedureBacklogAsync(postgres, serverId, sqlHandle, cancellationToken);
            }
        }

        await using (var command = postgres.CreateCommand(ProcedurePlanXmlBySqlHandleSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = sqlHandle });

            var captured = await ReadPlanTextOrGzipAsync(command, cancellationToken);
            if (captured is not null)
            {
                return captured;
            }
        }

        return await ReadProcedureBacklogAsync(postgres, serverId, sqlHandle, cancellationToken);
    }

    /// <summary>
    /// #3392, the same second look as the query_stats read above — a module-grain plan is the shape most likely to cross the capture cap,
    /// so this arm carries more of the population than its sibling.
    /// </summary>
    private static async Task<string?> ReadProcedureBacklogAsync(
        NpgsqlDataSource postgres, int serverId, string sqlHandle, CancellationToken cancellationToken)
    {
        await using var backlog = postgres.CreateCommand(OversizedPlanBacklog.ProcedureStatsFallbackBySqlHandleSql);
        backlog.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        backlog.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = sqlHandle });
        return await ReadBacklogPlanXmlAsync(backlog, cancellationToken);
    }

    /// <summary>
    /// #10442: the locator's answer for a handle (<see cref="ProcedurePlanLocator.ReadSql"/>). <c>Found</c> false: no row. <c>Found</c>
    /// true with a plan: the dimension's content, or for a NULL digest the inline plan of that collection's row
    /// (<see cref="ProcedurePlanLocator.InlinePlanSql"/>). <c>Found</c> true with no plan: the row names content the store does not hold.
    /// </summary>
    private static async Task<(bool Found, string? Plan)> ReadProcedurePlanViaLocatorAsync(
        NpgsqlDataSource postgres, int serverId, string sqlHandle, CancellationToken cancellationToken)
    {
        DateTime seen;
        await using (var command = postgres.CreateCommand(ProcedurePlanLocator.ReadSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = sqlHandle });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (false, null);
            }

            seen = reader.GetDateTime(0);
            if (!reader.GetBoolean(1))
            {
                return (true, PayloadDimensions.ResolveContent(
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3)));
            }
        }

        await using var inline = postgres.CreateCommand(ProcedurePlanLocator.InlinePlanSql);
        inline.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        inline.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        inline.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(seen, DateTimeKind.Unspecified) });
        inline.Parameters.Add(new NpgsqlParameter<string> { TypedValue = sqlHandle });
        await using var inlineReader = await inline.ExecuteReaderAsync(cancellationToken);
        if (!await inlineReader.ReadAsync(cancellationToken))
        {
            return (true, null);
        }

        return (true, PayloadDimensions.ResolveContent(
            inlineReader.IsDBNull(0) ? null : inlineReader.GetString(0),
            inlineReader.IsDBNull(1) ? null : inlineReader.GetFieldValue<byte[]>(1)));
    }

    /// <summary>
    /// #11919: the query_hash the collector stored on the newest row of one Query Store plan (rows without a hash skipped), or null when no
    /// row inside the bound carries one. A plan_id belongs to one query_id and a query_id has one query_hash. Bounded like
    /// <see cref="QueryStorePlanCandidatesSql"/>, since an unbounded read of a plan with a NULL query_hash or one long idle would
    /// decompress every chunk of the server. It runs with the newest <see cref="UnpinnedNewestSlice"/> as the bound, then
    /// <see cref="UnpinnedLookbackDays"/> days, with no unbounded pass. $1 server_id, $2 database_name, $3 query_id, $4 plan_id,
    /// $5 lower bound on collection_time.
    /// </summary>
    public const string QueryStoreQueryHashSql = """
        SELECT query_hash
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   plan_id = $4
        AND   collection_time >= $5
        AND   query_hash IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// #11919: the collected query_hash of a Query Store plan (<see cref="QueryStoreQueryHashSql"/>), null when no row inside the bound
    /// carries one. The bound counts back from <paramref name="asOf"/> (default now) in the same two tiers as the unpinned plan read.
    /// </summary>
    public static async Task<string?> ReadQueryStoreQueryHashAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long planId,
        DateTime? asOf = null, CancellationToken cancellationToken = default)
    {
        var now = asOf ?? DateTime.UtcNow;
        foreach (var floor in new[] { now - UnpinnedNewestSlice, now.AddDays(-UnpinnedLookbackDays) })
        {
            await using var command = postgres.CreateCommand(QueryStoreQueryHashSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
            command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(floor, DateTimeKind.Unspecified) });
            var hash = await command.ExecuteScalarAsync(cancellationToken);
            if (hash is string s && !string.IsNullOrWhiteSpace(s))
            {
                return s;
            }
        }

        return null;
    }

    /// <summary>
    /// The stored Query Store execution plan for a query, or null when none was captured for the key. See
    /// <see cref="ResolveQueryStorePlanAsync"/> for how the plan is found; this keeps only the text.
    /// </summary>
    public static async Task<string?> GetQueryStorePlanTextAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long? planId,
        DateTime? asOf = null, int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default)
    {
        var read = await ResolveQueryStorePlanAsync(postgres, serverId, databaseName, queryId, planId, asOf, maxOutputChars, cancellationToken);
        return read?.PlanXml;
    }

    /// <summary>
    /// The stored Query Store plan for a query and its plan_id, or null when none was captured. Since #2210 a plan is stored once in
    /// <c>query_plan_dim</c> and reached through <c>collect.query_store_plan_map</c> (<see cref="QueryStorePlanViaMapSql"/>), while older
    /// rows carry the text inline on <c>query_store_stats.query_plan_text</c> (<see cref="QueryStorePlanTextSql"/>).
    /// <para>
    /// <b>Pinned</b> (a plan_id is given): the map is read by primary key. The inline column is read ONLY when the map has no row for that
    /// plan_id. A map row without content is absent, with no second look.
    /// </para>
    /// <para>
    /// <b>Unpinned</b>: the plan_ids from the last <see cref="UnpinnedLookbackDays"/> days (back from <paramref name="asOf"/>, default now),
    /// newest first, each resolved as above until one has content. The list is read in two tiers, the newest
    /// <see cref="UnpinnedNewestSlice"/> first and the whole bound only when no plan in the slice has content (a plan already tried is
    /// skipped). Only if nothing resolves inside the bound does ONE unbounded pass run. See <see cref="QueryStorePlanCandidatesSql"/>.
    /// </para>
    /// </summary>
    public static async Task<QueryStorePlanRead?> ResolveQueryStorePlanAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long? planId,
        DateTime? asOf = null, int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default)
    {
        var read = await ResolveQueryStorePlanRawAsync(postgres, serverId, databaseName, queryId, planId, asOf, cancellationToken);
        return read is null ? null : read with { PlanXml = SensitiveStatements.Xml(read.PlanXml, maxOutputChars) ?? read.PlanXml };
    }

    private static async Task<QueryStorePlanRead?> ResolveQueryStorePlanRawAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long? planId,
        DateTime? asOf, CancellationToken cancellationToken)
    {
        databaseName ??= "";

        if (planId is long pinned)
        {
            var plan = await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, pinned, cancellationToken);
            return plan is null ? null : new QueryStorePlanRead(plan, pinned);
        }

        /* #11556: the bounded candidate read runs twice, first over the newest UnpinnedNewestSlice and then over the whole
           UnpinnedLookbackDays. A plan with any row in the slice has the same MAX(collection_time) in both reads, and a plan with none
           has a MAX below every slice plan's, so the slice's list is a prefix of the full list in the same order. Walking the slice,
           then the rest of the full list, then the unbounded list visits the candidates in the order one 7-day read gives and stops
           on the same plan. The slice sits on the uncompressed chunks, where the read is answered from the index; the 7-day read
           (decompressing the older chunks) runs only when nothing in the slice has content. */
        var now = asOf ?? DateTime.UtcNow;
        var tried = new HashSet<long>();
        foreach (var floor in new[] { now - UnpinnedNewestSlice, now.AddDays(-UnpinnedLookbackDays) })
        {
            var since = DateTime.SpecifyKind(floor, DateTimeKind.Unspecified);
            foreach (var candidate in await ReadCandidatePlanIdsAsync(postgres, QueryStorePlanCandidatesSql, serverId, databaseName, queryId, since, cancellationToken))
            {
                if (!tried.Add(candidate))
                {
                    continue;
                }

                var plan = await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, candidate, cancellationToken);
                if (plan is not null)
                {
                    return new QueryStorePlanRead(plan, candidate);
                }
            }
        }

        foreach (var candidate in await ReadCandidatePlanIdsAsync(postgres, QueryStorePlanCandidatesUnboundedSql, serverId, databaseName, queryId, since: null, cancellationToken))
        {
            if (!tried.Add(candidate))
            {
                continue;
            }

            var plan = await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, candidate, cancellationToken);
            if (plan is not null)
            {
                return new QueryStorePlanRead(plan, candidate);
            }
        }

        return null;
    }

    /// <summary>
    /// #10842: the recent plan of each (database, query_id) group (<see cref="QueryStoreRecentPlansSql"/>), one statement for the page.
    /// A group with no snapshot in the window is absent, and a group whose plan has no stored text carries the plan_id with a null
    /// <c>PlanXml</c>.
    /// </summary>
    public static async Task<Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>> ReadRecentQueryStorePlansAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<(string DatabaseName, long QueryId)> groups,
        DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken = default)
    {
        var found = new Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>();
        if (groups.Count == 0)
        {
            return found;
        }

        var inlineTextBound = await ReadInlineTextBoundAsync(postgres, cancellationToken);

        /* #11220: the gate's decision and the statement share ONE snapshot, as the regression read's table path does, so a batch that goes
           pending between them cannot leave the table incomplete for a decision that said it was whole. The transaction is read-only, as the
           regression read's is. A gate that faults answers raw, and only because the transaction is rolled back to a savepoint: a server-side
           error in a probe (a lock timeout, a statement timeout, a refused grant) aborts the transaction, and the statement would then fail
           with 25P02 and leave every group without a plan. Rolling back to the savepoint keeps the snapshot and lets the statement run with
           the table off.
           #11426: the gate's one swallowed probe (the cadence override read) runs under its own savepoint (inTransaction: true), so it never
           leaves the transaction aborted behind a "table" answer. The rollback below also runs on every path, not only a failed decision:
           the gate only reads, a repeatable read transaction keeps its snapshot across ROLLBACK TO SAVEPOINT, and so any fault a probe
           added later and swallowed would still leave the statement a live transaction. Only a failed decision is a fallback to note. */
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
        await DarlingQueryStoreRegressionReader.SetReadOnlyAsync(connection, transaction, cancellationToken);
        const string gateSavepoint = "recent_plans_gate";
        await transaction.SaveAsync(gateSavepoint, cancellationToken);
        var gate = await QueryStoreIntervalWide.ResolveReadAsync(
            connection, serverId, windowStartUtc, windowEndUtc, windowEndUtc, TimeSpan.Zero,
            McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken,
            splitAtLiteralEnd: true, inTransaction: true);
        await transaction.RollbackAsync(gateSavepoint, CancellationToken.None);
        if (gate.DecisionFailed)
        {
            ReadScope.Note(ReadFallback.GateFailed);
        }

        await using var command = new NpgsqlCommand(QueryStoreRecentPlansSql, connection) { Transaction = transaction };
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = groups.Select(g => g.DatabaseName ?? "").ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = groups.Select(g => g.QueryId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = inlineTextBound is { } b ? DateTime.SpecifyKind(b, DateTimeKind.Unspecified) : (object)DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Boolean, Value = gate.UseTable });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(gate.ClampedStart, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var plan = PayloadDimensions.ResolveContent(
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetFieldValue<byte[]>(4))
                ?? (reader.IsDBNull(5) ? null : reader.GetString(5));
            found[(reader.GetString(0), reader.GetInt64(1))] =
                new RecentQueryStorePlan(reader.GetInt64(2), SensitiveStatements.Xml(plan) ?? plan);
        }

        return found;
    }

    /// <summary>
    /// One plan_id's plan: the map by its primary key, then (only when the map has no row) the inline column.
    /// </summary>
    public static async Task<string?> ReadQueryStorePlanByIdAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long planId,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, planId, cancellationToken),
            maxOutputChars);

    private static async Task<string?> ReadQueryStorePlanByIdRawAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long planId,
        CancellationToken cancellationToken)
    {
        await using (var viaMap = postgres.CreateCommand(QueryStorePlanViaMapSql))
        {
            viaMap.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            viaMap.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            viaMap.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            viaMap.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
            await using var reader = await viaMap.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                /* The map knows this plan_id: whatever it holds is the answer, including nothing. */
                return PayloadDimensions.ResolveContent(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
            }
        }

        await using var command = postgres.CreateCommand(QueryStorePlanTextSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = planId });
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is string s ? s : null;
    }

    private static async Task<List<long>> ReadCandidatePlanIdsAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string databaseName, long queryId, DateTime? since,
        CancellationToken cancellationToken)
    {
        var planIds = new List<long>();
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        if (since is DateTime bound)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = bound });
        }

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            planIds.Add(reader.GetInt64(0));
        }

        return planIds;
    }

    /// <summary>
    /// The stored plan for one Active Queries snapshot row (<see cref="QuerySnapshotPlanSql"/> / <see cref="QuerySnapshotLivePlanSql"/>),
    /// or null when that request captured none. <paramref name="collectionTimeUtc"/> must be the row's collection_time exactly (naive UTC
    /// with the store's microseconds) and is relabelled <c>Unspecified</c> so Npgsql binds a <c>timestamp</c>, not a <c>timestamptz</c>
    /// (the #1969 trap).
    /// </summary>
    public static async Task<string?> GetQuerySnapshotPlanXmlAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, int sessionId, int requestId, bool live,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            await GetQuerySnapshotPlanXmlRawAsync(postgres, serverId, collectionTimeUtc, sessionId, requestId, live, cancellationToken),
            maxOutputChars);

    private static async Task<string?> GetQuerySnapshotPlanXmlRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, int sessionId, int requestId, bool live,
        CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(live ? QuerySnapshotLivePlanSql : QuerySnapshotPlanSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = sessionId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = requestId });
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is string s ? s : null;
    }

    /// <summary>
    /// The stored plans of several Active Queries snapshot rows in one statement (<see cref="QuerySnapshotPlansBatchSql"/>), keyed by
    /// (collection_time, session_id, request_id or 0). A key that captured no plan is absent. Each collection time is the row's own,
    /// relabelled <c>Unspecified</c> (the #1969 trap). Read by get_active_queries for page latch waits (#9055).
    /// </summary>
    public static async Task<Dictionary<(DateTime CollectionTime, int SessionId, int RequestId), string>> GetQuerySnapshotPlansAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<(DateTime CollectionTime, int SessionId, int RequestId)> keys,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default)
    {
        var filtered = new Dictionary<(DateTime CollectionTime, int SessionId, int RequestId), string>();
        foreach (var (key, plan) in await GetQuerySnapshotPlansRawAsync(postgres, serverId, keys, cancellationToken))
        {
            var xml = SensitiveStatements.Xml(plan, maxOutputChars);
            if (xml != null) filtered[key] = xml;
        }

        return filtered;
    }

    private static async Task<Dictionary<(DateTime CollectionTime, int SessionId, int RequestId), string>> GetQuerySnapshotPlansRawAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<(DateTime CollectionTime, int SessionId, int RequestId)> keys,
        CancellationToken cancellationToken)
    {
        var plans = new Dictionary<(DateTime CollectionTime, int SessionId, int RequestId), string>();
        if (keys.Count == 0) return plans;
        await using var command = postgres.CreateCommand(QuerySnapshotPlansBatchSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
            Value = keys.Select(k => DateTime.SpecifyKind(k.CollectionTime, DateTimeKind.Unspecified)).ToArray(),
        });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = keys.Select(k => k.SessionId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = keys.Select(k => k.RequestId).ToArray() });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            plans[(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt32(2))] = reader.GetString(3);
        }

        return plans;
    }

    /// <summary>
    /// The stored plan of one side of one blocked-process report (<see cref="BlockedPlanSql"/> / <see cref="BlockingPlanSql"/>), or null
    /// when no copy carries a plan for that side. <paramref name="eventTimeUtc"/> must be the row's event_time exactly (naive UTC with the
    /// store's microseconds), relabelled <c>Unspecified</c> by the binder (the #1969 trap). A null or empty <paramref name="databaseName"/>
    /// adds no database filter.
    /// </summary>
    public static async Task<string?> GetBlockingPlanXmlAsync(
        NpgsqlDataSource postgres, int serverId, DateTime eventTimeUtc, int blockedSpid, int blockedEcid,
        int blockingSpid, int blockingEcid, bool blockingSide, string? databaseName = null, int maxOutputChars = int.MaxValue,
        CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            await GetBlockingPlanXmlRawAsync(
                postgres, serverId, eventTimeUtc, blockedSpid, blockedEcid, blockingSpid, blockingEcid, blockingSide, databaseName, cancellationToken),
            maxOutputChars);

    private static async Task<string?> GetBlockingPlanXmlRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime eventTimeUtc, int blockedSpid, int blockedEcid,
        int blockingSpid, int blockingEcid, bool blockingSide, string? databaseName, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(blockingSide ? BlockingPlanSql : BlockedPlanSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, eventTimeUtc);
        DarlingMcpReadParameters.AddInt(command, blockedSpid);
        DarlingMcpReadParameters.AddInt(command, blockedEcid);
        DarlingMcpReadParameters.AddInt(command, blockingSpid);
        DarlingMcpReadParameters.AddInt(command, blockingEcid);
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(eventTimeUtc));
        DarlingMcpReadParameters.AddNullableText(command, string.IsNullOrEmpty(databaseName) ? null : databaseName);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is string s ? s : null;
    }

    /// <summary>
    /// The stored victim plan of one deadlock (<see cref="DeadlockVictimPlanSql"/>): a null plan when it captured none, or
    /// <see cref="DeadlockVictimPlanRead.Ambiguous"/> when no victim was named and the stamps match more than one victim. Both times are
    /// the row's own. A null or empty <paramref name="victimProcessId"/> or <paramref name="databaseName"/> adds no filter.
    /// </summary>
    public static async Task<DeadlockVictimPlanRead> GetDeadlockVictimPlanXmlAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, DateTime deadlockTimeUtc, string? victimProcessId,
        string? databaseName = null, int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default)
    {
        var read = await GetDeadlockVictimPlanXmlRawAsync(postgres, serverId, collectionTimeUtc, deadlockTimeUtc, victimProcessId, databaseName, cancellationToken);
        return read with { PlanXml = SensitiveStatements.Xml(read.PlanXml, maxOutputChars) };
    }

    private static async Task<DeadlockVictimPlanRead> GetDeadlockVictimPlanXmlRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, DateTime deadlockTimeUtc, string? victimProcessId,
        string? databaseName, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(DeadlockVictimPlanSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, collectionTimeUtc);
        DarlingMcpReadParameters.AddTimestamp(command, deadlockTimeUtc);
        DarlingMcpReadParameters.AddNullableText(command, string.IsNullOrEmpty(victimProcessId) ? null : victimProcessId);
        DarlingMcpReadParameters.AddNullableText(command, string.IsNullOrEmpty(databaseName) ? null : databaseName);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new DeadlockVictimPlanRead(null, false);
        }

        var plan = reader.IsDBNull(0) ? null : reader.GetString(0);
        var victims = reader.GetInt64(1);
        /* Two or more distinct victims are only reachable when no victim was sent (a sent victim is in the WHERE), and they
           are deadlocks the stamps cannot tell apart, so neither plan is taken, whether or not each captured one. */
        return victims > 1
            ? new DeadlockVictimPlanRead(null, true)
            : new DeadlockVictimPlanRead(plan, false);
    }

    /// <summary>
    /// Executes a one-column backlog read (#3392). Plain text, never gzip: the backlog holds the fetched content and a capped row produced
    /// no dimension row to compress into.
    /// </summary>
    private static async Task<string?> ReadBacklogPlanXmlAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is string plan ? plan : null;
    }

    /// <summary>
    /// Executes a two-column (text, gzip bytea) plan read and resolves the form the row carries —
    /// the #2069 read seam shared by both dimension-resolving reads above. One row max (LIMIT 1).
    /// </summary>
    private static async Task<string?> ReadPlanTextOrGzipAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return PayloadDimensions.ResolveContent(
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
    }
}

/// <summary>A Query Store plan and the plan_id it was stored under.</summary>
internal sealed record QueryStorePlanRead(string PlanXml, long PlanId);

/// <summary>#10842: the plan a (database, query_id) group ran under last in a window: its plan_id and its stored, statement-filtered text (null when none is stored).</summary>
internal sealed record RecentQueryStorePlan(long PlanId, string? PlanXml);

/// <summary>The victim-plan read's answer (#5236): the plan, or null when no deadlock the key matches captured one.
/// <see cref="Ambiguous"/> is true, with no plan, when no victim was named and the deadlocks that share both stamps name
/// more than one victim (whether or not each captured a plan), so the stamps do not say which one was meant.</summary>
internal sealed record DeadlockVictimPlanRead(string? PlanXml, bool Ambiguous);
