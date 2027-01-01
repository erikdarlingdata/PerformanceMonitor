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
/// Service-side stored-plan reads for the plan-analysis MCP tools. Reads the store only, never the live server. A
/// change to a stored column must move the viewer's twin in <c>ViewerDataService.Plans.cs</c> too.
/// <para>A null optional key takes the newest plan for the coarse key. Plans over the capture cap are in
/// <c>collect.oversized_plan_backlog</c>, read second (#3392).</para>
/// <para>Public reads return plans through <see cref="SensitiveStatements.Xml(string?, int)"/> (#4348). Nothing outside
/// this file reads a plan column, which a source check pins.</para>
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
    /// $4 request_id, $5 the row's database (NULL = any): on Azure SQL Database two databases can hold one session id (#13661).
    /// </summary>
    public const string QuerySnapshotPlanSql = """
        SELECT query_plan
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = $2
        AND   session_id = $3
        AND   COALESCE(request_id, 0) = $4
        AND   ($5::text IS NULL OR database_name = $5)
        AND   query_plan IS NOT NULL
        LIMIT 1
        """;

    /// <summary>The databases one (capture, session, request) key has rows in: more than one only on Azure SQL Database (#13661).</summary>
    internal const string QuerySnapshotDatabasesSql = """
        SELECT DISTINCT database_name
        FROM query_snapshots
        WHERE server_id = $1
        AND   collection_time = $2
        AND   session_id = $3
        AND   COALESCE(request_id, 0) = $4
        AND   database_name IS NOT NULL
        ORDER BY database_name
        """;

    /// <summary>The stored plan of each (capture, session, request) key given, in one statement (#9055): <see cref="QuerySnapshotPlanSql"/> for
    /// many rows at once. The key is the active-query row's own natural key; a NULL request_id matches 0, as the single read does.
    /// $1 server_id, $2 collection times, $3 session ids, $4 request ids (three parallel arrays). The times are also a filter of their own (#14004):
    /// the join alone reads the whole kept history of the server.</summary>
    public const string QuerySnapshotPlansBatchSql = """
        SELECT q.collection_time, q.session_id, COALESCE(q.request_id, 0), q.query_plan, COALESCE(q.database_name, '')
        FROM unnest($2::timestamp[], $3::int[], $4::int[]) AS k(collection_time, session_id, request_id)
        JOIN query_snapshots q
          ON  q.server_id = $1
          AND q.collection_time = k.collection_time
          AND q.session_id = k.session_id
          AND COALESCE(q.request_id, 0) = k.request_id
        WHERE q.query_plan IS NOT NULL
        AND   q.collection_time = ANY ($2)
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
        AND   ($5::text IS NULL OR database_name = $5)
        AND   live_query_plan IS NOT NULL
        LIMIT 1
        """;

    /// <summary>
    /// The blocked process's plan for one blocked-process report (#5236), keyed as get_blocking lists it. The presence
    /// test matches the list's <c>has_blocked_plan</c> flag.
    /// <para>Takes the earliest copy with a plan, likeliest to still be cached at collection. $7 is the
    /// <see cref="EventWindowFloor"/>, with no upper bound so late reports are found.</para>
    /// <para>Copies with different plans open the earlier one. $8 narrows to the database, because an Azure master target
    /// numbers sessions per database.</para>
    /// $1 server_id, $2 event_time (naive UTC), $3 blocked_spid, $4 blocked_ecid, $5 blocking_spid, $6 blocking_ecid,
    /// $7 collection_time floor, $8 database_name (NULL = no filter). Byte-equal to <see cref="BlockingPlanSql"/> except the column.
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
    /// The victim's plan for one deadlock (#5236) by (collection_time, deadlock_time), which is not unique, so
    /// victim_process_id and database_name narrow it. The presence test matches <c>has_victim_plan</c>.
    /// <para><c>victim_plan_xml</c> is from the lowest <c>deadlock_id</c> with a plan. <c>victim_count</c> counts distinct
    /// victims, and above one with no victim sent <see cref="GetDeadlockVictimPlanXmlAsync"/> reports ambiguous.</para>
    /// $1 server_id, $2 collection_time, $3 deadlock_time (naive UTC), $4 victim_process_id, $5 database_name (NULL = no filter).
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
    /// One Query Store plan by plan_id through <c>collect.query_store_plan_map</c> and <c>query_plan_dim</c> (#2210).
    /// <para>The LEFT join separates no row (unmapped, fall back to the inline column) from a row with NULLs (mapped, plan
    /// absent). <c>plan_hash</c> tells whose plan the row holds (#14494). $1 server_id, $2 database_name, $3 plan_id.</para>
    /// </summary>
    public static readonly string QueryStorePlanViaMapSql = $"""
        SELECT d.query_plan_xml, d.query_plan_gz, m.plan_hash
        FROM collect.query_store_plan_map AS m{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}
        WHERE m.server_id = $1
        AND   m.database_name = $2
        AND   m.plan_id = $3
        """;

    /// <summary>
    /// The clock difference allowed between a snapshot's <c>collection_time</c> and the store's migration stamp, as a Postgres
    /// interval literal (collector and store clocks differ by seconds).
    /// </summary>
    public const string InlineTextClockSlackSql = "interval '1 hour'";

    /// <summary>
    /// The first migration of a build with #2210 (the plan map). Later snapshots carry no inline text, so the inline read
    /// stops at its <c>applied_at</c> plus <see cref="InlineTextClockSlackSql"/> (#11333).
    /// <para>A missing row means no bound. A rollback past this rung could write inline text the bound would miss (#5773).</para>
    /// </summary>
    public const int InlineTextLastRung = 72;

    /// <summary>
    /// #11333: the upper bound of the <c>inline_text</c> read, passed as its $7: the stamp of <see cref="InlineTextLastRung"/> plus
    /// <see cref="InlineTextClockSlackSql"/>. Both columns are naive UTC <c>timestamp</c>. No row means no bound.
    /// </summary>
    public static readonly string InlineTextBoundSql =
        $"SELECT applied_at + {InlineTextClockSlackSql} FROM darling_schema_version WHERE version = {InlineTextLastRung}";

    /// <summary>#11333: the bound <see cref="InlineTextBoundSql"/> reads, or null when this store has no stamp for the rung (no bound).</summary>
    public static async Task<DateTime?> ReadInlineTextBoundAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(InlineTextBoundSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime at ? at : null;
    }

    /// <summary>
    /// The stored content of a page's recent plans in one statement (#10842, #14284). $1 server_id, $2 database names, $3 query ids,
    /// $4 plan ids (the three paired by position), $5 window start, $6 window end, $7 the inline text bound, $8 the collected plan hashes
    /// paired like the ids (a NULL array or element is an unknown hash).
    /// <para>The content comes through the plan map. A plan the map does not hold reads its inline text, one set-based read
    /// bounded by $7 (#11220, #11333). A map row of another plan gives no content (#14494).</para>
    /// </summary>
    public static readonly string QueryStoreRecentPlansSql = $$"""
        WITH picked AS
        (
            SELECT DISTINCT * FROM unnest($2::text[], $3::bigint[], $4::bigint[], $8::text[]) AS p(database_name, query_id, plan_id, plan_hash)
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
            AND   t.collection_time >= $5
            AND   t.collection_time <= $6
            AND   t.collection_time <= COALESCE($7::timestamp, 'infinity'::timestamp)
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
          AND {{QueryStorePlanMap.IsPlanOfSql("m.plan_hash", "p.plan_hash")}}
        {{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}}
        LEFT JOIN inline_text AS it
          ON  it.database_name = p.database_name
          AND it.query_id = p.query_id
          AND it.plan_id = p.plan_id
        """;

    /// <summary>
    /// The newest known plan hash collected for each of a page's recent plans (#14494). $1 server_id, $2 database names, $3 query ids,
    /// $4 plan ids (the three paired by position), $5 lower and $6 upper bound on collection_time.
    /// </summary>
    public const string QueryStoreRecentPlanHashesSql = """
        SELECT DISTINCT ON (t.database_name, t.query_id, t.plan_id)
            t.database_name, t.query_id, t.plan_id, t.query_plan_hash
        FROM query_store_stats AS t
        JOIN (SELECT DISTINCT * FROM unnest($2::text[], $3::bigint[], $4::bigint[]) AS u(database_name, query_id, plan_id)) AS p
          ON  p.database_name = t.database_name
          AND p.query_id = t.query_id
          AND p.plan_id = t.plan_id
        WHERE t.server_id = $1
        AND   t.collection_time >= $5
        AND   t.collection_time <= $6
        AND   t.query_plan_hash IS NOT NULL
        AND   t.query_id = ANY($3::bigint[])
        AND   t.database_name = ANY($2::text[])
        ORDER BY t.database_name, t.query_id, t.plan_id, t.collection_time DESC
        """;

    /// <summary>
    /// A query's plan_ids in a recent lookback, newest first. The time bound matters because compressed chunks have an
    /// empty index, so an unbounded read decompresses the server's every batch. $1 server_id, $2 database_name,
    /// $3 query_id, $4 lower bound on collection_time.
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
    public const int UnpinnedLookbackDays = QueryStorePlanMap.CollectedHashLookbackDays;

    /// <summary>
    /// The newest stretch the unpinned Query Store plan read looks at first (#11556). Rows younger than this are on uncompressed chunks,
    /// so the candidate read is answered from the index. The <see cref="UnpinnedLookbackDays"/> read follows only when no plan in the
    /// stretch has content.
    /// </summary>
    public static readonly TimeSpan UnpinnedNewestSlice = QueryStorePlanMap.CollectedHashNewestSlice;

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
    /// The stored query_hash of one Query Store plan (#11919), or null when none is in bounds. Bounded like
    /// <see cref="QueryStorePlanCandidatesSql"/> with no unbounded pass. $1 server_id, $2 database_name, $3 query_id,
    /// $4 plan_id, $5 lower bound on collection_time.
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
    public static Task<string?> ReadQueryStoreQueryHashAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long planId,
        DateTime? asOf = null, CancellationToken cancellationToken = default) =>
        QueryStorePlanMap.ReadCollectedHashAsync(
            postgres, QueryStoreQueryHashSql, serverId, databaseName, queryId, planId,
            asOf ?? DateTime.UtcNow, McpCommandDeadlines.ReadSeconds, cancellationToken);

    /// <summary>
    /// The stored Query Store plan for a query and plan_id, or null. Plans are in <c>query_plan_dim</c> (#2210), older rows
    /// inline.
    /// <para>With a plan_id the map is read, and inline only when the map has no row. Without one, plan_ids from
    /// <see cref="UnpinnedLookbackDays"/> days back from <paramref name="asOf"/> are tried newest first, the newest
    /// <see cref="UnpinnedNewestSlice"/> before the rest, then one unbounded pass.</para>
    /// <para>A plan_id that Query Store gave to another plan is passed over (#14494). When that leaves no plan, the answer has
    /// <see cref="QueryStorePlanRead.PlanIdReused"/> set and no text.</para>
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
        var now = asOf ?? DateTime.UtcNow;

        if (planId is long pinned)
        {
            return await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, pinned, now, cancellationToken);
        }

        /* #11556: the slice's candidate list is a prefix of the full lookback's list, so reading the slice first visits the plans in the
           order one full read gives. The slice is answered from the index. The full lookback decompresses the older chunks, so it runs
           only when nothing in the slice has content, and the unbounded list only after that. */
        var tried = new HashSet<long>();
        QueryStorePlanRead? reused = null;
        var reusedCount = 0;
        foreach (var (sql, floor) in new (string Sql, DateTime? Floor)[]
        {
            (QueryStorePlanCandidatesSql, now - UnpinnedNewestSlice),
            (QueryStorePlanCandidatesSql, now.AddDays(-UnpinnedLookbackDays)),
            (QueryStorePlanCandidatesUnboundedSql, null),
        })
        {
            DateTime? since = floor is { } f ? DateTime.SpecifyKind(f, DateTimeKind.Unspecified) : null;
            foreach (var candidate in await ReadCandidatePlanIdsAsync(postgres, sql, serverId, databaseName, queryId, since, cancellationToken))
            {
                if (!tried.Add(candidate))
                {
                    continue;
                }

                var read = await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, candidate, now, cancellationToken);
                if (read is { PlanIdReused: false })
                {
                    return read;
                }

                if (read is not null)
                {
                    reused ??= read;
                    reusedCount++;
                }
            }
        }

        /* A candidate that was never stored has its own reason, so the reused answer needs every candidate to be one. */
        return reusedCount == tried.Count ? reused : null;
    }

    /// <summary>
    /// The stored content of each query's recent plan (<see cref="QueryStoreRecentPlansSql"/>), one statement for the page (#10842). The
    /// plan ids come from the regressions read. A row with no plan id is absent, and a plan with no stored text carries its id with a null
    /// <c>PlanXml</c>.
    /// </summary>
    public static async Task<Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>> ReadRecentQueryStorePlansAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<(string DatabaseName, long QueryId, long? PlanId)> rows,
        DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken = default)
    {
        var found = new Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>();
        var plans = rows.Where(r => r.PlanId is not null).ToList();
        if (plans.Count == 0)
        {
            return found;
        }

        var inlineTextBound = await ReadInlineTextBoundAsync(postgres, cancellationToken);
        var planHashes = await ReadRecentPlanHashesAsync(
            postgres, serverId, plans.Select(r => (r.DatabaseName ?? "", r.QueryId, r.PlanId!.Value)).ToList(), windowStartUtc, windowEndUtc, cancellationToken);
        await using var command = postgres.CreateCommand(QueryStoreRecentPlansSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = plans.Select(r => r.DatabaseName ?? "").ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = plans.Select(r => r.QueryId).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = plans.Select(r => r.PlanId!.Value).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(windowStartUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = inlineTextBound is { } b ? DateTime.SpecifyKind(b, DateTimeKind.Unspecified) : (object)DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = planHashes });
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
    /// The collected plan hash of each plan (<see cref="QueryStoreRecentPlanHashesSql"/>), by position, null where none is in reach. The
    /// newest slice of the window is read first, then the rest of the lookback for the plans still without one. A read that fails leaves
    /// the remaining hashes unknown.
    /// </summary>
    private static async Task<string?[]> ReadRecentPlanHashesAsync(
        NpgsqlDataSource postgres, int serverId, List<(string DatabaseName, long QueryId, long PlanId)> plans,
        DateTime windowStartUtc, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        var found = new Dictionary<(string, long, long), string>();
        try
        {
            foreach (var floor in new[] { windowEndUtc - UnpinnedNewestSlice, windowEndUtc.AddDays(-UnpinnedLookbackDays) })
            {
                var missing = plans.Where(p => !found.ContainsKey(p)).ToList();
                if (missing.Count == 0)
                {
                    break;
                }

                var since = floor > windowStartUtc ? floor : windowStartUtc;
                await using var command = postgres.CreateCommand(QueryStoreRecentPlanHashesSql);
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = missing.Select(p => p.DatabaseName).ToArray() });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = missing.Select(p => p.QueryId).ToArray() });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = missing.Select(p => p.PlanId).ToArray() });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(since, DateTimeKind.Unspecified) });
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Unspecified) });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    found[(reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2))] = reader.GetString(3);
                }

                if (floor <= windowStartUtc)
                {
                    break;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* An unknown hash keeps the stored plan. */
        }

        return plans.Select(p => found.GetValueOrDefault(p)).ToArray();
    }

    /// <summary>
    /// One plan_id's plan: the map by its primary key, then (only when the map has no row) the inline column. Null too when the map
    /// holds another plan under the id (#14494).
    /// </summary>
    public static async Task<string?> ReadQueryStorePlanByIdAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long planId,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            (await ReadQueryStorePlanByIdRawAsync(postgres, serverId, databaseName, queryId, planId, DateTime.UtcNow, cancellationToken))?.PlanXml,
            maxOutputChars);

    private static async Task<QueryStorePlanRead?> ReadQueryStorePlanByIdRawAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, long planId,
        DateTime asOf, CancellationToken cancellationToken)
    {
        string? mapped = null;
        string? mapHash = null;
        var inMap = false;
        await using (var viaMap = postgres.CreateCommand(QueryStorePlanViaMapSql))
        {
            viaMap.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            viaMap.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            viaMap.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            viaMap.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
            await using var reader = await viaMap.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                inMap = true;
                mapped = PayloadDimensions.ResolveContent(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
                mapHash = reader.IsDBNull(2) ? null : reader.GetString(2);
            }
        }

        /* The map knows this plan_id, so the inline column is not asked: a row with no content is absent, and a row of another plan is
           a reused id. */
        if (inMap)
        {
            if (mapped is null)
            {
                return null;
            }

            return await QueryStorePlanMap.HoldsPlanOfAsync(
                postgres, mapHash, serverId, databaseName, queryId, planId, asOf, McpCommandDeadlines.ReadSeconds, cancellationToken)
                ? new QueryStorePlanRead(mapped, planId)
                : new QueryStorePlanRead(null, planId, PlanIdReused: true);
        }

        await using var command = postgres.CreateCommand(QueryStorePlanTextSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = planId });
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is string s ? new QueryStorePlanRead(s, planId) : null;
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
        int maxOutputChars = int.MaxValue, string? databaseName = null, CancellationToken cancellationToken = default) =>
        SensitiveStatements.Xml(
            await GetQuerySnapshotPlanXmlRawAsync(postgres, serverId, collectionTimeUtc, sessionId, requestId, live, databaseName, cancellationToken),
            maxOutputChars);

    /// <summary>The names <see cref="QuerySnapshotDatabasesSql"/> returns, sorted.</summary>
    internal static async Task<List<string>> GetQuerySnapshotDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, int sessionId, int requestId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(QuerySnapshotDatabasesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = sessionId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = requestId });
        var databases = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            databases.Add(reader.GetString(0));
        }

        return databases;
    }

    private static async Task<string?> GetQuerySnapshotPlanXmlRawAsync(
        NpgsqlDataSource postgres, int serverId, DateTime collectionTimeUtc, int sessionId, int requestId, bool live,
        string? databaseName, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(live ? QuerySnapshotLivePlanSql : QuerySnapshotPlanSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = sessionId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = requestId });
        DarlingMcpReadParameters.AddNullableText(command, string.IsNullOrEmpty(databaseName) ? null : databaseName);
        var result = await command.ExecuteScalarAsync(cancellationToken);
        return result is string s ? s : null;
    }

    /// <summary>
    /// The stored plans of several Active Queries snapshot rows in one statement (<see cref="QuerySnapshotPlansBatchSql"/>), keyed by
    /// (collection_time, session_id, request_id or 0, database_name or empty). A key that captured no plan is absent. Each collection time is the row's own,
    /// relabelled <c>Unspecified</c> (the #1969 trap). Read by get_active_queries for page latch waits (#9055).
    /// </summary>
    public static async Task<Dictionary<(DateTime CollectionTime, int SessionId, int RequestId, string DatabaseName), string>> GetQuerySnapshotPlansAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<(DateTime CollectionTime, int SessionId, int RequestId, string DatabaseName)> keys,
        int maxOutputChars = int.MaxValue, CancellationToken cancellationToken = default)
    {
        var filtered = new Dictionary<(DateTime CollectionTime, int SessionId, int RequestId, string DatabaseName), string>();
        foreach (var (key, plan) in await GetQuerySnapshotPlansRawAsync(postgres, serverId, keys, cancellationToken))
        {
            var xml = SensitiveStatements.Xml(plan, maxOutputChars);
            if (xml != null) filtered[key] = xml;
        }

        return filtered;
    }

    private static async Task<Dictionary<(DateTime CollectionTime, int SessionId, int RequestId, string DatabaseName), string>> GetQuerySnapshotPlansRawAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<(DateTime CollectionTime, int SessionId, int RequestId, string DatabaseName)> keys,
        CancellationToken cancellationToken)
    {
        var plans = new Dictionary<(DateTime CollectionTime, int SessionId, int RequestId, string DatabaseName), string>();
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
            plans[(reader.GetDateTime(0), reader.GetInt32(1), reader.GetInt32(2), reader.GetString(4))] = reader.GetString(3);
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

/// <summary>A Query Store plan and the plan_id it was stored under. <see cref="PlanIdReused"/> is true, with no plan, when the store
/// holds another plan under the id.</summary>
internal sealed record QueryStorePlanRead(string? PlanXml, long PlanId, bool PlanIdReused = false);

/// <summary>#10842: the plan a (database, query_id) group ran under last in a window: its plan_id and its stored, statement-filtered text (null when none is stored).</summary>
internal sealed record RecentQueryStorePlan(long PlanId, string? PlanXml);

/// <summary>The victim-plan read's answer (#5236): the plan, or null when no deadlock the key matches captured one.
/// <see cref="Ambiguous"/> is true, with no plan, when no victim was named and the deadlocks that share both stamps name
/// more than one victim (whether or not each captured a plan), so the stamps do not say which one was meant.</summary>
internal sealed record DeadlockVictimPlanRead(string? PlanXml, bool Ambiguous);
