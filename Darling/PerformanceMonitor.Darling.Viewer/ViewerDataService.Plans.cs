/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// On-demand execution-plan reads for the Plan Viewer host (headless-plan wave): the plan XML the
/// Darling service captures alongside the query/query-store/procedure stats (PR #1349 for query &amp;
/// query-store, #1368 / V7 for procedure_stats, gated on <c>CollectorContext.CapturePlanXml</c> — Darling
/// sets it true, TOAST compresses the text). Unlike Lite — which fetches plans live from the monitored
/// server's plan cache — the viewer never touches SQL Server, so it reads the stored plan text straight out
/// of Postgres by the grid row's key columns. The keyed grids (Top Queries / Query Store / Top Procedures)
/// carry only a cheap presence flag or fetch on click (no multi-KB XML per row); the blocked-process /
/// deadlock grids instead carry their best-effort plan XML in-row (see ViewerDataService.Blocking.cs /
/// .Deadlock.cs), like they already carry the report / graph XML. These keyed lookups are keyed (server +
/// object identity), not windowed, so there is no timestamp parameter and no naive-UTC concern —
/// <c>ORDER BY collection_time DESC LIMIT 1</c> returns the most recently captured plan for that key (a history row passes its own plan hash or handle, which sorts first, #7175). Plans
/// can be large; they are read as text with no size games (the task's rule: TOAST handles storage, reading
/// is fine).
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// The latest captured query_stats plan for a Top-Queries row, keyed by (server, database, query_hash) —
    /// the grid groups by (database_name, query_hash), so the same key fetches the plan the row represents.
    /// $1 server_id, $2 database_name, $3 query_hash, $4 query_plan_hash (#7175).
    /// <para>$4 is the plan a per-snapshot history row names. One query_hash can compile to several plans (the
    /// regression the history window's Plan Hash column exists to show), and the newest snapshot holds the NEW
    /// plan, so an old row's Download would save the wrong plan. A row whose hash matches $4 sorts first and the
    /// newest of those wins. When none match (that plan's text was never stored) the read falls back to the
    /// newest plan for the query, the same answer the parent grid gets. NULL $4 sorts everything equally, which
    /// is the plain newest-first read the parent grid wants.</para>
    /// </summary>
    public const string QueryStatsPlanXmlSql = """
        SELECT query_plan_xml, query_plan_gz, query_plan_hash, collection_time
        FROM v_query_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_hash = $3
        /* #2069: plans written since V54 live as gzip bytes (query_plan_gz) with the text column
           NULL, so the presence guard and the projection must carry BOTH forms — the C# side
           resolves text-else-gz (PayloadDimensions.ResolveContent). */
        AND   (query_plan_xml IS NOT NULL OR query_plan_gz IS NOT NULL)
        ORDER BY COALESCE(query_plan_hash = $4::text, false) DESC, collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The stored execution plan for a Top-Queries grid row, or null when no plan was captured for that
    /// (database, query_hash). Read as text — no length cap (the collector stored the whole plan).
    /// <paramref name="queryPlanHash"/> is the plan a history row names (#7175): that plan is preferred, and the
    /// newest plan for the query is the fallback. Leave it null for the Top-Queries row, which means the newest.
    /// </summary>
    public async Task<string?> GetQueryStatsPlanXmlAsync(
        int serverId, string databaseName, string queryHash, string? queryPlanHash = null, CancellationToken cancellationToken = default)
        => (await GetQueryStatsPlanAsync(serverId, databaseName, queryHash, queryPlanHash, cancellationToken))?.PlanXml;

    /// <summary>
    /// <see cref="GetQueryStatsPlanXmlAsync"/> plus which plan the read picked (#7175): its plan hash and the
    /// snapshot it came from, and whether that is NOT the plan the caller asked for. A history window names its
    /// saved file and its viewer title from this, so a row whose own plan was never stored does not save the newest
    /// plan under the row's hash.
    /// </summary>
    public async Task<StoredPlanRead?> GetQueryStatsPlanAsync(
        int serverId, string databaseName, string queryHash, string? queryPlanHash = null, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(queryHash))
        {
            return null;
        }

        await using (var command = _dataSource.CreateCommand(QueryStatsPlanXmlSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queryHash });
            command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(queryPlanHash) ? DBNull.Value : queryPlanHash, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

            var captured = await ReadPlanTextOrGzipAsync(command, cancellationToken);
            if (captured is not null)
            {
                return StoredPlanRead.Of(captured.Value, queryPlanHash);
            }
        }

        /* #3392: a plan over QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes ships NULL for content and
           produces no dimension row, so the guard above skips it and the read above returns nothing. The
           backlog holds that same plan once the sweep has fetched it. $3 is the database filter's
           null-guard, which a required database simply never exercises — one statement, shared with the
           service-side twin in DarlingStoredPlanReader. */
        await using var backlog = _dataSource.CreateCommand(OversizedPlanBacklog.QueryStatsFallbackSql);
        backlog.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        backlog.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queryHash });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        /* The backlog row names no plan hash or snapshot, so its identity is unknown. */
        return StoredPlanRead.Of(await ReadBacklogPlanXmlAsync(backlog, cancellationToken), queryPlanHash);
    }

    /// <summary>
    /// The latest captured query_store_stats plan for a Query-Store row, keyed by (server, database,
    /// query_id, plan_id) — a Query Store plan_id names one specific compiled plan, so (query_id, plan_id)
    /// uniquely identifies it. $1 server_id, $2 database_name, $3 query_id, $4 plan_id.
    /// </summary>
    public const string QueryStorePlanTextSql = """
        SELECT query_plan_text
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   plan_id = $4
        AND   query_plan_text IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The Query Store plan for ONE plan_id as it is stored since #2210: the fact rows carry no plan text (the
    /// collector ships a NULL placeholder), and a plan lives ONCE in its routed content (#11516: <c>collect.plan_content</c> by the stamp's day, or <c>query_plan_dim</c> for a NULL-routed stamp), reached through
    /// <c>collect.query_store_plan_map</c> on its primary key (server_id, database_name, plan_id). Two index
    /// lookups, no fact-table scan: a plan_id belongs to exactly one query_id in its database, so the fact
    /// table adds nothing once the plan_id is known.
    /// <para>
    /// The dimension join is a LEFT join on purpose, so the read distinguishes the two ways of coming back
    /// empty. NO row means the map has never heard of the plan (a pre-cutover plan, or one not yet fetched),
    /// and the caller falls back to the inline column. A row whose columns are NULL means the map knows the
    /// plan and has nothing to show: a NULL digest is the content-less marker for a plan the engine could
    /// not persist, and a digest whose dimension row the dimension GC removed reads the same. That plan is
    /// absent, and the inline column is not asked, because a post-cutover plan has nothing there.
    /// </para>
    /// The dimension row carries text, gzip bytes or (for the oldest rows) text only, so both columns come
    /// back and the C# side resolves text-else-gz. $1 server_id, $2 database_name, $3 plan_id.
    /// </summary>
    public static readonly string QueryStorePlanViaMapSql = $"""
        SELECT d.query_plan_xml, d.query_plan_gz
        FROM collect.query_store_plan_map AS m{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}
        WHERE m.server_id = $1
        AND   m.database_name = $2
        AND   m.plan_id = $3
        """;

    /// <summary>
    /// The stored Query Store execution plan for a grid row, or null when none was captured for that
    /// (database, query_id, plan_id). Since #2210 the plan lives in <c>query_plan_dim</c> behind
    /// <c>collect.query_store_plan_map</c> (<see cref="QueryStorePlanViaMapSql"/>), read by the map's primary
    /// key. Rows written before that carry the text inline (<see cref="QueryStorePlanTextSql"/>), and that
    /// column is read ONLY when the map has no row for the plan_id: a map row without content (a NULL-digest
    /// marker, or a digest whose dimension row is gone) is absent, with no second look.
    /// </summary>
    public async Task<string?> GetQueryStorePlanTextAsync(
        int serverId, string databaseName, long queryId, long planId, CancellationToken cancellationToken = default)
    {
        await using (var viaMap = _dataSource.CreateCommand(QueryStorePlanViaMapSql))
        {
            viaMap.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            viaMap.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            viaMap.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            viaMap.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
            await using var reader = await viaMap.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                /* The map knows this plan_id: whatever it holds is the answer, including nothing. */
                return PayloadDimensions.ResolveContent(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
            }
        }

        await using var command = _dataSource.CreateCommand(QueryStorePlanTextSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
        var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return result is string s ? s : null;
    }

    /// <summary>
    /// The latest captured procedure_stats plan for a Top-Procedures row, keyed by (server, database,
    /// schema, object) — the grid groups by (database_name, schema_name, object_name, object_type), so the
    /// same object identity fetches the plan the row represents (Top Queries' keyed-fetch pattern, not the
    /// in-row carry the aggregate grid can't do). procedure_stats.query_plan_xml is captured CLEANLY from the
    /// cached plan (dm_exec_procedure_stats.plan_handle → dm_exec_text_query_plan) whenever the host sets
    /// CapturePlanXml — Darling does, Lite always writes NULL. Read from the base <c>procedure_stats</c>
    /// table (there is no v_procedure_stats view; TopProceduresSql already reads the base table), which also
    /// avoids the V7-column / pinned-view issue the blocked/deadlock reads sidestep — so unlike the
    /// query_stats twin above, this read resolves the #1767 plan dimension itself. $1 server_id, $2
    /// database_name, $3 schema_name, $4 object_name, $5 plan_handle (#7175).
    /// <para>$5 is the compiled plan a history row names. A procedure that recompiled has a row per plan_handle, and
    /// the newest snapshot holds the new plan, so an old row's plan would otherwise read as the new one. A row
    /// whose handle equals $5 sorts first and the newest of those wins. With no match the read falls back to the
    /// newest plan for the object. NULL $5 is the plain newest-first read the parent grid wants.</para>
    /// </summary>
    public static readonly string ProcedureStatsPlanXmlSql = $"""
        SELECT COALESCE(ps.query_plan_xml, c.query_plan_xml), c.query_plan_gz, ps.plan_handle, ps.collection_time
        FROM procedure_stats AS ps{PayloadDimensions.RoutedPlanContentLateral("s", "ps.query_plan_digest")}
        WHERE ps.server_id = $1
        AND   ps.database_name = $2
        AND   ps.schema_name = $3
        AND   ps.object_name = $4
        /* The guard rides the COALESCED expression, not the bare inline column: rows written since
           #1767 leave query_plan_xml NULL and carry the plan in the dimension, so testing the inline
           column would discard every new row before the join could resolve it. The gz arm (#2069)
           extends the same reasoning one step: dim rows written since V54 carry gzip bytes with the
           dim TEXT column NULL too, so the coalesced text alone would discard every post-V54 plan. */
        AND   (COALESCE(ps.query_plan_xml, c.query_plan_xml) IS NOT NULL OR c.query_plan_gz IS NOT NULL)
        ORDER BY COALESCE(ps.plan_handle = $5::text, false) DESC, ps.collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The stored execution plan for a Top-Procedures grid row, or null when no plan was captured for that
    /// (database, schema, object). Read as text — no length cap (the collector stored the whole plan).
    /// <paramref name="planHandle"/> is the compiled plan a history row names (#7175): that plan is preferred, and
    /// the newest plan for the object is the fallback. Leave it null for the Top-Procedures row.
    /// </summary>
    public async Task<string?> GetProcedureStatsPlanXmlAsync(
        int serverId, string databaseName, string schemaName, string objectName, string? planHandle = null, CancellationToken cancellationToken = default)
        => (await GetProcedureStatsPlanAsync(serverId, databaseName, schemaName, objectName, planHandle, cancellationToken))?.PlanXml;

    /// <summary>
    /// <see cref="GetProcedureStatsPlanXmlAsync"/> plus which plan the read picked (#7175): its plan handle and
    /// snapshot time, and whether that is NOT the plan the caller asked for.
    /// </summary>
    public async Task<StoredPlanRead?> GetProcedureStatsPlanAsync(
        int serverId, string databaseName, string schemaName, string objectName, string? planHandle = null, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(objectName))
        {
            return null;
        }

        await using (var command = _dataSource.CreateCommand(ProcedureStatsPlanXmlSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = schemaName ?? "" });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = objectName });
            command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(planHandle) ? DBNull.Value : planHandle, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

            var captured = await ReadPlanTextOrGzipAsync(command, cancellationToken);
            if (captured is not null)
            {
                return StoredPlanRead.Of(captured.Value, planHandle);
            }
        }

        /* #3392: the same second look, on the object identity this grid actually has. That read joins
           procedure_stats to the backlog, which it can do EXACTLY — the three module-level DMVs expose no
           statement offsets, so this collector's plan fetch passes fixed literals and plan_handle +
           sql_handle is the whole key rather than a prefix of it. */
        await using var backlog = _dataSource.CreateCommand(OversizedPlanBacklog.ProcedureStatsFallbackByObjectSql);
        backlog.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        backlog.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = schemaName ?? "" });
        backlog.Parameters.Add(new NpgsqlParameter<string> { TypedValue = objectName });
        return StoredPlanRead.Of(await ReadBacklogPlanXmlAsync(backlog, cancellationToken), planHandle);
    }

    /// <summary>
    /// Executes a one-column backlog read (#3392). Plain text, never gzip: the backlog holds the content the
    /// sweep fetched, and it does not route through the plan dimension — a capped row produced no dim row to
    /// compress into.
    /// </summary>
    private static async Task<string?> ReadBacklogPlanXmlAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return result is string plan ? plan : null;
    }

    /// <summary>
    /// Executes a plan read whose columns are (text, gzip bytea, plan id, collection time) and resolves the form
    /// the row carries — the #2069 read seam shared by both plan-dimension reads above, with the picked row's
    /// identity beside the text (#7175). One row max (LIMIT 1).
    /// </summary>
    private static async Task<(string Text, string? PlanId, DateTime? CollectionTime)?> ReadPlanTextOrGzipAsync(
        NpgsqlCommand command, CancellationToken cancellationToken)
    {
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        var text = PayloadDimensions.ResolveContent(
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
        if (text is null)
        {
            return null;
        }

        return (text, reader.IsDBNull(2) ? null : reader.GetString(2), reader.IsDBNull(3) ? null : reader.GetDateTime(3));
    }
}

/// <summary>
/// A stored plan and which one it is (#7175). <paramref name="PlanId"/> is the plan hash (query stats) or plan handle
/// (procedures) of the snapshot the read picked, null when the plan came from the oversized-plan backlog, which names
/// neither. <paramref name="CollectionTime"/> is that snapshot's time (naive UTC as stored), null for the backlog.
/// <paramref name="IsFallback"/> is true when the caller asked for a specific plan and this is not it: the plan the
/// row names was never stored, so the read handed back the newest plan instead.
/// </summary>
public sealed record StoredPlanRead(string PlanXml, string? PlanId, DateTime? CollectionTime, bool IsFallback)
{
    internal static StoredPlanRead Of((string Text, string? PlanId, DateTime? CollectionTime) picked, string? requestedPlanId)
        => new(picked.Text, picked.PlanId, picked.CollectionTime,
            !string.IsNullOrEmpty(requestedPlanId) && !string.Equals(picked.PlanId, requestedPlanId, StringComparison.Ordinal));

    internal static StoredPlanRead? Of(string? backlogPlanXml, string? requestedPlanId)
        => backlogPlanXml is null ? null : new(backlogPlanXml, null, null, !string.IsNullOrEmpty(requestedPlanId));
}
