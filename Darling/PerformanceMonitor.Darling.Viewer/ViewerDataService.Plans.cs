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
/// On-demand plan reads for the Plan Viewer. The viewer never touches SQL Server, so it reads the stored plan text from Postgres
/// (PR #1349, #1368) by the grid row's key. These lookups are keyed, not windowed (no naive-UTC concern), and
/// <c>ORDER BY collection_time DESC LIMIT 1</c> returns the newest plan for the key (a history row passes its own plan hash or handle, which sorts first, #7175).
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// The latest captured query_stats plan for a Top-Queries row, keyed by (server, database, query_hash).
    /// $1 server_id, $2 database_name, $3 query_hash, $4 query_plan_hash (#7175).
    /// <para>One query_hash can compile to several plans and the newest snapshot holds the new one, so a history row's $4 sorts first.
    /// When none match the read falls back to the newest plan. NULL $4 sorts everything equally (newest first).</para>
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
    /// The stored plan for a Top-Queries row, or null when none was captured.
    /// <paramref name="queryPlanHash"/> is the plan a history row names (#7175), preferred over the newest. Null means the newest.
    /// </summary>
    public async Task<string?> GetQueryStatsPlanXmlAsync(
        int serverId, string databaseName, string queryHash, string? queryPlanHash = null, CancellationToken cancellationToken = default)
        => (await GetQueryStatsPlanAsync(serverId, databaseName, queryHash, queryPlanHash, cancellationToken: cancellationToken))?.PlanXml;

    /// <summary>
    /// <see cref="GetQueryStatsPlanXmlAsync"/> plus the plan hash and snapshot the read picked (#7175), and whether it is
    /// NOT the plan the caller asked for, so a history window does not save the newest plan under the row's hash.
    /// The asked-for plan is looked for among the collected plans, then among the over-cap plans fetched later (#13520).
    /// <paramref name="planHandle"/> is the row's handle: the fetched plan under it is tried first, and it stands for a plan that carries no hash.
    /// </summary>
    public async Task<StoredPlanRead?> GetQueryStatsPlanAsync(
        int serverId, string databaseName, string queryHash, string? queryPlanHash = null, string? planHandle = null, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(queryHash))
        {
            return null;
        }

        StoredPlanRead? other = null;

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
                other = StoredPlanRead.Of(captured.Value, queryPlanHash);
                if (!other.IsFallback)
                {
                    return other;
                }
            }
        }

        if (!string.IsNullOrEmpty(queryPlanHash))
        {
            var ownPlan = string.IsNullOrEmpty(planHandle)
                ? null
                : await ReadFetchedQueryPlanAsync(OversizedPlanBacklog.QueryStatsPlanByHandleSql, serverId, planHandle, queryHash, databaseName, queryPlanHash, cancellationToken);
            ownPlan ??= await ReadFetchedQueryPlanAsync(OversizedPlanBacklog.QueryStatsPlanByPlanHashSql, serverId, planHandle, queryHash, databaseName, queryPlanHash, cancellationToken);
            if (ownPlan is not null)
            {
                return new StoredPlanRead(ownPlan, queryPlanHash, null, IsFallback: false);
            }
        }

        if (other is not null)
        {
            return other;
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
        /* No plan with the asked-for hash is stored: this one is another plan of the query. */
        return StoredPlanRead.Of(await ReadBacklogPlanXmlAsync(backlog, cancellationToken), queryPlanHash);
    }

    /// <summary>
    /// The latest captured query_store_stats plan for a Query-Store row. A plan_id names one compiled plan, so (query_id, plan_id)
    /// identifies it. $1 server_id, $2 database_name, $3 query_id, $4 plan_id.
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
    /// The Query Store plan for ONE plan_id (#2210). The plan lives once in routed content (#11516: <c>collect.plan_content</c> by the
    /// stamp's day, or <c>query_plan_dim</c> for a NULL-routed stamp), reached through
    /// <c>collect.query_store_plan_map</c>.
    /// <para>The LEFT join gives empty two meanings: NO row means the map never heard of the plan and the caller falls back to the inline
    /// column. A row with NULL columns means the plan is absent (NULL digest or removed by dimension GC) and the inline column is not
    /// asked.
    /// </para>
    /// $1 server_id, $2 database_name, $3 plan_id.
    /// </summary>
    public static readonly string QueryStorePlanViaMapSql = $"""
        SELECT d.query_plan_xml, d.query_plan_gz, m.plan_hash
        FROM collect.query_store_plan_map AS m{PayloadDimensions.RoutedPlanContentLateral("ds", "m.digest", "d")}
        WHERE m.server_id = $1
        AND   m.database_name = $2
        AND   m.plan_id = $3
        """;

    /// <summary>
    /// The stored Query Store plan for a grid row, or null when none was captured. Read through
    /// <see cref="QueryStorePlanViaMapSql"/> (#2210). The inline column (<see cref="QueryStorePlanTextSql"/>) is read ONLY when the map
    /// has no row for the plan_id: a map row without content is absent, with no second look, and so is a map row that holds another
    /// plan under a reused plan_id (#14494). <paramref name="planHash"/> is the row's own plan hash, which decides that. Null or empty
    /// means the newest collected one.
    /// </summary>
    public async Task<string?> GetQueryStorePlanTextAsync(
        int serverId, string databaseName, long queryId, long planId, string? planHash = null, CancellationToken cancellationToken = default)
    {
        string? mapped = null;
        string? mapHash = null;
        var inMap = false;
        await using (var viaMap = _dataSource.CreateCommand(QueryStorePlanViaMapSql))
        {
            viaMap.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            viaMap.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            viaMap.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
            viaMap.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
            await using var reader = await viaMap.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (await reader.ReadAsync(cancellationToken))
            {
                inMap = true;
                mapped = PayloadDimensions.ResolveContent(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetFieldValue<byte[]>(1));
                mapHash = reader.IsDBNull(2) ? null : reader.GetString(2);
            }
        }

        if (inMap)
        {
            if (mapped is null)
            {
                return null;
            }

            var holdsPlan = string.IsNullOrEmpty(planHash)
                ? await QueryStorePlanMap.HoldsPlanOfAsync(
                    _dataSource, mapHash, serverId, databaseName, queryId, planId, DateTime.UtcNow,
                    ViewerCommandDeadlines.CurrentInteractiveReadSeconds, ViewerReadScope.Effective(cancellationToken))
                : QueryStorePlanMap.IsPlanOf(mapHash, planHash);
            return holdsPlan ? mapped : null;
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
    /// The latest captured procedure_stats plan for a Top-Procedures row. Reads the base <c>procedure_stats</c> table (there is no view),
    /// so it resolves the #1767 plan dimension itself. Lite always writes NULL here. $1 server_id, $2 database_name, $3
    /// schema_name, $4 object_name, $5 plan_handle (#7175).
    /// <para>A recompiled procedure has a row per plan_handle, so a history row's $5 sorts first. With no match (or NULL $5) the newest
    /// plan wins.</para>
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
    /// The stored plan for a Top-Procedures row, or null when none was captured.
    /// <paramref name="planHandle"/> is the compiled plan a history row names (#7175), preferred over the newest. Null means the newest.
    /// </summary>
    public async Task<string?> GetProcedureStatsPlanXmlAsync(
        int serverId, string databaseName, string schemaName, string objectName, string? planHandle = null, CancellationToken cancellationToken = default)
        => (await GetProcedureStatsPlanAsync(serverId, databaseName, schemaName, objectName, planHandle, cancellationToken))?.PlanXml;

    /// <summary>
    /// <see cref="GetProcedureStatsPlanXmlAsync"/> plus which plan the read picked (#7175): its plan handle and
    /// snapshot time, and whether that is NOT the plan the caller asked for. The asked-for handle is looked for among the
    /// collected plans, then among the over-cap plans fetched later, before another plan is given (#13520).
    /// </summary>
    public async Task<StoredPlanRead?> GetProcedureStatsPlanAsync(
        int serverId, string databaseName, string schemaName, string objectName, string? planHandle = null, CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(objectName))
        {
            return null;
        }

        StoredPlanRead? other = null;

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
                other = StoredPlanRead.Of(captured.Value, planHandle);
                if (!other.IsFallback)
                {
                    return other;
                }
            }
        }

        if (!string.IsNullOrEmpty(planHandle))
        {
            await using var own = _dataSource.CreateCommand(OversizedPlanBacklog.ProcedureStatsPlanByHandleSql);
            own.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            own.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            own.Parameters.Add(new NpgsqlParameter<string> { TypedValue = planHandle });
            if (await ReadBacklogPlanXmlAsync(own, cancellationToken) is { } ownPlan)
            {
                return new StoredPlanRead(ownPlan, planHandle, null, IsFallback: false);
            }
        }

        if (other is not null)
        {
            return other;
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
    /// Runs one of the two fetched-plan reads of a query row (#13520). They take the same five parameters.
    /// </summary>
    private async Task<string?> ReadFetchedQueryPlanAsync(
        string sql, int serverId, string? planHandle, string queryHash, string? databaseName, string queryPlanHash, CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter { Value = string.IsNullOrEmpty(planHandle) ? DBNull.Value : planHandle, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queryHash });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = databaseName ?? "" });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = queryPlanHash });
        return await ReadBacklogPlanXmlAsync(command, cancellationToken);
    }

    /// <summary>
    /// Executes a one-column backlog read (#3392). Plain text, never gzip: a capped row produced no dim row to compress into.
    /// </summary>
    private static async Task<string?> ReadBacklogPlanXmlAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return result is string plan ? plan : null;
    }

    /// <summary>
    /// Executes a plan read whose columns are (text, gzip bytea, plan id, collection time) and resolves the form the row carries (#2069, #7175).
    /// One row max.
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
/// A stored plan and which one it is (#7175). <paramref name="PlanId"/> is the plan hash (query stats) or plan handle (procedures),
/// null for a backlog plan the caller did not name. <paramref name="CollectionTime"/> is the snapshot time (naive UTC), null for the backlog.
/// <paramref name="IsFallback"/> is true when the caller asked for a specific plan and got another one instead.
/// </summary>
public sealed record StoredPlanRead(string PlanXml, string? PlanId, DateTime? CollectionTime, bool IsFallback)
{
    internal static StoredPlanRead Of((string Text, string? PlanId, DateTime? CollectionTime) picked, string? requestedPlanId)
        => new(picked.Text, picked.PlanId, picked.CollectionTime,
            !string.IsNullOrEmpty(requestedPlanId) && !string.Equals(picked.PlanId, requestedPlanId, StringComparison.Ordinal));

    internal static StoredPlanRead? Of(string? backlogPlanXml, string? requestedPlanId)
        => backlogPlanXml is null ? null : new(backlogPlanXml, null, null, !string.IsNullOrEmpty(requestedPlanId));
}
