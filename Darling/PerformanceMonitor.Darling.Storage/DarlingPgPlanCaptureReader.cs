/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_plan_capture</c> — plans captured by <c>auto_explain</c> (#2566).
///
/// <para><b>Grouped by plan, not by capture.</b> The collector reads a bounded tail of the log every cycle,
/// so the same plan is legitimately captured many times — and the overlapping window means the SAME
/// execution can be seen twice. Returning raw captures would rank by how often the reader happened to look.
/// Rows are grouped on <c>(query_id, plan_hash)</c>, which is what makes "this shape ran a lot and is slow"
/// answerable at all. The hash is of the plan's SHAPE (#5114), so captures whose estimates differ share a group, and
/// the counts and durations sum over all of them.</para>
///
/// <para><b>The plan JSON returned here is already redacted</b> — the collector strips it before storage, so
/// there is no un-redacted copy anywhere for a read to leak. Nothing here needs to re-check that, and
/// nothing here should re-derive it.</para>
///
/// <para>Ranked by TOTAL duration rather than max: a plan that takes 40 ms and runs constantly costs more
/// than one that took 900 ms once, and the second is usually a cold cache.</para>
/// </summary>
public static class DarlingPgPlanCaptureReader
{
    /// <param name="Captures">How many times this shape was seen. A count of the CAPTURES, which the
    /// overlapping tail read can inflate — treat it as a frequency signal rather than an execution count;
    /// <c>pg_statement_stats.calls</c> is the authority on that.</param>
    /// <param name="PlanJson">The JSON of the group's latest collection cycle, redacted at collection (literals and query text
    /// never reach the store). Its estimates and counters are that capture's: the hash does not cover them, so
    /// the group's other captures may carry different ones.</param>
    /// <param name="QueryText">#7428: the normalised statement text captured for <see cref="QueryId"/> in
    /// <c>collect.pg_statement_text</c>, or null until the hourly capture reaches that id. Also null for id 0, which
    /// names no statement. This is not the plan's own text: the plan is redacted at collection and carries none.</param>
    /// <param name="FirstSeen">#12273: the earliest collection time of this plan hash's captures in the window, beside
    /// <paramref name="LastSeen"/> (the latest). Equal to it for a plan captured once.</param>
    /// <param name="LatestDurationMs">#12352: the <c>duration_ms</c> of the capture <paramref name="PlanJson"/> comes from, null when that
    /// capture stored none. auto_explain JSON carries no Execution Time, so a rule that divides by the statement's time (the JIT share) needs this
    /// beside the plan, the way <see cref="PgPlanLatestCapture.DurationMs"/> serves the MCP compare.</param>
    /// <param name="PlanSource">#12361: <see cref="PgPlanCaptureSource.AutoExplain"/> for a plan the server ran and logged, <see cref="PgPlanCaptureSource.Generic"/> for an
    /// estimated plan (no actual rows, timings or buffers, and no duration). A group that holds both reads <c>auto_explain</c>, and its
    /// <paramref name="PlanJson"/> and <paramref name="LatestDurationMs"/> come from that source: an actual plan beats an estimate.</param>
    public sealed record PgPlanCaptureRow(
        long QueryId,
        string? PlanHash,
        string? TopNodeType,
        int NodeCount,
        long Captures,
        double? TotalDurationMs,
        double? MaxDurationMs,
        double? AvgDurationMs,
        string? PlanJson,
        DateTime LastSeen,
        string? QueryText = null,
        DateTime FirstSeen = default,
        double? LatestDurationMs = null,
        string PlanSource = PgPlanCaptureSource.AutoExplain);

    /* The hash is of the plan's SHAPE (#5114), so the JSON of one group is NOT identical across its captures: they
       differ in costs, row estimates and runtime counters. The group is ranked and cut first, without the JSON, and
       the LATERAL then fetches the JSON of the group's latest collection cycle for the page only - a real capture's
       own numbers, and kilobyte-sized text is read for the rows returned rather than aggregated over every group.
       Two captures of one plan can share a cycle's timestamp, so max() picks one of them deterministically; the
       lookup is an equality on that timestamp, bounded by the same (server_id, collection_time) index. #12352: the
       duration is taken from the row max(plan_json) picks (array_agg ordered by plan_json DESC), not by its own max(),
       so the JIT share divides by the statement time of the execution the plan came from. The outer
       LIMIT repeats the inner one, because the paged-read contract wants every such read to end in its bound. top_node_type and
       node_count are shape properties, so min() and max() over a group are exact.

       #7428: the statement text is joined in the outer query, after the inner cap, so only the page's groups (limit,
       limit + 1 from the tool) look anything up. The text store has (server_id, queryid) as its PRIMARY KEY (#2219),
       so the join is an index lookup per group and cannot multiply one: two plan shapes of one statement carry the same
       text. Query id 0 and NULL find nothing and read as null.

       #12361: plan_source rides with the plan. A generic row has no duration, so a group of only generic rows sums to NULL and ranks
       LAST (PostgreSQL sorts NULL first in a DESC order, which would put every estimate above every measured plan), and a group that holds
       both sources reads auto_explain, with its plan and duration taken from the newest auto_explain cycle: an actual plan beats an
       estimate. min(plan_source) is that choice, because 'auto_explain' sorts before 'generic'. */
    public const string PgPlanCaptureSql = """
        SELECT
            g.query_id,
            g.plan_hash,
            g.top_node_type,
            g.node_count,
            g.captures,
            g.total_duration_ms,
            g.max_duration_ms,
            g.avg_duration_ms,
            latest.plan_json,
            g.last_seen,
            t.query_text,
            g.first_seen,
            latest.duration_ms,
            g.plan_source
        FROM (
            SELECT
                query_id,
                plan_hash,
                min(top_node_type)          AS top_node_type,
                max(node_count)             AS node_count,
                count(*)                    AS captures,
                sum(duration_ms)            AS total_duration_ms,
                max(duration_ms)            AS max_duration_ms,
                avg(duration_ms)            AS avg_duration_ms,
                max(collection_time)        AS last_seen,
                min(collection_time)        AS first_seen,
                min(plan_source)            AS plan_source,
                max(collection_time) FILTER (WHERE plan_source = 'auto_explain') AS last_actual
            FROM pg_plan_capture
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            /* The optional queryid pin, IN the SQL rather than filtered client-side over a page (#3533): the
               ranking is by total duration, so a cheap-but-wanted query sits arbitrarily far below the top and
               no page size makes it reachable — filtering a fetched page turned "ranked low" into "was never
               captured". NULL leaves the read as the top-duration page. */
            AND   ($4::bigint IS NULL OR query_id = $4)
            GROUP BY query_id, plan_hash
            ORDER BY sum(duration_ms) DESC NULLS LAST, max(collection_time) DESC
            LIMIT $5
        ) AS g
        LEFT JOIN LATERAL (
            SELECT max(c.plan_json) AS plan_json,
                   (array_agg(c.duration_ms ORDER BY c.plan_json DESC, c.duration_ms DESC NULLS LAST)
                       FILTER (WHERE c.plan_json IS NOT NULL))[1] AS duration_ms
            FROM pg_plan_capture AS c
            WHERE c.server_id = $1
            AND   c.collection_time = coalesce(g.last_actual, g.last_seen)
            AND   c.plan_source = g.plan_source
            AND   c.query_id IS NOT DISTINCT FROM g.query_id
            AND   c.plan_hash IS NOT DISTINCT FROM g.plan_hash
        ) AS latest ON true
        LEFT JOIN collect.pg_statement_text AS t
               ON  t.server_id = $1
               AND t.queryid   = g.query_id
        ORDER BY g.total_duration_ms DESC NULLS LAST, g.last_seen DESC
        LIMIT $5
        """;

    /// <summary>#12275: ONE capture of a statement, as <see cref="GetLatestCaptureAsync"/> returns it. The plan hash covers the shape and
    /// ignores estimates and counters, so a rule runs on this one capture and never on a group of them.</summary>
    /// <param name="DurationMs">The capture's <c>duration_ms</c>: auto_explain JSON carries no Execution Time, so a JIT share divides by this.</param>
    /// <param name="PlanSource">#12361: where the capture came from, <see cref="PgPlanCaptureSource.AutoExplain"/> or <see cref="PgPlanCaptureSource.Generic"/> (an estimate).</param>
    public sealed record PgPlanLatestCapture(
        long QueryId, string? PlanHash, string? TopNodeType, double? DurationMs, string? PlanJson, DateTime CollectionTime,
        string PlanSource = PgPlanCaptureSource.AutoExplain);

    /* #12275: the newest capture of one statement, and of one plan shape when a hash prefix is given. A capture that holds JSON
       sorts ahead of one that does not, so a newer row with a NULL plan never hides an older readable one. starts_with over
       lower() rather than LIKE, so a prefix cannot carry a wildcard. The window lower bound keeps the read inside the store's
       (server_id, collection_time) index and inside the 14 day retention. #12361: among readable plans an auto_explain capture sorts ahead of a generic
       one whatever their ages, because an actual plan beats an estimate; the source is returned with the plan. */
    public const string LatestCaptureSql = """
        SELECT
            query_id,
            plan_hash,
            top_node_type,
            duration_ms,
            plan_json,
            collection_time,
            plan_source
        FROM pg_plan_capture
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   query_id = $4
        AND   ($5::text IS NULL OR starts_with(lower(plan_hash), lower($5)))
        ORDER BY (plan_json IS NOT NULL) DESC, (plan_source = 'auto_explain') DESC, collection_time DESC, duration_ms DESC NULLS LAST
        LIMIT 1
        """;

    /// <param name="planHashPrefix">Hex digits the plan hash starts with, or null for the latest capture of any shape of the statement.</param>
    /// <returns>The capture, or null when the window holds none for the statement (or the prefix).</returns>
    public static async Task<PgPlanLatestCapture?> GetLatestCaptureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, long queryId, string? planHashPrefix,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(LatestCaptureSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(queryId);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Text,
            Value = (object?)planHashPrefix ?? DBNull.Value,
        });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
            return null;

        return new PgPlanLatestCapture(
            QueryId: reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
            PlanHash: reader.IsDBNull(1) ? null : reader.GetString(1),
            TopNodeType: reader.IsDBNull(2) ? null : reader.GetString(2),
            DurationMs: reader.IsDBNull(3) ? null : Convert.ToDouble(reader.GetValue(3)),
            PlanJson: reader.IsDBNull(4) ? null : reader.GetString(4),
            CollectionTime: DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc),
            PlanSource: reader.IsDBNull(6) ? PgPlanCaptureSource.AutoExplain : reader.GetString(6));
    }

    /// <summary>#12275 part 3: how many plan hashes <see cref="GetPlanHashesByPrefixAsync"/> returns. One more than a caller lists, so a cut shows.</summary>
    public const int PlanHashPrefixCandidateLimit = 11;

    /* #12275 part 3: the distinct plan hashes of one statement that start with a prefix and hold at least one readable plan, newest first.
       compare_pg_plans resolves each side's prefix with it: one row uses the hash, several are ambiguous, none is plan_expired. A capture
       without plan_json cannot be compared, so it does not count. The same starts_with over lower() and the same window bound as LatestCaptureSql. */
    public const string PlanHashesByPrefixSql = """
        SELECT
            plan_hash,
            max(collection_time) AS last_captured
        FROM pg_plan_capture
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   query_id = $4
        AND   plan_hash IS NOT NULL
        AND   plan_json IS NOT NULL
        AND   starts_with(lower(plan_hash), lower($5))
        GROUP BY plan_hash
        ORDER BY max(collection_time) DESC, plan_hash
        LIMIT $6
        """;

    /// <summary>One plan hash a prefix matched and when it was last captured.</summary>
    public sealed record PgPlanHashMatch(string PlanHash, DateTime LastCaptured);

    public static async Task<List<PgPlanHashMatch>> GetPlanHashesByPrefixAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, long queryId, string planHashPrefix,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(planHashPrefix);

        await using var command = postgres.CreateCommand(PlanHashesByPrefixSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(queryId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = planHashPrefix });
        command.Parameters.AddWithValue(PlanHashPrefixCandidateLimit);

        var matches = new List<PgPlanHashMatch>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
            matches.Add(new PgPlanHashMatch(reader.GetString(0), DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc)));
        return matches;
    }

    public static Task<List<PgPlanCaptureRow>> GetPgPlanCaptureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default) =>
        GetPgPlanCaptureAsync(postgres, serverId, startUtc, endUtc, limit, queryId: null, cancellationToken);

    /// <param name="queryId">Pins the read to one statement's plans, server-side, over the whole window.
    /// Null returns the top page by total duration instead.</param>
    public static async Task<List<PgPlanCaptureRow>> GetPgPlanCaptureAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        long? queryId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgPlanCaptureRow>();
        await using var command = postgres.CreateCommand(PgPlanCaptureSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, the convention every PostgreSQL read here follows. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        /* Typed explicitly rather than through AddWithValue: DBNull carries no type for Npgsql to infer,
           so an untyped null fails at bind time — the same reason the trend reader's TextOrNull exists. */
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Bigint,
            Value = (object?)queryId ?? DBNull.Value,
        });
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgPlanCaptureRow(
                QueryId: reader.IsDBNull(0) ? 0 : reader.GetInt64(0),
                PlanHash: reader.IsDBNull(1) ? null : reader.GetString(1),
                TopNodeType: reader.IsDBNull(2) ? null : reader.GetString(2),
                NodeCount: reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                Captures: reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                TotalDurationMs: reader.IsDBNull(5) ? null : reader.GetDouble(5),
                MaxDurationMs: reader.IsDBNull(6) ? null : reader.GetDouble(6),
                AvgDurationMs: reader.IsDBNull(7) ? null : Convert.ToDouble(reader.GetValue(7)),
                PlanJson: reader.IsDBNull(8) ? null : reader.GetString(8),
                LastSeen: reader.IsDBNull(9)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(9), DateTimeKind.Utc),
                QueryText: reader.IsDBNull(10) ? null : reader.GetString(10),
                FirstSeen: reader.IsDBNull(11)
                    ? default
                    : DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc),
                LatestDurationMs: reader.IsDBNull(12) ? null : Convert.ToDouble(reader.GetValue(12)),
                PlanSource: reader.IsDBNull(13) ? PgPlanCaptureSource.AutoExplain : reader.GetString(13)));
        }

        return rows;
    }
}
