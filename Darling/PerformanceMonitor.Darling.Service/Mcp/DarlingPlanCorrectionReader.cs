/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The automatic plan correction reads for the MCP/web surface (#2028) — the Viewer's
/// <c>ViewerDataService.PlanCorrection.cs</c> reads, mirrored service-side the way
/// <see cref="DarlingBlockingReader"/> mirrors the blocking reads (the service cannot reference the WPF
/// viewer assembly, so the SQL twins by convention and the tests pin both shapes). One collector row carries
/// two layers: the per-database FORCE_LAST_GOOD_PLAN enablement state repeats on every one of that
/// database's recommendation rows, and a database with nothing to recommend lands a single enablement-only
/// row whose <c>recommendation_name</c> is NULL. The recommendations read drops those rows; the tuning-state
/// read keeps exactly one per database.
///
/// <para><b>The four recommendation lifecycle times are stored naive UTC and are projected as stored.</b>
/// <c>PlanCorrectionCollector</c> ships <c>valid_since</c>, <c>last_refresh</c>,
/// <c>execute_action_initiated_time</c> and <c>revert_action_initiated_time</c> verbatim off
/// <c>sys.dm_db_tuning_recommendations</c> and applies no clock expression of its own, so the frame is the
/// DMV's to decide — and for these four the DMV reports UTC. Shipping a DMV verbatim is evidence about the
/// collector, not about the frame, so the frame here is MEASURED against the collector-written UTC
/// <c>collection_time</c> on the same row: across 1,015,268 rows on a fleet whose reported offset is -240,
/// the newest value of each of the four lands within 0.2 minutes of <c>collection_time</c>, which a value
/// in the server's local clock could not come nearer than 240 minutes behind. The twelve other server-local
/// MCP stamps, measured the same way in the same run, land at -240, so the instrument discriminates rather
/// than answering UTC to everything. Subtracting the offset here would place every actively-refreshing
/// recommendation four hours AFTER the read that observed it. The tuning-state read needs nothing either:
/// its only timestamp is <c>collection_time</c>.</para>
/// </summary>
internal static class DarlingPlanCorrectionReader
{
    /// <summary>
    /// The engine's automatic plan correction recommendations for one server over the window, newest first.
    /// <c>recommendation_name IS NOT NULL</c> drops the enablement-only rows. The four lifecycle times are
    /// projected as stored, because the DMV reports them in UTC (see the class remarks). $1 server_id,
    /// $2 window start, $3 window end (naive UTC), $4 row cap, $5 the chosen databases (#5244: one text[], NULL for every
    /// database), $6 the Query Store query id (#10845: one bigint, NULL for every query), applied before the cap.
    ///
    /// <para>The cap is a PARAMETER, not a literal (#3541 A3). It was <c>LIMIT 200</c> mirroring the Viewer's
    /// grid, with the tool taking <c>limit</c> of those on top — and this table is the one where a fixed row
    /// cap most misrepresents a window, because the collector RE-CAPTURES every open recommendation on every
    /// cycle. A handful of recommendations on a five-minute cadence fills 200 rows in roughly sixteen hours,
    /// so a 168-hour request was answered from its newest sixteen and nothing said so. The tool now passes
    /// <c>limit + 1</c> and publishes the page's actual time reach beside the window it was asked for.</para>
    /// </summary>
    public const string PlanCorrectionsSql = @"
SELECT
    collection_time,
    database_name,
    query_text,
    recommendation_state,
    recommendation_state_reason,
    recommendation_reason,
    score,
    estimated_gain_seconds,
    query_id,
    regressed_plan_id,
    last_good_plan_id,
    last_good_plan_forcing_type,
    last_good_plan_is_forced,
    last_good_plan_force_failure_reason,
    regressed_plan_execution_count,
    regressed_plan_cpu_time_average_ms,
    last_good_plan_execution_count,
    last_good_plan_cpu_time_average_ms,
    valid_since,
    last_refresh,
    execute_action_initiated_by,
    execute_action_initiated_time,
    revert_action_initiated_by,
    revert_action_initiated_time
FROM plan_correction
WHERE server_id = $1
AND   collection_time > $2
AND   collection_time <= $3
AND   recommendation_name IS NOT NULL
AND   ($5::text[] IS NULL OR database_name = ANY($5))
AND   ($6::bigint IS NULL OR query_id = $6)
ORDER BY collection_time DESC, score DESC
LIMIT $4";

    /// <summary>
    /// #5644 W21: <see cref="PlanCorrectionsSql"/> collapsed to ONE row per recommendation (database + the engine's
    /// <c>recommendation_name</c> + the <c>query_id</c> it targets, because the engine can reuse a name for a different query
    /// after a restart). The collector re-captures every open recommendation on every cycle, so the per-capture
    /// read above fills a 50-row page with three recommendations seen seventeen times each. This read returns each
    /// recommendation's NEWEST capture (so <c>collection_time</c> is its last-seen time and the state is its latest), with
    /// <c>first_seen</c> (its oldest capture in the window) and <c>capture_count</c> (captures in the window) as the two
    /// trailing columns. The cap bounds DISTINCT recommendations, newest last-seen first. The same $1-$6 parameters.
    /// Used by the web read only; the MCP tool keeps the per-capture rows its contract documents.
    /// </summary>
    public const string PlanCorrectionsCollapsedSql = @"
/* #8570: rank on the narrow columns only. The first form carried query_text and about twenty other columns through the window
   sorts to keep one row per recommendation, so a compressed week of captures decompressed and sorted every row's wide text to
   throw nearly all of it away. The tie-break columns stay in the rank, so a tie resolves exactly as before. The wide columns are
   fetched for the page's rows only, by that row's own key (NULL-safe: a nullable key column must still find its row, and a full
   tie on the key takes one row, as the rank's own pick of one did). */
WITH ranked AS (
    SELECT
        collection_time,
        database_name,
        recommendation_name,
        query_id,
        score,
        regressed_plan_id,
        last_refresh,
        ROW_NUMBER() OVER (PARTITION BY database_name, recommendation_name, query_id ORDER BY collection_time DESC, score DESC NULLS LAST, regressed_plan_id DESC NULLS LAST, last_refresh DESC NULLS LAST) AS newest_rank,
        MIN(collection_time) OVER (PARTITION BY database_name, recommendation_name, query_id) AS first_seen,
        COUNT(*) OVER (PARTITION BY database_name, recommendation_name, query_id) AS capture_count
    FROM plan_correction
    WHERE server_id = $1
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   recommendation_name IS NOT NULL
    AND   ($5::text[] IS NULL OR database_name = ANY($5))
    AND   ($6::bigint IS NULL OR query_id = $6)
),
page AS (
    SELECT
        collection_time,
        database_name,
        recommendation_name,
        query_id,
        score,
        regressed_plan_id,
        last_refresh,
        first_seen,
        capture_count
    FROM ranked
    WHERE newest_rank = 1
    ORDER BY collection_time DESC, score DESC, database_name, query_id
    LIMIT $4
),
wide AS (
    SELECT DISTINCT ON (collection_time, database_name, recommendation_name, query_id, score, regressed_plan_id, last_refresh)
        collection_time,
        database_name,
        recommendation_name,
        query_id,
        score,
        regressed_plan_id,
        last_refresh,
        query_text,
        recommendation_state,
        recommendation_state_reason,
        recommendation_reason,
        estimated_gain_seconds,
        last_good_plan_id,
        last_good_plan_forcing_type,
        last_good_plan_is_forced,
        last_good_plan_force_failure_reason,
        regressed_plan_execution_count,
        regressed_plan_cpu_time_average_ms,
        last_good_plan_execution_count,
        last_good_plan_cpu_time_average_ms,
        valid_since,
        execute_action_initiated_by,
        execute_action_initiated_time,
        revert_action_initiated_by,
        revert_action_initiated_time
    FROM plan_correction
    WHERE server_id = $1
    AND   recommendation_name IS NOT NULL
    AND   collection_time = ANY (ARRAY(SELECT collection_time FROM page))
    ORDER BY collection_time, database_name, recommendation_name, query_id, score, regressed_plan_id, last_refresh
)
SELECT
    page.collection_time,
    page.database_name,
    wide.query_text,
    wide.recommendation_state,
    wide.recommendation_state_reason,
    wide.recommendation_reason,
    page.score,
    wide.estimated_gain_seconds,
    page.query_id,
    page.regressed_plan_id,
    wide.last_good_plan_id,
    wide.last_good_plan_forcing_type,
    wide.last_good_plan_is_forced,
    wide.last_good_plan_force_failure_reason,
    wide.regressed_plan_execution_count,
    wide.regressed_plan_cpu_time_average_ms,
    wide.last_good_plan_execution_count,
    wide.last_good_plan_cpu_time_average_ms,
    wide.valid_since,
    page.last_refresh,
    wide.execute_action_initiated_by,
    wide.execute_action_initiated_time,
    wide.revert_action_initiated_by,
    wide.revert_action_initiated_time,
    page.first_seen,
    page.capture_count
FROM page
JOIN wide
    ON  wide.collection_time = page.collection_time
    AND wide.database_name IS NOT DISTINCT FROM page.database_name
    AND wide.recommendation_name = page.recommendation_name
    AND wide.query_id IS NOT DISTINCT FROM page.query_id
    AND wide.score IS NOT DISTINCT FROM page.score
    AND wide.regressed_plan_id IS NOT DISTINCT FROM page.regressed_plan_id
    AND wide.last_refresh IS NOT DISTINCT FROM page.last_refresh
ORDER BY page.collection_time DESC, page.score DESC, page.database_name, page.query_id";

    /// <summary>
    /// The latest FORCE_LAST_GOOD_PLAN enablement snapshot per database. The enablement columns repeat on
    /// every one of a database's recommendation rows, so this takes the newest capture for the server and
    /// DISTINCTs it back to one row per database. $1 server_id, $2 the chosen databases (#5244: one text[], NULL for every
    /// database), $3 the instant the snapshot is read as of (NULL: no bound). The predicate filters ROWS of the snapshot: the
    /// newest-capture anchor stays the server's whole newest capture at or before $3, so a filtered and an unfiltered call show
    /// the same capture, and a read as of a past instant never shows a capture taken after it.
    /// </summary>
    public const string AutomaticTuningSql = @"
SELECT * FROM (
SELECT DISTINCT
    database_name,
    force_last_good_plan_desired_state,
    force_last_good_plan_actual_state,
    force_last_good_plan_reason,
    collection_time
FROM plan_correction
WHERE server_id = $1
AND   collection_time = (SELECT MAX(collection_time) FROM plan_correction WHERE server_id = $1 AND ($3::timestamp IS NULL OR collection_time <= $3))
AND   ($2::text[] IS NULL OR database_name = ANY($2))
) AS d
/* #7699 item 2: tempdb is on the collector's list but sys.database_automatic_tuning_options has no row for it, so it
   came back as a name over empty states. A row with no state at all is left out. */
WHERE d.force_last_good_plan_desired_state IS NOT NULL
OR    d.force_last_good_plan_actual_state IS NOT NULL
ORDER BY lower(database_name), database_name";

    /// <summary>One recommendation row the engine produced (or acted on) in the window.</summary>
    public sealed record PlanCorrectionRow(
        DateTime CollectionTime,
        string DatabaseName,
        string? QueryText,
        string? RecommendationState,
        string? RecommendationStateReason,
        string? RecommendationReason,
        int? Score,
        double? EstimatedGainSeconds,
        long? QueryId,
        long? RegressedPlanId,
        long? LastGoodPlanId,
        string? LastGoodPlanForcingType,
        bool? LastGoodPlanIsForced,
        string? LastGoodPlanForceFailureReason,
        long? RegressedPlanExecutionCount,
        double? RegressedPlanCpuTimeAverageMs,
        long? LastGoodPlanExecutionCount,
        double? LastGoodPlanCpuTimeAverageMs,
        DateTime? ValidSinceUtc,
        DateTime? LastRefreshUtc,
        string? ExecuteActionInitiatedBy,
        DateTime? ExecuteActionInitiatedTimeUtc,
        string? RevertActionInitiatedBy,
        DateTime? RevertActionInitiatedTimeUtc,
        DateTime? FirstSeen = null,
        long? CaptureCount = null);

    /// <summary>One database's FORCE_LAST_GOOD_PLAN enablement state at the newest capture.</summary>
    public sealed record AutomaticTuningRow(
        string DatabaseName,
        string? DesiredState,
        string? ActualState,
        string? Reason,
        DateTime CollectionTime);

    /// <summary>The newest <paramref name="cap"/> recommendation rows over the window. Callers detecting
    /// truncation pass <c>limit + 1</c> and read the extra row as the signal. <paramref name="databases"/> (#5244) narrows
    /// to the chosen databases before the cap (<see cref="DatabaseFilter.All"/>, the default: every database), and <paramref name="queryId"/>
    /// (#10845) to that Query Store query id before the cap (null, the default: every query).</summary>
    public static Task<List<PlanCorrectionRow>> GetPlanCorrectionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases = default, long? queryId = null,
        CancellationToken cancellationToken = default)
        => ReadPlanCorrectionsAsync(postgres, serverId, startUtc, endUtc, cap, databases, queryId, collapse: false, cancellationToken);

    /// <summary><see cref="GetPlanCorrectionsAsync"/> collapsed to one row per recommendation (#5644 W21, <see cref="PlanCorrectionsCollapsedSql"/>):
    /// each row is the recommendation's newest capture with <c>FirstSeen</c> and <c>CaptureCount</c> set, and the cap counts recommendations.</summary>
    public static Task<List<PlanCorrectionRow>> GetCollapsedPlanCorrectionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases = default, long? queryId = null,
        CancellationToken cancellationToken = default)
        => ReadPlanCorrectionsAsync(postgres, serverId, startUtc, endUtc, cap, databases, queryId, collapse: true, cancellationToken);

    private static async Task<List<PlanCorrectionRow>> ReadPlanCorrectionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int cap, DatabaseFilter databases, long? queryId, bool collapse,
        CancellationToken cancellationToken)
    {
        var rows = new List<PlanCorrectionRow>();
        await using var command = postgres.CreateCommand(collapse ? PlanCorrectionsCollapsedSql : PlanCorrectionsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(cap);
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = (object?)queryId ?? DBNull.Value });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PlanCorrectionRow(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? "" : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetDouble(7),
                reader.IsDBNull(8) ? null : reader.GetInt64(8),
                reader.IsDBNull(9) ? null : reader.GetInt64(9),
                reader.IsDBNull(10) ? null : reader.GetInt64(10),
                reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.IsDBNull(12) ? null : reader.GetBoolean(12),
                reader.IsDBNull(13) ? null : reader.GetString(13),
                reader.IsDBNull(14) ? null : reader.GetInt64(14),
                reader.IsDBNull(15) ? null : reader.GetDouble(15),
                reader.IsDBNull(16) ? null : reader.GetInt64(16),
                reader.IsDBNull(17) ? null : reader.GetDouble(17),
                reader.IsDBNull(18) ? null : reader.GetDateTime(18),
                reader.IsDBNull(19) ? null : reader.GetDateTime(19),
                reader.IsDBNull(20) ? null : reader.GetString(20),
                reader.IsDBNull(21) ? null : reader.GetDateTime(21),
                reader.IsDBNull(22) ? null : reader.GetString(22),
                reader.IsDBNull(23) ? null : reader.GetDateTime(23),
                collapse && !reader.IsDBNull(24) ? reader.GetDateTime(24) : null,
                collapse && !reader.IsDBNull(25) ? reader.GetInt64(25) : null));
        }

        return rows;
    }

    /// <summary>The newest enablement snapshot, one row per database; <paramref name="databases"/> (#5244) keeps only the
    /// chosen databases' rows and never moves the snapshot anchor (<see cref="DatabaseFilter.All"/>, the default: every
    /// database).</summary>
    public static async Task<List<AutomaticTuningRow>> GetLatestAutomaticTuningAsync(
        NpgsqlDataSource postgres, int serverId, DatabaseFilter databases = default, DateTime? asOf = null, CancellationToken cancellationToken = default)
    {
        var rows = new List<AutomaticTuningRow>();
        await using var command = postgres.CreateCommand(AutomaticTuningSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp,
            Value = asOf is { } bound ? DateTime.SpecifyKind(bound, DateTimeKind.Unspecified) : DBNull.Value,
        });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new AutomaticTuningRow(
                reader.IsDBNull(0) ? "" : reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetDateTime(4)));
        }

        return rows;
    }
}
