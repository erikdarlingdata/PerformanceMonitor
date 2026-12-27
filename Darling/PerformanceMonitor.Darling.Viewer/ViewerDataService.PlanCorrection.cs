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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The two automatic plan correction reads (#1952), ported from Lite. They read the base <c>plan_correction</c> table.
/// Each recommendation row repeats the per-database enablement state, and a database with nothing to recommend has one
/// enablement-only row with a NULL <c>recommendation_name</c>: Plan Corrections drops it, Automatic Tuning keeps one per database.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Engine plan correction recommendations over the window, each once at its newest capture (#13802), keyed as the web page keys it:
    /// database, name and query id. The SQL keeps the chronological ORDER BY because the grid sorts by score. The rank reads narrow
    /// columns only, and the wide text is read for the page's rows (#8570).
    /// $1 server_id, $2 window start, $3 window end (naive UTC), $4 db filter.
    /// </summary>
    public const string PlanCorrectionsSql = """
        WITH ranked AS (
            SELECT
                collection_time,
                database_name,
                recommendation_name,
                query_id,
                score,
                regressed_plan_id,
                last_refresh,
                ROW_NUMBER() OVER (PARTITION BY database_name, recommendation_name, query_id ORDER BY collection_time DESC, score DESC NULLS LAST, regressed_plan_id DESC NULLS LAST, last_refresh DESC NULLS LAST) AS newest_rank
            FROM plan_correction
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
            AND   recommendation_name IS NOT NULL
            AND   ($4::text[] IS NULL OR database_name = ANY($4))
        ),
        page AS (
            SELECT
                collection_time,
                database_name,
                recommendation_name,
                query_id,
                score,
                regressed_plan_id,
                last_refresh
            FROM ranked
            WHERE newest_rank = 1
            ORDER BY collection_time DESC, score DESC, recommendation_name, database_name, query_id
            LIMIT 200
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
                is_executable_action,
                is_revertable_action,
                execute_action_initiated_by,
                execute_action_initiated_time,
                revert_action_initiated_by,
                revert_action_initiated_time,
                implementation_script
            FROM plan_correction
            WHERE server_id = $1
            AND   recommendation_name IS NOT NULL
            AND   collection_time = ANY (ARRAY(SELECT collection_time FROM page))
            ORDER BY collection_time, database_name, recommendation_name, query_id, score, regressed_plan_id, last_refresh
        )
        SELECT
            page.collection_time,
            wide.query_text,
            page.database_name,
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
            wide.is_executable_action,
            wide.is_revertable_action,
            wide.execute_action_initiated_by,
            wide.execute_action_initiated_time,
            wide.revert_action_initiated_by,
            wide.revert_action_initiated_time,
            wide.implementation_script
        FROM page
        JOIN wide
          ON  wide.collection_time = page.collection_time
          AND wide.recommendation_name = page.recommendation_name
          AND wide.database_name IS NOT DISTINCT FROM page.database_name
          AND wide.query_id IS NOT DISTINCT FROM page.query_id
          AND wide.score IS NOT DISTINCT FROM page.score
          AND wide.regressed_plan_id IS NOT DISTINCT FROM page.regressed_plan_id
          AND wide.last_refresh IS NOT DISTINCT FROM page.last_refresh
        ORDER BY page.collection_time DESC, page.score DESC, page.recommendation_name, page.database_name, page.query_id
        """;

    /// <summary>
    /// The latest FORCE_LAST_GOOD_PLAN enablement snapshot per database: the newest capture, DISTINCTed to one row per database.
    /// $1 server_id, $2 db filter.
    /// </summary>
    public const string AutomaticTuningSql = """
        SELECT * FROM (
        SELECT DISTINCT
            database_name,
            force_last_good_plan_desired_state,
            force_last_good_plan_actual_state,
            force_last_good_plan_reason,
            create_index_actual_state,
            drop_index_actual_state,
            collection_time
        FROM plan_correction
        WHERE server_id = $1
        AND   collection_time = (SELECT MAX(collection_time) FROM plan_correction WHERE server_id = $1)
        AND   ($2::text[] IS NULL OR database_name = ANY($2))
        ) AS d
        WHERE d.force_last_good_plan_desired_state IS NOT NULL
        OR    d.force_last_good_plan_actual_state IS NOT NULL
        OR    d.create_index_actual_state IS NOT NULL
        OR    d.drop_index_actual_state IS NOT NULL
        ORDER BY lower(database_name), database_name
        """;

    /// <summary>The most recommendations the grid lists, the 200 seen last. <see cref="PlanCorrectionsSql"/>'s LIMIT is the same number.</summary>
    public const int PlanCorrectionsRowCap = 200;

    /// <summary>
    /// Where this server's plan_correction coverage starts for the window (#4966), through <see cref="DataWindowFloor"/>.
    /// Null when the window holds no row and no logged run, and when it lies wholly before the coverage.
    /// </summary>
    public Task<DateTime?> GetPlanCorrectionsDataStartAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.GetForServerAsync(_dataSource, DataWindowFloor.Source.ForCollectorTable("plan_correction"), serverId, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>Automatic plan correction recommendations over the window (Plan Corrections grid).</summary>
    public async Task<List<PlanCorrectionRow>> GetPlanCorrectionsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var rows = new List<PlanCorrectionRow>();

        await using var command = _dataSource.CreateCommand(PlanCorrectionsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        AddWindowParameters(command, serverId, startUtc, endUtc);
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PlanCorrectionRow
            {
                CollectionTime = reader.GetDateTime(0),
                QueryText = reader.IsDBNull(1) ? "" : reader.GetString(1),
                DatabaseName = reader.IsDBNull(2) ? "" : reader.GetString(2),
                RecommendationState = reader.IsDBNull(3) ? "" : reader.GetString(3),
                RecommendationStateReason = reader.IsDBNull(4) ? "" : reader.GetString(4),
                RecommendationReason = reader.IsDBNull(5) ? "" : reader.GetString(5),
                Score = reader.IsDBNull(6) ? null : reader.GetInt32(6),
                EstimatedGainSeconds = reader.IsDBNull(7) ? null : reader.GetDouble(7),
                QueryId = reader.IsDBNull(8) ? null : reader.GetInt64(8),
                RegressedPlanId = reader.IsDBNull(9) ? null : reader.GetInt64(9),
                LastGoodPlanId = reader.IsDBNull(10) ? null : reader.GetInt64(10),
                LastGoodPlanForcingType = reader.IsDBNull(11) ? "" : reader.GetString(11),
                LastGoodPlanIsForced = reader.IsDBNull(12) ? null : reader.GetBoolean(12),
                LastGoodPlanForceFailureReason = reader.IsDBNull(13) ? "" : reader.GetString(13),
                RegressedPlanExecutionCount = reader.IsDBNull(14) ? null : reader.GetInt64(14),
                RegressedPlanCpuTimeAverageMs = reader.IsDBNull(15) ? null : reader.GetDouble(15),
                LastGoodPlanExecutionCount = reader.IsDBNull(16) ? null : reader.GetInt64(16),
                LastGoodPlanCpuTimeAverageMs = reader.IsDBNull(17) ? null : reader.GetDouble(17),
                ValidSince = reader.IsDBNull(18) ? null : reader.GetDateTime(18),
                LastRefresh = reader.IsDBNull(19) ? null : reader.GetDateTime(19),
                IsExecutableAction = reader.IsDBNull(20) ? null : reader.GetBoolean(20),
                IsRevertableAction = reader.IsDBNull(21) ? null : reader.GetBoolean(21),
                ExecuteActionInitiatedBy = reader.IsDBNull(22) ? "" : reader.GetString(22),
                ExecuteActionInitiatedTime = reader.IsDBNull(23) ? null : reader.GetDateTime(23),
                RevertActionInitiatedBy = reader.IsDBNull(24) ? "" : reader.GetString(24),
                RevertActionInitiatedTime = reader.IsDBNull(25) ? null : reader.GetDateTime(25),
                ImplementationScript = reader.IsDBNull(26) ? "" : reader.GetString(26),
            });
        }

        return rows;
    }

    /// <summary>Latest per-database FORCE_LAST_GOOD_PLAN enablement snapshot (Automatic Tuning grid).</summary>
    public async Task<List<AutomaticTuningRow>> GetLatestAutomaticTuningAsync(
        int serverId, IReadOnlyList<string>? databaseNames = null, CancellationToken cancellationToken = default)
    {
        var rows = new List<AutomaticTuningRow>();

        await using var command = _dataSource.CreateCommand(AutomaticTuningSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(DatabaseFilterParameter(databaseNames));
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new AutomaticTuningRow
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                DesiredState = reader.IsDBNull(1) ? "" : reader.GetString(1),
                ActualState = reader.IsDBNull(2) ? "" : reader.GetString(2),
                Reason = reader.IsDBNull(3) ? "" : reader.GetString(3),
                CreateIndexState = reader.IsDBNull(4) ? "" : reader.GetString(4),
                DropIndexState = reader.IsDBNull(5) ? "" : reader.GetString(5),
                CollectionTime = reader.GetDateTime(6),
            });
        }

        return rows;
    }
}

/// <summary>
/// One automatic plan correction recommendation grid row (#1952). Timestamps are stored naive UTC and
/// convert for display via <see cref="ViewerTimeHelper.ForDisplay"/>.
/// </summary>
public class PlanCorrectionRow
{
    public DateTime CollectionTime { get; set; }
    public string QueryText { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string RecommendationState { get; set; } = "";
    public string RecommendationStateReason { get; set; } = "";
    public string RecommendationReason { get; set; } = "";
    public int? Score { get; set; }
    public double? EstimatedGainSeconds { get; set; }
    public long? QueryId { get; set; }
    public long? RegressedPlanId { get; set; }
    public long? LastGoodPlanId { get; set; }
    public string LastGoodPlanForcingType { get; set; } = "";
    public bool? LastGoodPlanIsForced { get; set; }
    public string LastGoodPlanForceFailureReason { get; set; } = "";
    public long? RegressedPlanExecutionCount { get; set; }
    public double? RegressedPlanCpuTimeAverageMs { get; set; }
    public long? LastGoodPlanExecutionCount { get; set; }
    public double? LastGoodPlanCpuTimeAverageMs { get; set; }
    public DateTime? ValidSince { get; set; }
    public DateTime? LastRefresh { get; set; }
    public bool? IsExecutableAction { get; set; }
    public bool? IsRevertableAction { get; set; }
    public string ExecuteActionInitiatedBy { get; set; } = "";
    public DateTime? ExecuteActionInitiatedTime { get; set; }
    public string RevertActionInitiatedBy { get; set; } = "";
    public DateTime? RevertActionInitiatedTime { get; set; }
    public string ImplementationScript { get; set; } = "";

    public string CollectionTimeLocal => Local(CollectionTime);

    /* sys.dm_db_tuning_recommendations reports these four in UTC, the same frame CollectionTime above is
       in, so they render through FormatStoredUtc and not through FormatServerClock. The frame is measured
       against the collector-written UTC collection_time rather than inferred from PlanCorrectionCollector
       shipping the DMV verbatim; DarlingPlanCorrectionReader's remarks carry the measurement. The renderer
       is named at the site rather than reached through a one-hop wrapper, because a wrapper hides the
       renderer's name from the clock-frame census that keys on it. */
    public string ValidSinceLocal => ViewerDataService.FormatStoredUtc(ValidSince);
    public string LastRefreshLocal => ViewerDataService.FormatStoredUtc(LastRefresh);
    public string ExecuteActionInitiatedTimeLocal => ViewerDataService.FormatStoredUtc(ExecuteActionInitiatedTime);
    public string RevertActionInitiatedTimeLocal => ViewerDataService.FormatStoredUtc(RevertActionInitiatedTime);

    /* Tri-state: the flags are NULL when Query Store aged the plan out, which is not the same as "No". */
    public string ForcedDisplay => YesNo(LastGoodPlanIsForced);
    public string ExecutableDisplay => YesNo(IsExecutableAction);
    public string RevertableDisplay => YesNo(IsRevertableAction);

    /// <summary>A naive-UTC stamp in the display mode. NOT for a server-clock column — every one of
    /// those in this row uses <see cref="ViewerDataService.FormatServerClock"/> instead.</summary>
    internal static string Local(DateTime? naiveUtc)
        => naiveUtc is { } utc ? ViewerTimeHelper.FormatForDisplay(utc, "yyyy-MM-dd HH:mm:ss") : "";

    private static string YesNo(bool? value) => value is bool flag ? (flag ? "Yes" : "No") : "";
}

/// <summary>
/// One FORCE_LAST_GOOD_PLAN enablement row (#1952) — the latest per-database automatic tuning state. Reason
/// is populated only when the engine could not honour the desired state.
/// </summary>
public class AutomaticTuningRow
{
    public string DatabaseName { get; set; } = "";
    public string DesiredState { get; set; } = "";
    public string ActualState { get; set; } = "";
    public string Reason { get; set; } = "";
    public string CreateIndexState { get; set; } = "";
    public string DropIndexState { get; set; } = "";
    public DateTime CollectionTime { get; set; }

    public string CollectionTimeLocal => PlanCorrectionRow.Local(CollectionTime);
}
