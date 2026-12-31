/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.PlanAnalysis;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_plan_force_precheck</c>, a store-only read of whether a Query Store plan can be forced and what to check first (#5632).
/// It writes nothing and never connects to the monitored server.
/// <para>The verdict is <c>blocked</c> only for <c>plan_not_found</c> or <c>plan_already_forced</c>, <c>not_in_window</c> for a stored plan with no row in the window, else <c>not_blocked</c>. Other
/// facts are <c>warning</c>s, because the product sets no limit on a force, and the read never says a force is safe. A check the
/// store cannot answer is listed in <c>unknown</c>.</para>
/// <para>Compiled parameter values are customer values: they go only under <c>compiled_value</c>, which <c>mcp.dataDetail</c>
/// masks or withholds, and are never logged or put in a warning.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPlanForcePrecheckTools
{
    /// <summary>Stable warning codes (a consumer API: add freely, never respell). The gate's own blockers keep their own names and ride as warnings.</summary>
    internal const string CodeRecompileHint = "recompile_hint";
    internal const string CodeTempTable = "temp_table";
    internal const string CodeQueryStoreReadOnly = "query_store_read_only";
    internal const string CodePspVariant = "psp_variant";
    internal const string CodePlanIdTwoHashes = "plan_id_two_hashes";

    internal const string VerdictBlocked = "blocked";
    internal const string VerdictNotBlocked = "not_blocked";

    /// <summary>#13445: the store holds the plan and none of its rows is in the window, so nothing was checked and nothing blocks the force.</summary>
    internal const string VerdictNotInWindow = "not_in_window";

    /// <summary>The only two blockers: a force that cannot do anything.</summary>
    internal const string BlockerPlanNotFound = "plan_not_found";
    internal const string BlockerPlanAlreadyForced = "plan_already_forced";

    /// <summary>The <c>unknown</c> check names this read owns besides the warning codes.</summary>
    internal const string CheckForcingState = "forcing_state";
    internal const string CheckForcedPlanCapture = "forced_plan_capture";
    internal const string CheckRowsPerCall = "rows_per_call";
    internal const string CheckCpuPerExecution = "cpu_per_execution";
    internal const string CheckDurationPerExecution = "duration_per_execution";

    /// <summary>Most rows each of the shown lists carries.</summary>
    internal const int MaxListed = 20;

    /// <summary>How far back, before <c>as_of</c>, a job run is read for a forcing-named job or step.</summary>
    internal const int JobLookbackDays = 30;

    private static readonly string s_planColumns = """
        plan_id, collection_time, execution_count,
        CAST(avg_duration_us AS double precision), CAST(avg_cpu_time_us AS double precision), CAST(avg_rowcount AS double precision),
        last_execution_time, is_forced_plan, force_failure_count, last_force_failure_reason, plan_forcing_type, query_plan_hash
        """;

    /// <summary>
    /// The raw tier: the newest snapshot per interval (#1841) of the rows collected in the window, then the columns this read folds. The verdict is
    /// about the plan at <c>as_of</c>, so a row collected after it never answers here. The history and the grid count whole intervals instead (#13341).
    /// </summary>
    internal static readonly string RawPlanRowsSql = """
        WITH deduped AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                                         ORDER BY collection_time DESC, execution_count DESC) AS rn
            FROM query_store_stats
            WHERE server_id = $1 AND database_name = $2 AND query_id = $3
            AND collection_time > $4 AND collection_time <= $5)
        """ + "\n" + "SELECT " + s_planColumns + "\nFROM deduped WHERE rn = 1 "
        + DarlingMcpQueryStoreHistoryTools.HistoryOrder;

    /// <summary>
    /// The interval-table read's FROM and WHERE, by collection time as <see cref="RawPlanRowsSql"/>. Predicates stay on the bare columns, for
    /// <see cref="QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec"/> and partition pruning (#5807, #5523).
    /// </summary>
    private static readonly string CollectedTableFromWhere = $$"""
        FROM query_store_interval_wide
        WHERE server_id = $1 AND database_name = $2 AND query_id = $3
        AND collection_time > $4 AND collection_time <= $5
        AND first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
        AND first_execution_time <= $5 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
        """;

    /// <summary>The interval table, one row per interval identity (#5300).</summary>
    internal static readonly string TablePlanRowsSql =
        "SELECT " + s_planColumns + "\n" + CollectedTableFromWhere + " " + DarlingMcpQueryStoreHistoryTools.HistoryOrder;

    /// <summary>#13005: <see cref="TablePlanRowsSql"/> for an <c>as_of</c> before the table's applied point, so an interval
    /// collected again after <c>as_of</c> answers with its snapshot as of then, or is marked where raw no longer holds that.</summary>
    internal static readonly string TablePlanRowsAsOfSql = CollectedTableAsOfSqlFor(
        s_planColumns + ", runtime_stats_interval_id, from_after_end",
        "avg_rowcount", "force_failure_count", "last_force_failure_reason", "plan_forcing_type", "query_plan_hash");

    /// <summary>
    /// #11340: the interval-table read for an <c>as_of</c> end before the table's applied point. The table keeps an interval's newest
    /// snapshot, so a row collected after the end must not answer. <c>asof_late</c> reads each such interval at its newest raw snapshot in
    /// $4 to $5.
    /// Where raw holds none, the table row stands, marked <c>from_after_end</c>, unless raw reaches the end and also reaches back before the
    /// interval's start (#13435): then the interval is left out, as in the raw read. Same rules as
    /// <see cref="QueryStoreRegressionBaseline.AsOfLateSetSql"/>, with a raw probe per row, since one query has few late rows. The probe has a literal and a per-row floor (both
    /// less <c>AsOfProbeClockSlack</c>). The per-row one excludes raw chunks at run time. Both clocks are UTC, so the
    /// slack is far smaller than the wide gate's. <paramref name="moreColumns"/> are the snapshot columns <paramref name="selectList"/>
    /// names beyond the CTE's own.
    /// </summary>
    private static string CollectedTableAsOfSqlFor(string selectList, params string[] moreColumns)
    {
        var late = string.Concat(moreColumns.Select(c => $"\n                   CASE WHEN r.found THEN r.{c} ELSE w.{c} END AS {c},"));
        var probe = string.Concat(moreColumns.Select(c => $", s.{c}"));
        var more = string.Concat(moreColumns.Select(c => $", {c}"));
        return $$"""
        WITH asof_late AS MATERIALIZED (
            SELECT w.plan_id,
                   CASE WHEN r.found THEN r.collection_time ELSE w.collection_time END AS collection_time,
                   CASE WHEN r.found THEN r.execution_count ELSE w.execution_count END AS execution_count,
                   CASE WHEN r.found THEN r.avg_duration_us ELSE w.avg_duration_us END AS avg_duration_us,
                   CASE WHEN r.found THEN r.avg_cpu_time_us ELSE w.avg_cpu_time_us END AS avg_cpu_time_us,
                   w.first_execution_time,
                   CASE WHEN r.found THEN r.last_execution_time ELSE w.last_execution_time END AS last_execution_time,
                   CASE WHEN r.found THEN r.is_forced_plan ELSE w.is_forced_plan END AS is_forced_plan,{{late}}
                   w.runtime_stats_interval_id, w.execution_type_desc, w.replica_role,
                   NOT COALESCE(r.found, FALSE) AS from_after_end
            FROM query_store_interval_wide AS w
            CROSS JOIN (
                SELECT EXISTS (
                    SELECT 1
                    FROM query_store_stats AS h
                    WHERE h.server_id = $1
                    AND   h.collection_time <= $5
                    AND   h.collection_time > $5 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
                ) AS covers,
                {{QueryStoreIntervalWide.AsOfRawFloorSql("query_store_stats", "$1", "$5")}} AS raw_floor
            ) AS c
            LEFT JOIN LATERAL (
                SELECT TRUE AS found, s.collection_time, s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.last_execution_time, s.is_forced_plan{{probe}}
                FROM query_store_stats AS s
                WHERE s.server_id = w.server_id
                AND   s.database_name = w.database_name
                AND   s.query_id = w.query_id
                AND   s.plan_id = w.plan_id
                AND   s.runtime_stats_interval_id IS NOT DISTINCT FROM w.runtime_stats_interval_id
                AND   s.first_execution_time IS NOT DISTINCT FROM w.first_execution_time
                AND   s.execution_type_desc IS NOT DISTINCT FROM w.execution_type_desc
                AND   s.replica_role IS NOT DISTINCT FROM w.replica_role
                AND   s.collection_time > $4
                AND   s.collection_time >= $5 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}} - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   s.collection_time >= w.first_execution_time - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
                AND   s.collection_time <= $5
                ORDER BY s.collection_time DESC, s.execution_count DESC
                LIMIT 1
            ) AS r ON TRUE
            WHERE w.server_id = $1 AND w.database_name = $2 AND w.query_id = $3
            AND   w.collection_time > $5
            AND   w.first_execution_time >= $5 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
            AND   w.first_execution_time <= $5 + {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}
            AND   (r.found OR (w.first_execution_time <= $5
                               AND NOT (c.covers AND COALESCE(c.raw_floor <= w.first_execution_time - {{QueryStoreIntervalWide.AsOfProbeClockSlackSql}}, FALSE))))
        )
        SELECT {{selectList}}
        FROM (
            SELECT plan_id, collection_time, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time,
                   is_forced_plan, runtime_stats_interval_id, execution_type_desc, replica_role{{more}}, FALSE AS from_after_end
        """ + "\n" + CollectedTableFromWhere + $$"""

            UNION ALL
            SELECT plan_id, collection_time, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time,
                   is_forced_plan, runtime_stats_interval_id, execution_type_desc, replica_role{{more}}, from_after_end
            FROM asof_late
        ) AS served
        """ + " " + DarlingMcpQueryStoreHistoryTools.HistoryOrder;
    }

    /// <summary>$1 server, $2 database, $3 query, $4 window start, $5 window end, $6 the query's newest execution (<see cref="QueryStoreTextStore.TextFor"/>). The statement text, the text dimension first and the newest inline text second, as the grid resolves it.</summary>
    internal static readonly string QueryTextSql = $"""
        SELECT COALESCE(
            (SELECT {QueryStoreTextStore.TextFor("x", "$6")} FROM query_store_text AS x WHERE x.server_id = $1 AND x.database_name = $2 AND x.query_id = $3),
            (SELECT s.query_text FROM query_store_stats AS s
              WHERE s.server_id = $1 AND s.database_name = $2 AND s.query_id = $3
              AND s.collection_time > $4 AND s.collection_time <= $5 AND s.query_text IS NOT NULL
              ORDER BY s.collection_time DESC, s.collection_id DESC LIMIT 1))
        """;

    /// <summary>$1 server, $2 database, $3 as_of. The newest health row for the database at or before as_of.</summary>
    internal const string HealthSql = """
        SELECT actual_state, desired_state, readonly_reason, capture_time
        FROM v_query_store_health
        WHERE server_id = $1 AND database_name = $2 AND capture_time <= $3
        ORDER BY capture_time DESC
        LIMIT 1
        """;

    /// <summary>$1 server, $2 database, $3 as_of. Every index the database's newest capture at or before as_of lists, by table.</summary>
    internal const string IndexCaptureSql = """
        SELECT schema_name, table_name, index_name, collection_time
        FROM v_index_object_stats
        WHERE server_id = $1 AND database_name = $2
        AND collection_time = (SELECT MAX(collection_time) FROM v_index_object_stats WHERE server_id = $1 AND database_name = $2 AND collection_time <= $3)
        """;

    /// <summary>$1 server, $2 window floor, $3 as_of. Job and step names that mention forcing, as a word.</summary>
    internal const string JobNamesSql = """
        SELECT DISTINCT job_name, step_name
        FROM job_history
        WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
        AND (job_name ~* '\mforc(e|es|ed|ing)\M' OR step_name ~* '\mforc(e|es|ed|ing)\M')
        ORDER BY job_name, step_name
        LIMIT 20
        """;

    internal sealed record PlanRow(
        long PlanId, DateTime CollectionTime, long Executions, double? DurationUs, double? CpuUs, double? Rows,
        DateTime? LastExecution, bool IsForced, long? FailureCount, string? FailureReason, string? ForcingType, string? QueryPlanHash = null,
        long? IntervalId = null, bool FromAfterEnd = false);

    internal sealed record PlanFold(
        long PlanId, long Executions, double? CpuPerExecMs, double? DurationPerExecMs, double? AvgRows, DateTime? LastExecution,
        bool IsForced, long? FailureCount, string? FailureReason, string? ForcingType, IReadOnlyList<PlanHashFold>? Hashes = null, PlanRow? AsOfEnd = null, bool NewestIsAfterEnd = false)
    {
        /// <summary>The plan_id was collected under two or more different <c>query_plan_hash</c> values (a row with no hash is not one): Query Store reuses an id after its ids restart.</summary>
        internal bool CarriesTwoHashes => Hashes is { } hashes && hashes.Count(hash => hash.QueryPlanHash is not null) >= 2;
    }

    /// <summary>One collected <c>query_plan_hash</c> of a plan_id, folded on its own rows (null when the rows carry none), so two plans that shared an id are not blended.</summary>
    internal sealed record PlanHashFold(
        string? QueryPlanHash, long Executions, double? CpuPerExecMs, double? DurationPerExecMs, double? AvgRows, DateTime? LastExecution);

    /// <summary>One fact that fired: a blocker (a force that cannot work) or a warning (everything else). Same shape, two lists.</summary>
    internal sealed record Finding(string Code, string Sentence, object? Evidence);

    internal sealed record Unknown(string Check, string Reason);

    private static async Task<List<PlanRow>> ReadPlanRowsAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var rows = new List<PlanRow>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PlanRow(
                reader.GetInt64(0), reader.GetDateTime(1), reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3), reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDouble(5), reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                !reader.IsDBNull(7) && reader.GetBoolean(7), reader.IsDBNull(8) ? null : reader.GetInt64(8),
                reader.IsDBNull(9) ? null : reader.GetString(9), reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetString(11),
                reader.FieldCount > 13 && !reader.IsDBNull(12) ? reader.GetInt64(12) : null,
                reader.FieldCount > 13 && !reader.IsDBNull(13) && reader.GetBoolean(13)));
        }

        return rows;
    }

    /// <summary>
    /// One line per plan, execution-weighted as <see cref="DarlingMcpQueryStoreHistoryTools.FoldPlans"/> folds a plan. Rows per call is null when any snapshot
    /// lacks <c>avg_rowcount</c>, so a missing count never reads as a small one (#5631). Forcing facts come from the newest snapshot, the failure count is the
    /// largest seen. <c>AsOfEnd</c> is the newest snapshot collected at or before the window's end, null when none is kept (#13009). Each plan carries one fold per <c>query_plan_hash</c> (<see cref="FoldHashes"/>), so a reused plan_id shows both.
    /// </summary>
    internal static List<PlanFold> Fold(IEnumerable<PlanRow> rows) =>
        rows.GroupBy(r => r.PlanId).OrderBy(g => g.Key).Select(g =>
        {
            var members = g.ToList();
            var execs = members.Sum(r => r.Executions);
            var newest = members.OrderByDescending(r => r.CollectionTime).First();
            return new PlanFold(
                g.Key, execs,
                WeightedMs(members, r => r.CpuUs),
                WeightedMs(members, r => r.DurationUs),
                execs > 0 && members.All(r => r.Rows is not null) ? members.Sum(r => r.Executions * r.Rows!.Value) / execs : null,
                members.Max(r => r.LastExecution), newest.IsForced, members.Max(r => r.FailureCount),
                members.OrderByDescending(r => r.CollectionTime).Select(r => r.FailureReason).FirstOrDefault(s => !string.IsNullOrEmpty(s)),
                newest.ForcingType,
                FoldHashes(members),
                members.Where(r => !r.FromAfterEnd).MaxBy(r => r.CollectionTime),
                newest.FromAfterEnd);
        }).ToList();

    /// <summary>
    /// The rows of one plan_id folded per <c>query_plan_hash</c> (the <c>0x</c> text, case ignored), the hash whose rows ran last first and a hash with the same last run
    /// in text order. Rows that carry no hash are one fold with a null hash. The figures are <see cref="Fold"/>'s own, over that hash's rows only.
    /// </summary>
    internal static List<PlanHashFold> FoldHashes(List<PlanRow> members) =>
        members.GroupBy(r => r.QueryPlanHash is null ? "" : r.QueryPlanHash.ToUpperInvariant(), StringComparer.Ordinal)
            .Select(h =>
            {
                var rows = h.ToList();
                var execs = rows.Sum(r => r.Executions);
                return new PlanHashFold(
                    rows[0].QueryPlanHash, execs, WeightedMs(rows, r => r.CpuUs), WeightedMs(rows, r => r.DurationUs),
                    execs > 0 && rows.All(r => r.Rows is not null) ? rows.Sum(r => r.Executions * r.Rows!.Value) / execs : null,
                    rows.Max(r => r.LastExecution));
            })
            .OrderByDescending(h => h.LastExecution ?? DateTime.MinValue).ThenBy(h => h.QueryPlanHash ?? "", StringComparer.Ordinal)
            .ToList();

    /// <summary>
    /// The execution-weighted mean of a per-execution microsecond column, in milliseconds. An interval with no value is left out of
    /// both the sum and the weight: a stored null is not a measured zero. Null when no interval has a value (or no execution ran).
    /// </summary>
    private static double? WeightedMs(List<PlanRow> members, Func<PlanRow, double?> column)
    {
        var withValue = members.Where(r => column(r) is not null).ToList();
        var execs = withValue.Sum(r => r.Executions);
        return execs > 0 ? withValue.Sum(r => r.Executions * column(r)!.Value) / execs / 1000.0 : null;
    }

    /// <summary>The larger of two rows-per-call averages over the smaller, or null when the smaller is not above zero (no ratio exists). A fact, with no threshold.</summary>
    internal static double? RowsRatio(double a, double b)
    {
        var (low, high) = a <= b ? (a, b) : (b, a);
        return low > 0 ? high / low : null;
    }

    /// <summary>What a stored plan says about the checks that read it. Null members mean the plan could not be read.</summary>
    internal sealed record PlanFacts(IReadOnlyList<string> TempTables, bool IsPspVariant, string? PspBasis, IReadOnlyList<(string Schema, string Table, string Index)> Indexes);

    /// <summary>Reads the three plan checks from one plan's XML. Null for a missing, withheld or unparseable plan.</summary>
    internal static PlanFacts? ReadPlanFacts(string? planXml, string database)
    {
        if (string.IsNullOrWhiteSpace(planXml) || SensitiveStatements.IsWithheldPlan(planXml)) return null;
        try
        {
            var doc = XDocument.Parse(planXml, LoadOptions.None);
            var temps = new SortedSet<string>(StringComparer.Ordinal);
            var indexes = new List<(string, string, string)>();
            foreach (var o in doc.Descendants().Where(e => e.Name.LocalName == "Object"))
            {
                var table = o.Attribute("Table")?.Value;
                if (string.IsNullOrEmpty(table)) continue;
                if (table.StartsWith("[#", StringComparison.Ordinal)) { temps.Add(table); continue; }
                if (table.StartsWith("[@", StringComparison.Ordinal)) continue;
                var index = o.Attribute("Index")?.Value;
                var db = o.Attribute("Database")?.Value;
                if (string.IsNullOrEmpty(index) || (db is not null && !string.Equals(Unbracket(db), database, StringComparison.OrdinalIgnoreCase))) continue;
                indexes.Add((Unbracket(o.Attribute("Schema")?.Value), Unbracket(table), Unbracket(index)));
            }

            var parsed = ShowPlanParser.Parse(planXml);
            var statements = PlanStatements.EnumerateAll(parsed).ToList();
            var variant = statements.FirstOrDefault(s => s.QueryVariantID > 0);
            var basis = variant is not null ? $"QueryVariantID {variant.QueryVariantID}" : statements.Any(s => s.Dispatcher is not null) ? "Dispatcher element" : null;
            return new PlanFacts(temps.ToList(), basis is not null, basis, indexes.Distinct().ToList());
        }
        catch (Exception ex) when (ex is System.Xml.XmlException or InvalidOperationException)
        {
            return null;
        }
    }

    private static string Unbracket(string? name) => (name ?? "").Trim().TrimStart('[').TrimEnd(']');

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_plan_force_precheck"), Description(
        "Reads one Query Store plan before anyone forces it. This read blocks only a force that cannot work: verdict blocked when the store holds no Query Store row of the plan (plan_not_found) or it is already the query's forced plan (plan_already_forced), not_in_window when the plan has rows only outside the window (nothing was checked), else not_blocked, which never means the force is safe or will help. " +
        "Everything else that fired is a warning, never a block: the agent's own instructions decide what to do with it. Each warning carries a stable code, one sentence and the evidence. <<GUIDE>> " +
        "A not_in_window answer names the call that can check the plan, in hours_back_needed or as_of_needed; both are null when no window reaches the plan's stored rows, and its sentence then says when the plan was last collected. shown holds what a person reads first; unknown lists checks the store could not answer, which are neither blockers nor warnings. Store-only and read-only. " +
        "Warning codes: the force gate's own findings by name (parameter_sensitivity_cofired, secondary_replica_evidence, apc_owns_it, already_forced (another plan of the query is forced; forcing this one replaces it), forcing_failed_on_this_plan, apc_withdrew_it, apc_resolved_differently, " +
        "state_unavailable, apc_enabled_for_database, apc_names_this_plan_as_regressed, apc_enablement_unknown), recompile_hint (OPTION RECOMPILE), temp_table (the plan names a #temp table; a @table variable does not count), query_store_read_only (newest health row not READ_WRITE) and psp_variant (either plan is a Parameter Sensitive Plan variant). " +
        "plan_id_two_hashes is a warning too: Darling collected that plan_id under two different plans (Query Store reuses an id after its ids restart), each plan is shown on its own under query_plan_hashes, and force_query_store_plan then needs expected_plan_hash. " +
        "Shown as facts with no threshold: each plan's executions, the minutes from the query's newest last_execution_time to as_of, and both plans' average rows per call with their ratio. " +
        "compare_plan_id defaults to the query's plan with the newest last_execution_time; when that is plan_id itself the plan-to-plan facts go to unknown. " +
        "Different compiled parameter values are shown (compiled_values, masked or withheld by mcp.dataDetail) with PlanInputComparison's judgement and are never a warning. " +
        "Indexes the plan names that are not in the table's newest index_object_stats capture are 'not in the latest capture': the capture may not list every index. Agent jobs whose job or step name mentions forcing are a name match only; the store holds no job step command.")]
    public static async Task<string> GetPlanForcePrecheck(
        NpgsqlDataSource postgres,
        [Description("The database_name from get_query_store_top.")] string database_name,
        [Description("The query_id from get_query_store_top.")] long query_id,
        [Description("The plan_id someone wants to force.")] long plan_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Plan to compare it with. Default: the query's plan with the newest last_execution_time.")] long? compare_plan_id = null,
        [Description("Hours of history ending at as_of (default 24).")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var (rows, tablePlan) = await ReadWindowAsync(postgres, resolved.ServerId, database_name, query_id, start, windowEnd, cancellationToken);
            var effectiveStart = tablePlan?.ReadStart ?? start;

            /* #7010: where the window's coverage starts, as get_query_store_query_history says it: the interval table's own plan when it served the
               read (the raw floor describes a tier that did not answer), else the raw tier's floor. An unmet engine answer below stays bare, so a
               collector that never ran here is not read as a window past the data. A failed probe costs the notice, never the answer. */
            McpWindowNotice notice;
            string? forcedAfterEndNote = null;
            if (tablePlan is { } servedPlan)
            {
                var tableTruncated = RawWindowFloor.IsTruncated(effectiveStart, start);
                notice = new McpWindowNotice(
                    McpHelpers.FormatEffectiveStart(effectiveStart), tableTruncated,
                    tableTruncated ? DarlingMcpDataTools.QueryStoreTableNote(effectiveStart, servedPlan.StartBound) : null);
                var afterEnd = rows.Where(r => r.FromAfterEnd).Select(r => r.IntervalId).Distinct().Count();
                if (afterEnd > 0)
                {
                    /* Fold takes a plan's forced state from its newest row, which is the later snapshot here. */
                    forcedAfterEndNote = " Whether a plan in " + (afterEnd == 1 ? "that interval" : "those intervals") + " is forced is also as of the later snapshot.";
                    var afterEndNote = DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(afterEnd) + forcedAfterEndNote;
                    notice = notice with { TruncationNote = notice.TruncationNote is null ? afterEndNote : notice.TruncationNote + " " + afterEndNote };
                }
            }
            else
            {
                notice = await DarlingMcpWindowNotice.ReadAsync(
                    () => DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken),
                    start, windowEnd, "query_store_stats", emptyAnswer: rows.Count == 0, logger: logger, cancellationToken: cancellationToken);
            }

            if (rows.Count == 0)
                return await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                    ?? await PlanNotInWindowAsync(postgres, resolved.ServerId, resolved.DisplayName, database_name, query_id, plan_id, compare_plan_id, hours_back, windowEnd, notice, new List<PlanFold>(), cancellationToken);

            var plans = Fold(rows);
            var candidate = plans.FirstOrDefault(p => p.PlanId == plan_id);
            if (candidate is null)
                return await PlanNotInWindowAsync(postgres, resolved.ServerId, resolved.DisplayName, database_name, query_id, plan_id, compare_plan_id, hours_back, windowEnd, notice, plans, cancellationToken);

            PlanFold? compare;
            if (compare_plan_id is long wanted)
            {
                compare = plans.FirstOrDefault(p => p.PlanId == wanted);
                if (compare is null)
                    return McpHelpers.WatchedStatus(DarlingMcpWindowNotice.FinishEmpty(
                        McpHelpers.Status("empty", $"compare_plan_id {wanted} has no Query Store history for query_id {query_id} in the window searched.", notice.AsHints()), notice));
            }
            else
            {
                var newest = plans.OrderByDescending(p => p.LastExecution ?? DateTime.MinValue).ThenByDescending(p => p.PlanId).First();
                compare = newest.PlanId == plan_id ? null : newest;
            }

            var queryLastExecution = plans.Max(p => p.LastExecution);
            var blockers = new List<Finding>();
            var warnings = new List<Finding>();
            var unknown = new List<Unknown>();
            var shown = new Dictionary<string, object?>();

            /* 1. The existing gate: its findings are warnings; the one that says this very plan is forced is the blocker below. */
            var (gateState, compareState) = await AddGateWarningsAsync(postgres, resolved.ServerId, database_name, query_id, candidate, compare, windowEnd, string.IsNullOrWhiteSpace(as_of) ? null : windowEnd, logger, warnings, unknown, cancellationToken);
            /* #13009: a row collected after as_of that differs from the newest one before it leaves open which of the two was true at as_of. */
            var laterRowDiffers = candidate.NewestIsAfterEnd && candidate.AsOfEnd?.IsForced != candidate.IsForced;
            var selfForcedByGate = gateState?.PlanIsForced;
            /* #13012: the capture lists every forced plan, run or not, so the plan's own rows do not overrule it. */
            var fromCapture = gateState?.ForcedPlansCapturedAtUtc is not null && selfForcedByGate is not null;
            if (fromCapture && forcedAfterEndNote is not null)
                notice = notice with { TruncationNote = notice.TruncationNote!.Replace(forcedAfterEndNote, "", StringComparison.Ordinal) };
            if (selfForcedByGate == true || (!fromCapture && candidate.AsOfEnd?.IsForced == true && !laterRowDiffers))
                blockers.Add(new Finding(BlockerPlanAlreadyForced,
                    $"Plan {plan_id} is already the forced plan of query {query_id}, so a force would change nothing.",
                    new { plan_id, is_forced_plan = true, plan_forcing_type = selfForcedByGate == true ? gateState!.PlanForcingType : candidate.AsOfEnd?.ForcingType }));
            else if (selfForcedByGate is null && laterRowDiffers)
                unknown.Add(new Unknown(BlockerPlanAlreadyForced,
                    $"the newest row of plan {plan_id} was collected after as_of and says is_forced_plan = {(candidate.IsForced ? "true" : "false")}. No snapshot of that interval as of then is held, so whether the plan was already forced at as_of is not known"));

            candidate = WithCapturedForce(candidate, gateState);
            compare = compare is null ? null : WithCapturedForce(compare, compareState);

            /* 1b. plan_id_two_hashes: the store collected the plan_id under two different plans, so the per-plan figures below blend them and a force pins only the one the server has now. */
            foreach (var twoHashes in compare is null ? new[] { candidate } : new[] { candidate, compare })
            {
                if (twoHashes.CarriesTwoHashes)
                    warnings.Add(PlanIdTwoHashesFinding(twoHashes));
            }

            /* 2. recompile_hint. */
            string? text;
            await using (var textCommand = postgres.CreateCommand(QueryTextSql))
            {
                textCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                textCommand.Parameters.AddWithValue(resolved.ServerId);
                textCommand.Parameters.AddWithValue(database_name);
                textCommand.Parameters.AddWithValue(query_id);
                textCommand.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
                textCommand.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
                textCommand.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp,
                    candidate.LastExecution is { } lastExecution ? (object)DateTime.SpecifyKind(lastExecution, DateTimeKind.Unspecified) : DBNull.Value);
                text = await textCommand.ExecuteScalarAsync(cancellationToken) as string;
            }

            if (string.IsNullOrWhiteSpace(text) || text == QueryStoreTextStore.TextNotKept || WithheldStatementMarker.IsMarker(text))
                unknown.Add(new Unknown(CodeRecompileHint, "the statement text is not stored for this query, is withheld by the statement filter, or was not kept because Query Store gave this query id to another statement"));
            else if (PlanInputComparison.HasRecompileHint(text))
                warnings.Add(new Finding(CodeRecompileHint, "The statement has OPTION (RECOMPILE), so every call gets its own plan and a forced plan is not what runs.", new { has_recompile_hint = true }));

            /* Executions, the time since the query last ran and rows per call are shown as facts, with no threshold. */
            var rowsPerCall = new Dictionary<string, object?>
            {
                ["candidate_plan_id"] = candidate.PlanId,
                ["candidate_avg_rows"] = candidate.AvgRows,
                ["compare_plan_id"] = compare?.PlanId,
                ["compare_avg_rows"] = compare?.AvgRows,
                ["larger_over_smaller"] = candidate.AvgRows is { } cr && compare?.AvgRows is { } kr ? RowsRatio(cr, kr) : null,
            };
            if (compare is null)
                unknown.Add(new Unknown(CheckRowsPerCall, compare_plan_id is null ? "plan_id is itself the query's newest plan and no compare_plan_id was given, so there is no second plan to compare" : "no second plan"));
            else if (candidate.AvgRows is null || compare.AvgRows is null)
                unknown.Add(new Unknown(CheckRowsPerCall, "a stored interval of one of the two plans has no avg_rowcount, so rows per call is not known"));
            else if (rowsPerCall["larger_over_smaller"] is null)
                unknown.Add(new Unknown(CheckRowsPerCall, "one plan averages 0 rows per call, so no ratio exists"));

            foreach (var plan in compare is null ? new[] { candidate } : new[] { candidate, compare })
            {
                if (plan.CpuPerExecMs is null)
                    unknown.Add(new Unknown(CheckCpuPerExecution, $"plan {plan.PlanId} has no avg_cpu_time_us in any stored interval, so its CPU per execution is not known"));
                if (plan.DurationPerExecMs is null)
                    unknown.Add(new Unknown(CheckDurationPerExecution, $"plan {plan.PlanId} has no avg_duration_us in any stored interval, so its duration per execution is not known"));
            }

            /* 3, 7, the compiled values and the indexes: the two stored plans. */
            var candidateXml = await ReadPlanXmlAsync(postgres, resolved.ServerId, database_name, query_id, plan_id, cancellationToken);
            var compareXml = compare is null ? null : await ReadPlanXmlAsync(postgres, resolved.ServerId, database_name, query_id, compare.PlanId, cancellationToken);
            var candidateFacts = ReadPlanFacts(candidateXml, database_name);
            var compareFacts = compare is null ? null : ReadPlanFacts(compareXml, database_name);

            if (candidateFacts is null)
                unknown.Add(new Unknown(CodeTempTable, "the candidate plan's XML is not stored, is withheld by the statement filter, or cannot be read"));
            else if (candidateFacts.TempTables.Count > 0)
                warnings.Add(new Finding(CodeTempTable,
                    "The plan reads or writes a temporary table; a force on such a statement failed when replayed.", new { tables = candidateFacts.TempTables }));

            var pspSides = new List<object>();
            if (candidateFacts?.IsPspVariant == true) pspSides.Add(new { plan_id, basis = candidateFacts.PspBasis });
            if (compareFacts?.IsPspVariant == true) pspSides.Add(new { plan_id = compare!.PlanId, basis = compareFacts.PspBasis });
            if (pspSides.Count > 0)
            {
                warnings.Add(new Finding(CodePspVariant,
                    "A plan is a Parameter Sensitive Plan variant; a force on a variant got 0 executions because the parent statement moved to another query and plan.", new { variants = pspSides }));
                unknown.Add(new Unknown(CodePspVariant + "_siblings", "the parent query and the sibling variants cannot be named: the store keeps no parent_query_id for a variant"));
            }
            else if (candidateFacts is null || (compare is not null && compareFacts is null))
                unknown.Add(new Unknown(CodePspVariant, "a plan's XML is not stored, is withheld or cannot be read, so whether it is a Parameter Sensitive Plan variant is not known"));

            /* 4. query_store_read_only. */
            await AddReadOnlyAsync(postgres, resolved.ServerId, database_name, windowEnd, warnings, unknown, cancellationToken);

            /* Shown. */
            shown["query_last_execution_time"] = FormatTime(queryLastExecution);
            /* #13005: null when the last run is after as_of, which a snapshot collected after as_of can report. */
            shown["minutes_since_query_last_execution"] = queryLastExecution is { } lastRun && lastRun <= windowEnd ? Math.Round((windowEnd - lastRun).TotalMinutes, 1) : null;
            shown["rows_per_call"] = rowsPerCall;
            var shownPlans = new List<object> { ShownPlan("candidate", candidate, candidateXml) };
            if (compare is not null) shownPlans.Add(ShownPlan("compare", compare, compareXml));
            shown["plans"] = shownPlans;
            if (compare is not null)
                shown["compiled_value_judgement"] = candidateXml is null || compareXml is null ? null : PlanInputComparison.JudgePlans(compareXml, candidateXml).ToString();
            shown["indexes_not_in_latest_capture"] = await MissingIndexesAsync(postgres, resolved.ServerId, database_name, windowEnd, candidateFacts, unknown, cancellationToken);
            shown["job_name_matches"] = await JobNameMatchesAsync(postgres, resolved.ServerId, windowEnd, cancellationToken);

            /* #8572: the per-plan averages are stored doubles (0.06421052631578948 ms); the reply is rounded as a whole. */
            /* A dictionary, not an anonymous object: "shown" is this read's own section, not a page cut (the cut-key census reads a `shown =` member as one). */
            return DarlingMcpWindowNotice.Finish(McpHelpers.RoundFloatNoise(JsonSerializer.Serialize(new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["database_name"] = database_name,
                ["query_id"] = query_id,
                ["plan_id"] = plan_id,
                ["compare_plan_id"] = compare?.PlanId,
                ["as_of"] = FormatTime(windowEnd),
                ["hours_back"] = hours_back,
                ["effective_start"] = notice.EffectiveStart,
                ["window_truncated"] = notice.WindowTruncated,
                ["truncation_note"] = notice.TruncationNote,
                ["verdict"] = blockers.Count > 0 ? VerdictBlocked : VerdictNotBlocked,
                ["blockers"] = blockers.Select(r => new { code = r.Code, sentence = r.Sentence, evidence = r.Evidence }),
                ["warnings"] = warnings.Select(r => new { code = r.Code, sentence = r.Sentence, evidence = r.Evidence }),
                ["shown"] = shown,
                ["unknown"] = unknown.Select(u => new { check = u.Check, reason = u.Reason }),
                ["note"] = "not_blocked means the force can be tried, not that it is safe or will help. Warnings are for the caller's own instructions to weigh."
            }, McpHelpers.JsonOptions)), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_plan_force_precheck", ex);
        }
    }

    /// <summary>
    /// $1 server, $2 database, $3 query, $4 plan, $5 as_of. Whether the interval table holds the plan at all, the last run and the
    /// newest collection at or before as_of, and the first collection after it (#13445). It keeps <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/> days.
    /// </summary>
    internal const string HeldPlanTableSql = """
        SELECT COUNT(*) > 0, MAX(last_execution_time) FILTER (WHERE collection_time <= $5),
               MAX(collection_time) FILTER (WHERE collection_time <= $5), MIN(collection_time) FILTER (WHERE collection_time > $5)
        FROM query_store_interval_wide
        WHERE server_id = $1 AND database_name = $2 AND query_id = $3 AND plan_id = $4
        """;

    /// <summary><see cref="HeldPlanTableSql"/> over the raw rows, for a store whose interval table does not hold the plan.</summary>
    internal const string HeldPlanRawSql = """
        SELECT COUNT(*) > 0, MAX(last_execution_time) FILTER (WHERE collection_time <= $5),
               MAX(collection_time) FILTER (WHERE collection_time <= $5), MIN(collection_time) FILTER (WHERE collection_time > $5)
        FROM query_store_stats
        WHERE server_id = $1 AND database_name = $2 AND query_id = $3 AND plan_id = $4
        """;

    /// <summary>The rows of one query this read serves for a window, and the interval table's plan when that table served them, else null for raw.</summary>
    private static async Task<(List<PlanRow> Rows, QueryStoreIntervalWide.WideReadPlan? Plan)> ReadWindowAsync(
        NpgsqlDataSource postgres, int serverId, string database, long queryId, DateTime start, DateTime windowEnd, CancellationToken cancellationToken)
    {
        /* #13005: raw may have dropped a window this old, so its end before the applied point does not send it to raw. */
        var table = await DarlingMcpQueryStoreHistoryTools.TryReadFromTableAsync(
            postgres, serverId, database, queryId, start, windowEnd, TablePlanRowsSql, ReadPlanRowsAsync, cancellationToken,
            QueryStoreIntervalWide.StartIsOlderThanRaw(start) ? TablePlanRowsAsOfSql : null);
        if (table is { } served) return (served.Rows, served.Plan);

        await using var command = postgres.CreateCommand(RawPlanRowsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var rows = await ReadPlanRowsAsync(reader, cancellationToken);
        ReadScope.NoteSource(ReadScope.SourceRaw);
        return (rows, null);
    }

    /// <summary>What <see cref="HeldPlanTableSql"/> or <see cref="HeldPlanRawSql"/> says of a plan. Null when that tier holds no row of it.</summary>
    private sealed record HeldPlan(DateTime? LastRun, DateTime? CollectedBefore, DateTime? CollectedAfter);

    private static async Task<HeldPlan?> ReadHeldPlanAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string database, long queryId, long planId, DateTime asOf, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(planId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(asOf, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return reader.GetBoolean(0)
            ? new HeldPlan(reader.IsDBNull(1) ? null : reader.GetDateTime(1), reader.IsDBNull(2) ? null : reader.GetDateTime(2), reader.IsDBNull(3) ? null : reader.GetDateTime(3))
            : null;
    }

    /// <summary>The answer for a plan with no row in the window: blocked when the store holds none at all, else not_in_window (#13445). It names a
    /// call only when <see cref="ReadWindowAsync"/> serves the plan for that call's window, because the store also holds rows that no window serves.</summary>
    private static async Task<string> PlanNotInWindowAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string database, long queryId, long planId, long? comparePlanId, int hoursBack, DateTime windowEnd,
        McpWindowNotice notice, List<PlanFold> plans, CancellationToken cancellationToken)
    {
        async Task<bool> ServesAsync(int hours, DateTime end)
        {
            /* The answer's source stays the one of the window asked for. */
            ReadScope.CaptureSources();
            if (McpHelpers.ParseWindowBound("as_of", McpHelpers.FormatUtcInstant(end), out _) is not null) return false;
            var (rows, _) = await ReadWindowAsync(postgres, serverId, database, queryId, end.AddHours(-hours), end, cancellationToken);
            return rows.Exists(r => r.PlanId == planId);
        }

        int? hoursNeeded = null;
        DateTime? asOfNeeded = null;
        HeldPlan? held = null;
        DateTime? newest = null;
        var onlyInRaw = false;
        foreach (var sql in new[] { HeldPlanTableSql, HeldPlanRawSql })
        {
            var tier = await ReadHeldPlanAsync(postgres, sql, serverId, database, queryId, planId, windowEnd, cancellationToken);
            if (tier is null) continue;
            onlyInRaw = held is null && sql == HeldPlanRawSql;
            held ??= tier;

            if (tier.CollectedBefore is { } before)
            {
                var hours = (int)Math.Floor((windowEnd - before).TotalHours) + 1;
                if (hours > hoursBack && hours <= McpHelpers.MaxHoursBack && await ServesAsync(hours, windowEnd))
                    hoursNeeded = hours;
                else if (await ServesAsync(hoursBack, WholeSecondAfter(before)))
                    asOfNeeded = WholeSecondAfter(before);
            }

            if (hoursNeeded is null && asOfNeeded is null && tier.CollectedAfter is { } after)
            {
                /* The first row after as_of can be out of reach where the newest one is not. */
                var last = (await ReadHeldPlanAsync(postgres, sql, serverId, database, queryId, planId, DateTime.MaxValue, cancellationToken))?.CollectedBefore ?? after;
                foreach (var at in new[] { after, last }.Distinct())
                {
                    if (!await ServesAsync(hoursBack, WholeSecondAfter(at))) continue;
                    asOfNeeded = WholeSecondAfter(at);
                    break;
                }

                if (newest is null || last > newest) newest = last;
            }
            else if (newest is null || tier.CollectedBefore > newest)
            {
                newest = tier.CollectedBefore;
            }

            if (hoursNeeded is not null || asOfNeeded is not null)
            {
                held = tier;
                break;
            }
        }

        if (held is null)
            return PlanNotFound(serverName, database, queryId, planId, comparePlanId, hoursBack, windowEnd, notice, plans);

        var lastRun = held.LastRun;
        var ran = lastRun is null ? "and its first row was collected after as_of. " : $"and it last ran at {FormatTime(lastRun)}. ";
        string advice;
        if (hoursNeeded is not null)
            advice = ran + $"Ask again with hours_back {hoursNeeded} to check it.";
        else if (asOfNeeded is not null)
            advice = ran + $"Ask again with as_of {FormatTime(asOfNeeded)} to check it.";
        else if (onlyInRaw)
            advice = $"and it was last collected at {FormatTime(newest)}. That row is in the raw rows and not in the interval table such a window is read from, so it cannot be checked now.";
        else
            advice = $"and it was last collected at {FormatTime(newest)}. The store still holds that row, but no window this read accepts reaches it, so it cannot be checked now.";

        var sentence = $"plan_id {planId} of query_id {queryId} in database '{database}' has no Query Store row in the {hoursBack}-hour window searched, " + advice;
        return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["database_name"] = database,
            ["query_id"] = queryId,
            ["plan_id"] = planId,
            ["compare_plan_id"] = comparePlanId,
            ["as_of"] = FormatTime(windowEnd),
            ["hours_back"] = hoursBack,
            ["effective_start"] = notice.EffectiveStart,
            ["window_truncated"] = notice.WindowTruncated,
            ["truncation_note"] = notice.TruncationNote,
            ["verdict"] = VerdictNotInWindow,
            ["last_execution_time"] = FormatTime(lastRun),
            ["hours_back_needed"] = hoursNeeded,
            ["as_of_needed"] = FormatTime(asOfNeeded),
            ["blockers"] = Array.Empty<object>(),
            ["warnings"] = Array.Empty<object>(),
            ["shown"] = new Dictionary<string, object?>(),
            ["unknown"] = new[] { new { check = VerdictNotInWindow, reason = sentence } },
            ["note"] = "not_in_window means that no check was run. It does not mean that the force cannot work, or that it is safe.",
        }, McpHelpers.JsonOptions), notice);
    }

    private static DateTime WholeSecondAfter(DateTime at) => new DateTime(at.Ticks - at.Ticks % TimeSpan.TicksPerSecond, at.Kind).AddSeconds(1);

    /// <summary>The blocked answer for a plan the store holds no Query Store row of: nothing else is read, because there is nothing to force.</summary>
    private static string PlanNotFound(
        string serverName, string database, long queryId, long planId, long? comparePlanId, int hoursBack, DateTime windowEnd, McpWindowNotice notice, List<PlanFold> plans) =>
        DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["database_name"] = database,
            ["query_id"] = queryId,
            ["plan_id"] = planId,
            ["compare_plan_id"] = comparePlanId,
            ["as_of"] = FormatTime(windowEnd),
            ["hours_back"] = hoursBack,
            ["effective_start"] = notice.EffectiveStart,
            ["window_truncated"] = notice.WindowTruncated,
            ["truncation_note"] = notice.TruncationNote,
            ["verdict"] = VerdictBlocked,
            ["blockers"] = new[]
            {
                new
                {
                    code = BlockerPlanNotFound,
                    sentence = $"The store holds no Query Store row of plan_id {planId} for query_id {queryId} in database '{database}', in the {hoursBack}-hour window searched or outside it, so Darling has no plan to force. It keeps those rows for about {QueryStoreIntervalPartitions.WideHorizonDays} days after a plan was last collected.",
                    evidence = (object)new { plans_in_window = plans.Count, plan_ids_in_window = plans.Select(p => p.PlanId).Take(MaxListed).ToList() },
                },
            },
            ["warnings"] = Array.Empty<object>(),
            ["shown"] = new Dictionary<string, object?>(),
            ["unknown"] = Array.Empty<object>(),
            ["note"] = "blocked means that Darling cannot force this plan. The other checks were not run. not_blocked would not mean the force is safe or will help.",
        }, McpHelpers.JsonOptions), notice);

    private static string? FormatTime(DateTime? t) => McpHelpers.FormatUtcInstant(t);

    /// <summary>The per-hash folds of a plan as the read shows them: each collected <c>query_plan_hash</c> with its own executions, cost, rows and last run.</summary>
    private static List<object> ShownHashes(PlanFold p) =>
        (p.Hashes ?? []).Select(h => (object)new
        {
            query_plan_hash = h.QueryPlanHash,
            executions = h.Executions,
            cpu_per_execution_ms = h.CpuPerExecMs,
            duration_per_execution_ms = h.DurationPerExecMs,
            avg_rows = h.AvgRows,
            last_execution_time = FormatTime(h.LastExecution),
        }).ToList();

    /// <summary>The warning for a plan_id the store collected under two or more different plans, with each plan's own figures.</summary>
    internal static Finding PlanIdTwoHashesFinding(PlanFold p)
    {
        var hashes = (p.Hashes ?? []).Where(h => h.QueryPlanHash is not null).Select(h => h.QueryPlanHash!).ToList();
        return new Finding(CodePlanIdTwoHashes,
            $"Plan {p.PlanId} was collected under {hashes.Count} different plans (query_plan_hash {string.Join(", ", hashes)}), because Query Store reuses a plan_id after its ids restart. The per-plan figures of this plan_id blend them, so read each plan under query_plan_hashes. A force pins only the plan the server has behind the plan_id now, so pass expected_plan_hash to force_query_store_plan to say which plan you mean.",
            new { plan_id = p.PlanId, query_plan_hashes = ShownHashes(p) });
    }

    private static object ShownPlan(string role, PlanFold p, string? xml)
    {
        var values = xml is null ? null : PlanInputComparison.CompiledValues(xml);
        return new
        {
            role,
            plan_id = p.PlanId,
            plan_id_carries_two_hashes = p.CarriesTwoHashes,
            query_plan_hashes = ShownHashes(p),
            executions = p.Executions,
            cpu_per_execution_ms = p.CpuPerExecMs,
            duration_per_execution_ms = p.DurationPerExecMs,
            avg_rows = p.AvgRows,
            last_execution_time = FormatTime(p.LastExecution),
            is_forced_plan = p.IsForced,
            force_failure_count = p.FailureCount,
            last_force_failure_reason = p.FailureReason,
            plan_forcing_type = p.ForcingType,
            compiled_values = values?.Select(kv => new { parameter = kv.Key, compiled_value = kv.Value }).ToList(),
        };
    }

    /// <summary>#13012: the plan's shown forced state as the verdict has it, where a forced-plan capture answers. Else the plan's newest row keeps it.</summary>
    private static PlanFold WithCapturedForce(PlanFold p, ForcePlanTargetState? state) =>
        state is { ForcedPlansCapturedAtUtc: not null, PlanIsForced: { } forced } ? p with { IsForced = forced, ForcingType = state.PlanForcingType } : p;

    private static Task<string?> ReadPlanXmlAsync(NpgsqlDataSource postgres, int serverId, string database, long queryId, long planId, CancellationToken ct) =>
        DarlingStoredPlanReader.ReadQueryStorePlanByIdAsync(postgres, serverId, database, queryId, planId, cancellationToken: ct);

    /// <summary>A test seam for the finding read: the store's own read logs and swallows its failures, so a pin on the throw path needs a read that throws. Null in the service.</summary>
    internal static Func<int, DateTime, CancellationToken, Task<List<AnalysisFinding>>>? FindingReadForTests { get; set; }

    /// <summary>
    /// $1 server_id. The registry facts the force gate's <c>enablementIsCollected</c> asks the plan_correction collector about.
    /// <c>postgres_major_version</c> is selected but not read: every SELECT of <c>sql_major_version</c> carries the engine and edition beside it
    /// (<c>EngineAwareVersionLabelTests</c>).
    /// </summary>
    internal const string TargetFactsSql = "SELECT sql_engine_edition, sql_major_version, engine_kind, postgres_major_version FROM servers WHERE server_id = $1";

    /// <summary>
    /// Does the plan_correction collector run for this server (#4770)? It builds the target the bot's <see cref="CollectorCatalog.AppliesTo(ICollectorSchemaInfo, CollectorTargetInfo)"/>
    /// uses from the registry row the connect stamped. Null when the row cannot be read, so the caller says so instead of guessing.
    /// </summary>
    private static async Task<bool?> ReadEnablementIsCollectedAsync(NpgsqlDataSource postgres, int serverId, CancellationToken ct)
    {
        try
        {
            await using var command = postgres.CreateCommand(TargetFactsSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var edition = 0;
            var major = 0;
            string? kind = null;
            if (await reader.ReadAsync(ct))
            {
                edition = reader.IsDBNull(0) ? 0 : reader.GetInt32(0);
                major = reader.IsDBNull(1) ? 0 : reader.GetInt32(1);
                kind = reader.IsDBNull(2) ? null : reader.GetString(2);
            }

            var target = new CollectorTargetInfo
            {
                Engine = MonitoredEngineKind.EngineOf(kind) ?? CollectorTargetEngine.SqlServer,
                IsAzureSqlDb = edition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition,
                IsAzureManagedInstance = edition == CollectorEngineCapability.AzureManagedInstanceEngineEdition,
                SqlMajorVersion = major,
            };
            return CollectorCatalog.AppliesTo(PlanCorrectionCollector.Instance, target);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// The gate. The target comes from the current PLAN_REGRESSION finding when there is one, with plan_id swapped in, else
    /// from store rows with finding-only fields at their defaults and the two finding-only blockers in <c>unknown</c>.
    /// <para>Each gate blocker is a warning under its own name, except <c>already_forced</c> on the candidate itself: that is
    /// <c>plan_already_forced</c>, which the caller adds. On another plan it stays a warning (an agent may replace a force). Returns the state of the candidate and
    /// of the plan it is compared with, null when it was not read.</para>
    /// </summary>
    private static async Task<(ForcePlanTargetState? Candidate, ForcePlanTargetState? Compare)> AddGateWarningsAsync(
        NpgsqlDataSource postgres, int serverId, string database, long queryId, PlanFold candidate, PlanFold? compare, DateTime windowEnd, DateTime? asOfUtc, ILogger? logger,
        List<Finding> warnings, List<Unknown> unknown, CancellationToken ct)
    {
        ForcePlanTarget? fromFinding = null;
        var findingReadFailed = false;
        try
        {
            var findings = await (FindingReadForTests?.Invoke(serverId, windowEnd, ct)
                ?? new PgFindingStore(postgres, logger).GetRecentFindingsAsync(serverId, 24, FindingOccurrences.WindowCoveringLimit, windowEnd, ct));
            fromFinding = findings
                .Where(f => string.Equals(f.RootFactKey, "PLAN_REGRESSION", StringComparison.Ordinal) && f.Remediation?.Targets is { Count: > 0 })
                .OrderByDescending(f => f.AnalysisTime)
                .SelectMany(f => f.Remediation!.Targets)
                /* #13608: the plan's own rows were found under this exact name, so another letter case is another database. */
                .FirstOrDefault(t => t.QueryId == queryId && string.Equals(t.Database, database, StringComparison.Ordinal));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The PLAN_REGRESSION finding read for get_plan_force_precheck failed for server {ServerId}.", serverId);
            findingReadFailed = true;
        }

        ForcePlanTarget target;
        if (fromFinding is not null)
        {
            target = fromFinding with { PlanId = candidate.PlanId, BestPlanHash = null };
        }
        else
        {
            target = new ForcePlanTarget(database, queryId, candidate.PlanId, BestPlanLastSeenUtc: candidate.LastExecution);
            /* One entry per check, whichever way the finding read went: a failed read is the reason, a missing finding is the other. */
            unknown.Add(new Unknown(ForcePlanBlockerNames.ParameterSensitivityCoFired, findingReadFailed
                ? "the current PLAN_REGRESSION findings could not be read, so the parameter-sensitivity signature is not known"
                : "no current PLAN_REGRESSION finding for this query, so the parameter-sensitivity signature is not known"));
            unknown.Add(new Unknown(ForcePlanBlockerNames.SecondaryReplicaEvidence, findingReadFailed
                ? "the current PLAN_REGRESSION findings could not be read, so the replica the regression was measured on is not known"
                : "no current PLAN_REGRESSION finding for this query, so the replica the regression was measured on is not known"));
        }

        var enablementIsCollected = await ReadEnablementIsCollectedAsync(postgres, serverId, ct);
        if (enablementIsCollected is null)
            unknown.Add(new Unknown(ForcePlanBotPolicy.ReasonApcEnablementUnknown, "the server's registry row could not be read, so whether the plan_correction collector runs for it is not known"));

        var carrier = new AnalysisFinding
        {
            ServerId = serverId,
            RootFactKey = "PLAN_REGRESSION",
            Remediation = new RemediationAction("PLAN_REGRESSION", "force", compare is null ? new[] { target } : new[] { target, target with { PlanId = compare.PlanId } }),
        };
        var (states, reason) = await DarlingForcePlanTargetStateReader.TryReadAsync(postgres, serverId, new[] { carrier }, McpCommandDeadlines.ReadSeconds, windowEnd, logger, asOfUtc, ct);
        ForcePlanTargetState? state = null;
        ForcePlanTargetState? compareState = null;
        states?.TryGetValue(ForcePlanTargetKey.Of(target), out state);
        if (compare is not null) states?.TryGetValue(ForcePlanTargetKey.Of(target with { PlanId = compare.PlanId }), out compareState);
        var selfForced = state?.PlanIsForced == true;
        foreach (var blocker in ForcePlanBotPolicy.Blockers(target, state, states is null ? reason : null, enablementIsCollected == true))
        {
            /* This plan is the forced one: the pre-check's own blocker says so. A different plan forced stays this warning. */
            if (selfForced && blocker.Name == ForcePlanBlockerNames.AlreadyForced) continue;
            warnings.Add(new Finding(blocker.Name, blocker.Evidence, null));
        }

        /* #13009: plan_correction is kept longer than raw query_store_stats, and an idle plan has no recent row, so the state can lack the plan's half. An empty state is state_unavailable above.
           #13012: a capture says which plans are forced, and not whether a force of an unforced plan failed. */
        if (state is { IsEmpty: false, ForceFailureCount: null } && state.PlanIsForced != true)
        {
            var noOther = state.OtherForcedPlanObservedAtUtc is null && state.PlanIsForced is null;
            unknown.Add(new Unknown(CheckForcingState,
                $"query_store_stats holds no row of this plan{(noOther ? ", and none of another forced plan of the query," : "")} for the {ForcePlanTargetState.Lookback.TotalHours:0} hours before as_of (rows that old are no longer kept, or the plan was not captured then), so a warning that {(noOther ? "another plan was forced, or that " : "")}a force of this plan failed{(noOther ? "," : "")} can be missing"));
        }

        if (state is not null && CaptureGap(state) is { } gap)
            unknown.Add(new Unknown(CheckForcedPlanCapture, gap + ". Whether this or another plan of the query is forced can be as old as each plan's last run (query_store_stats): a force added, moved or removed since then may not be seen"));

        return (state, compareState);

        static string? CaptureGap(ForcePlanTargetState s) =>
            s.ForcedPlansCaptureFailure is { } failure ? $"the newest forced-plan capture was not read ({failure})"
            : s.ForcedPlansCapturedAtUtc is not { } at ? $"query_store_forced_plans holds no capture of this database for the {ForcePlanTargetState.Lookback.TotalHours:0} hours before as_of"
            : s.ForcedPlansCaptureIsCut && !(s.PlanIsForced == true && s.PlanObservedAtUtc >= at) ? $"the newest forced-plan capture ({FormatTime(at)}) stopped at {QueryStoreForcedPlansCollector.MaxRowsPerDatabase} forced plans, so it may not list every forced plan"
            : null;
    }

    private static async Task AddReadOnlyAsync(
        NpgsqlDataSource postgres, int serverId, string database, DateTime windowEnd, List<Finding> warnings, List<Unknown> unknown, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(HealthSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct) || reader.IsDBNull(0) || string.IsNullOrWhiteSpace(reader.GetString(0)))
        {
            unknown.Add(new Unknown(CodeQueryStoreReadOnly, "no query_store_health row for this database at or before as_of, so Query Store's state is not known"));
            return;
        }

        var actual = reader.GetString(0);
        var desired = reader.IsDBNull(1) ? null : reader.GetString(1);
        var readonlyReason = reader.IsDBNull(2) ? 0 : reader.GetInt32(2);
        if (!string.Equals(actual, "READ_WRITE", StringComparison.OrdinalIgnoreCase))
            warnings.Add(new Finding(CodeQueryStoreReadOnly,
                $"Query Store is {actual} for this database, so a force is not recorded or kept.",
                new
                {
                    actual_state = actual,
                    desired_state = desired,
                    readonly_reason = readonlyReason,
                    readonly_reason_decoded = readonlyReason == 0 ? null : QueryStoreReadonlyReason.Decode(readonlyReason),
                    captured_at = FormatTime(reader.GetDateTime(3)),
                }));
    }

    private static async Task<object> MissingIndexesAsync(
        NpgsqlDataSource postgres, int serverId, string database, DateTime windowEnd, PlanFacts? facts, List<Unknown> unknown, CancellationToken ct)
    {
        if (facts is null || facts.Indexes.Count == 0) return Array.Empty<object>();
        var captured = new Dictionary<(string, string), HashSet<string>>();
        await using (var command = postgres.CreateCommand(IndexCaptureSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(database);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var key = (reader.IsDBNull(0) ? "" : reader.GetString(0), reader.IsDBNull(1) ? "" : reader.GetString(1));
                if (!captured.TryGetValue(key, out var set)) captured[key] = set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                if (!reader.IsDBNull(2)) set.Add(reader.GetString(2));
            }
        }

        if (captured.Count == 0)
        {
            unknown.Add(new Unknown("indexes_not_in_latest_capture", "no index_object_stats capture for this database at or before as_of"));
            return Array.Empty<object>();
        }

        return facts.Indexes
            .Where(i => captured.TryGetValue((i.Schema, i.Table), out var set) && !set.Contains(i.Index))
            .Select(i => new { schema = i.Schema, table = i.Table, index_name = i.Index, basis = "not in the latest index_object_stats capture; the capture may not list every index" })
            .Take(MaxListed).ToList();
    }

    private static async Task<object> JobNameMatchesAsync(NpgsqlDataSource postgres, int serverId, DateTime windowEnd, CancellationToken ct)
    {
        var matches = new List<object>();
        await using var command = postgres.CreateCommand(JobNamesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd.AddDays(-JobLookbackDays), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            matches.Add(new { job_name = reader.IsDBNull(0) ? null : reader.GetString(0), step_name = reader.IsDBNull(1) ? null : reader.GetString(1), basis = "name match only; the store holds no job step command" });
        return matches;
    }
}
