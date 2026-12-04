/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #10413: the one expansion every reader of <c>plan_correction</c> that shows or acts on recommendations reads through, in Lite
/// and in Darling, rendered from this one builder so both apps run the same text and only the relation name differs. An unchanged
/// recommendation set is stored as ONE heartbeat row per database (<c>recommendation_name</c> NULL, this run's enablement
/// columns, <c>carried_from</c> = T, the <c>collection_time</c> of the full ship it continues). The expansion rebuilds the rows the
/// table would hold had every run shipped in full: every row with <c>carried_from</c> NULL as stored, and for each heartbeat H the
/// recommendation rows stored at (H.server_id, H.database_name, T), stamped with H's <c>collection_time</c> and H's five
/// enablement columns, <c>carried_from</c> = T. A heartbeat whose full ship is gone (purged or archived away past retention)
/// comes back as itself, one enablement-only row.
///
/// <para>The SQL is portable: explicit column lists (no <c>* REPLACE</c>) and numbered parameters. A caller passes the relation
/// name it reads (Lite <c>v_plan_correction</c>, the archive union view, so a hot-only swap of that name still applies to the text
/// by plain substring, and the CTE's own name must not contain it).</para>
///
/// <para><b>The archive edge.</b> A hot-only read finds T only if its span check sees an archive row reaching back to T. T is
/// less than <see cref="CarryReach"/> before H, so a caller that plans a hot-only read of <c>plan_correction</c> widens the window
/// start by <see cref="CarryReach"/> (<see cref="WidenedWindowStart"/>): an archive holding T then keeps the view, and the lookup
/// reads the Parquet union. A reader of the view outright needs no widening.</para>
/// </summary>
public static class PlanCorrectionExpansion
{
    /// <summary>How far before a heartbeat its full ship can sit: the collector forces a full ship once one is this old.</summary>
    public static readonly TimeSpan CarryReach = PlanCorrectionFingerprintState.ForcedFullShipAge;

    /// <summary>The start of a hot-only decision's window for <c>plan_correction</c>: the read's own start, <see cref="CarryReach"/> earlier.</summary>
    public static DateTime WidenedWindowStart(DateTime windowStartUtc) => windowStartUtc - CarryReach;

    /// <summary>The five enablement columns a heartbeat carries from its own run.</summary>
    private static readonly string[] EnablementColumns =
    [
        "force_last_good_plan_desired_state",
        "force_last_good_plan_actual_state",
        "force_last_good_plan_reason",
        "create_index_actual_state",
        "drop_index_actual_state",
    ];

    /// <summary>Every column of the relation, named so the three branches of the union agree on order whatever order an
    /// older archive file stored them in. <c>query_text_digest</c> is not one: the views leave it out.</summary>
    private static readonly string[] Columns =
    [
        "collection_id", "collection_time", "server_id", "server_name", "database_name",
        .. EnablementColumns,
        "recommendation_name", "recommendation_type", "recommendation_state", "recommendation_state_reason", "recommendation_reason",
        "valid_since", "last_refresh", "score", "query_id", "query_text", "regressed_plan_id", "last_good_plan_id",
        "last_good_plan_forcing_type", "last_good_plan_is_forced", "last_good_plan_force_failure_reason",
        "regressed_plan_execution_count", "regressed_plan_cpu_time_average_ms", "regressed_plan_error_count",
        "last_good_plan_execution_count", "last_good_plan_cpu_time_average_ms", "last_good_plan_error_count",
        "estimated_gain_seconds", "is_executable_action", "is_revertable_action",
        "execute_action_initiated_by", "execute_action_initiated_time", "execute_action_start_time", "execute_action_duration_seconds",
        "revert_action_initiated_by", "revert_action_initiated_time", "revert_action_start_time", "revert_action_duration_seconds",
        "implementation_script", "carried_from",
    ];

    /// <summary>
    /// The CTE definition (<c>name AS ( ... )</c>, no leading WITH) over <paramref name="relation"/> for one server and the window
    /// <c>collection_time &gt; lowerParam</c>, and <c>&lt;= upperParam</c> when it is given. The window bounds the heartbeats and
    /// the stored rows. The full ship a heartbeat continues is found wherever it sits, before the window or in the archive.
    /// </summary>
    public static string Cte(string name, string relation, string serverParam, string lowerParam, string? upperParam = null)
    {
        string Window(string alias) => upperParam is null
            ? $"{alias}.collection_time > {lowerParam}"
            : $"{alias}.collection_time > {lowerParam} AND {alias}.collection_time <= {upperParam}";
        var plain = string.Join(", ", Columns.Select(c => "s." + c));
        var carried = string.Join(
            ",\n        ",
            Columns.Select(c => c == "collection_time" || c == "carried_from" || EnablementColumns.Contains(c)
                ? $"h.{c}"
                : $"f.{c}"));
        var heartbeat = string.Join(", ", Columns.Select(c => "h." + c));
        const string fullShip = @"f.server_id = h.server_id
      AND f.database_name = h.database_name
      AND f.collection_time = h.carried_from
      AND f.recommendation_name IS NOT NULL";

        return $@"{name} AS (
    SELECT {plain}
    FROM {relation} AS s
    WHERE s.server_id = {serverParam}
    AND   s.carried_from IS NULL
    AND   {Window("s")}
    UNION ALL
    SELECT
        {carried}
    FROM {relation} AS h
    JOIN {relation} AS f
      ON  {fullShip}
    WHERE h.server_id = {serverParam}
    AND   h.carried_from IS NOT NULL
    AND   {Window("h")}
    UNION ALL
    SELECT {heartbeat}
    FROM {relation} AS h
    WHERE h.server_id = {serverParam}
    AND   h.carried_from IS NOT NULL
    AND   {Window("h")}
    AND   NOT EXISTS (
        SELECT 1
        FROM {relation} AS f
        WHERE {fullShip}
    )
)";
    }
}
