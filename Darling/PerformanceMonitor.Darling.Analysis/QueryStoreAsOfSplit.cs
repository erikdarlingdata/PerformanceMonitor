/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #11347: the as_of split of an anchored read over an interval table (<c>query_store_interval_latest</c> or
/// <c>query_store_interval_wide</c>). The table holds only each interval's newest snapshot, so the bound
/// <c>collection_time &lt;= end</c> alone drops every interval whose newest snapshot was stored after the end, where raw
/// <c>query_store_stats</c> answers with the interval's newest snapshot at or before the end. The statement therefore
/// takes the table rows stored at or before the end as they are, and for each table row stored after the end (the late set)
/// probes raw for the interval's newest snapshot at or before the end. Where raw holds no such snapshot:
/// <list type="bullet">
/// <item><description>raw holds a snapshot of the server in the margin before the end: the interval had not been collected by the end, so it is left out, as raw leaves it out;</description></item>
/// <item><description>raw holds none there (raw has aged past the end): the table row stands when its interval began by the end, and the pass records a collection caveat (<see cref="ReachesTheEnd"/> is the test the reader repeats).</description></item>
/// </list>
/// The late set is one MATERIALIZED CTE, built once per statement. The probe is bounded below by the same margin as the
/// reach test, so a late row with no snapshot at or before the end cannot walk raw back to the window's start, and by the row's
/// own <c>first_execution_time</c>, an outer-row parameter that lets ChunkAppend leave out the chunks older than the interval.
/// A snapshot is stamped when its cycle starts, by the service's clock, and <c>first_execution_time</c> is the monitored
/// server's, so a snapshot at or before the end can belong to an interval whose first execution is after it. The late set
/// therefore takes the rows whose interval began up to <see cref="QueryStoreIntervalWide.AsOfProbeClockSlack"/> after the end,
/// and the probe reads that far before the interval's first execution.
/// </summary>
internal static class QueryStoreAsOfSplit
{
    /// <summary>The margin before the end that raw must hold a snapshot in, and that a probe reads back to: the skew margin plus <see cref="QueryStoreIntervalWide.AsOfProbeClockSlackSql"/> for the clock skew between collector and monitored server.</summary>
    internal static string LowerBound(string end) => $"({end} - interval '{PgFactCollector.PlanRegressionSkewMarginDays} day' - {QueryStoreIntervalWide.AsOfProbeClockSlackSql})";

    /// <summary>True when raw holds any snapshot of the server in the margin before <paramref name="end"/>.</summary>
    internal static string ReachesTheEnd(string rawRelation, string server, string end) =>
        $"EXISTS (SELECT 1 FROM {rawRelation} WHERE server_id = {server} AND collection_time <= {end} AND collection_time >= {LowerBound(end)})";

    /// <summary>
    /// #11358: the margin the late set's table half floors <c>first_execution_time</c> by, below the end. As written it is
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>, the margin that holds for any server, so a statement run as written
    /// answers as it would with no floor. A caller that measured the server's interval length hands the statement through
    /// <see cref="WithMeasuredLateFloorAsync"/>, which writes the measured margin in its place.
    /// </summary>
    private static readonly string LateFloorMarginSql = QueryStoreIntervalWide.PurgeEdgeMarginSql + " /* late floor */";

    /// <summary>
    /// #11358: <paramref name="sql"/> (a statement built with <see cref="LateCte"/>) with the late set's floor margin written as
    /// <paramref name="margin"/> (<see cref="QueryStoreIntervalWide.EdgeMarginSqlFor"/>). Every stored row keeps
    /// <c>first_execution_time &gt; collection_time - margin</c>, a late row has <c>collection_time &gt; end</c>, so a late row's interval
    /// began after <c>end - margin</c>. The statement's other uses of the full margin are untouched.
    /// </summary>
    internal static string WithLateFloorMargin(string sql, TimeSpan margin) =>
        sql.Replace(LateFloorMarginSql, QueryStoreIntervalWide.EdgeMarginSqlFor(margin), StringComparison.Ordinal);

    /// <summary>
    /// #11358: <paramref name="sql"/> with the late set's floor margin measured for the server, on the read's own connection (and its
    /// snapshot, when it holds one). The margin is <see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/>'s, which falls back to the
    /// full margin whenever the server's longest interval length cannot be trusted. A late row's interval can have begun a full margin
    /// before the end, so the trust test is asked for that read start, and not at all when the days it reaches into are older than
    /// <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/>: it lists databases from the wide table, which no longer holds them,
    /// so it cannot vouch (the same guard the daily read's live floor keeps). A resolve that throws is the caller's fault path.
    /// </summary>
    internal static async Task<string> WithMeasuredLateFloorAsync(
        string sql, NpgsqlConnection connection, int serverId, DateTime end, DateTime utcNow, int commandTimeoutSeconds,
        CancellationToken cancellationToken) =>
        WithLateFloorMargin(sql, await MeasureLateFloorMarginAsync(connection, serverId, end, utcNow, commandTimeoutSeconds, cancellationToken));

    /// <summary>
    /// #11408: the margin <see cref="WithMeasuredLateFloorAsync"/> writes into the late set, measured once so a read can also cut its whole
    /// days by it (<see cref="QueryStoreRegressionBaseline.WholeMarginFor"/>) and write the same value with <see cref="WithLateFloorMargin"/>.
    /// A day that closed by <c>end - margin</c> holds no snapshot of an interval the late set holds, so the two uses must share one value.
    /// It is <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> (equal to <see cref="PlanRegressionDaily.AsOfWholeMargin"/>) whenever the length cannot be trusted or the days reached are past the wide table's horizon.
    /// </summary>
    internal static async Task<TimeSpan> MeasureLateFloorMarginAsync(
        NpgsqlConnection connection, int serverId, DateTime end, DateTime utcNow, int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var readStart = end - QueryStoreIntervalWide.PurgeEdgeMargin;
        if (readStart < utcNow.AddDays(-QueryStoreIntervalPartitions.WideHorizonDays))
        {
            return QueryStoreIntervalWide.PurgeEdgeMargin;
        }

        return await QueryStoreIntervalWide.ResolveEdgeMarginAsync(
            connection, serverId, readStart, end, commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>
    /// The late rows of an anchored table read, as <c>late_reach</c> and <c>late</c> CTEs (no leading WITH, no trailing comma).
    /// <paramref name="columns"/> are the columns the reader takes; each is the probe's when raw holds a snapshot, else the table row's.
    /// <paramref name="tableFilter"/> bounds the table rows as the statement's own table half does (no alias), and
    /// <paramref name="probeFilter"/> bounds the raw snapshot as the statement's raw twin does (alias <c>s</c>).
    /// </summary>
    internal static string LateCte(
        string rawRelation, string tableRelation, string[] columns, bool byExecutionType,
        string server, string end, string tableFilter, string probeFilter)
    {
        string[] identity = byExecutionType
            ? ["database_name", "runtime_stats_interval_id", "plan_id", "query_id", "replica_role", "first_execution_time", "execution_type_desc"]
            : ["database_name", "runtime_stats_interval_id", "plan_id", "query_id", "replica_role", "first_execution_time"];
        var tableColumns = identity.Concat(columns).Distinct().ToArray();
        var select = string.Join(",\n        ", columns.Select(c => $"CASE WHEN p.found THEN p.{c} ELSE t.{c} END AS {c}"));
        var tableList = string.Join(", ", tableColumns);
        var probeList = string.Join(", ", columns.Select(c => $"s.{c}"));
        var typeMatch = byExecutionType ? "\n        AND   s.execution_type_desc = t.execution_type_desc" : "";
        return $@"late_reach AS MATERIALIZED
(
    SELECT {ReachesTheEnd(rawRelation, server, end)} AS ok
),
late AS MATERIALIZED
(
    -- #11347: the table rows stored after the end whose interval began by it (or within the probe's clock slack after it), each with raw's newest snapshot of the same interval at or before the end.
    SELECT
        {select}
    FROM
    (
        SELECT {tableList}
        FROM {tableRelation}
        WHERE server_id = {server}
        AND   collection_time > {end}
        AND   first_execution_time <= {end} + {QueryStoreIntervalWide.AsOfProbeClockSlackSql}
        AND   first_execution_time >= {end} - {LateFloorMarginSql} - {QueryStoreIntervalWide.AsOfProbeClockSlackSql}
        AND   {tableFilter}
    ) AS t
    LEFT JOIN LATERAL
    (
        SELECT TRUE AS found, {probeList}
        FROM {rawRelation} AS s
        WHERE s.server_id = {server}
        AND   s.database_name = t.database_name
        AND   s.runtime_stats_interval_id = t.runtime_stats_interval_id
        AND   s.plan_id = t.plan_id
        AND   s.query_id = t.query_id
        AND   s.replica_role IS NOT DISTINCT FROM t.replica_role
        AND   s.first_execution_time = t.first_execution_time{typeMatch}
        AND   s.collection_time <= {end}
        AND   s.collection_time >= {LowerBound(end)}
        AND   s.collection_time >= t.first_execution_time - {QueryStoreIntervalWide.AsOfProbeClockSlackSql}
        AND   {probeFilter}
        ORDER BY s.collection_time DESC, s.execution_count DESC
        LIMIT 1
    ) AS p ON TRUE
    -- Raw holds no snapshot at or before the end: left out while raw reaches the end, standing once raw has aged past it.
    -- The clock slack only widens what the probe may find: a row that began after the end stands on nothing but the table's say-so, so it is left out.
    WHERE p.found OR (t.first_execution_time <= {end} AND NOT (SELECT ok FROM late_reach))
)";
    }

    /// <summary>The caveat read's second half: whether the table holds a row stored after the end that the late set would carry. Asked only where raw does not reach the end, where every such row stands.</summary>
    /// <remarks>#11347: the first row that matches sits near the end of the (server_id, first_execution_time) index while the rows before it fail the collection_time test. EXISTS drops ORDER BY and LIMIT, so the planner walked the index from the floor and read the whole span. Asked as a scalar subquery with ORDER BY first_execution_time DESC LIMIT 1, the walk starts at the end and stops at the first match. The answer is the same.</remarks>
    internal static string LateRowsExist(string tableRelation, string server, string end, string tableFilter) =>
        $"SELECT (SELECT 1 FROM {tableRelation} WHERE server_id = {server} AND collection_time > {end} AND first_execution_time <= {end} AND {tableFilter} ORDER BY first_execution_time DESC LIMIT 1) IS NOT NULL";
}
