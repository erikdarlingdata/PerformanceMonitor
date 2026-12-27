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
/// #11347: the as_of split of an anchored read over <c>query_store_interval_latest</c> or <c>query_store_interval_wide</c>. These
/// hold only an interval's newest snapshot. Rows stored at or before the end are taken as they are. Each row stored after it (the
/// late set, <c>late_t</c>) takes the newest raw <c>query_store_stats</c> snapshot at or before the end. Where raw has none:
/// <list type="bullet">
/// <item><description>raw holds a snapshot of the server in the margin before the end, and one from before the interval began (#13435):
/// the interval was not collected by the end, so it is left out,</description></item>
/// <item><description>otherwise its snapshot can have been purged: the table row stands if its interval began by the end, with a collection
/// caveat (the reader repeats the test with <see cref="RawFloor"/>).</description></item>
/// </list>
/// #13282: raw is read once (<c>late_raw</c>) and joined, since a lookup per late row unpacks a compressed batch for each row. That read is
/// bounded by the reach test's margin and by the late set's own first-execution bounds, so it cannot walk raw back to the window
/// start. Snapshots are stamped by the service's clock and <c>first_execution_time</c> by the monitored server's, so the late set takes intervals begun up to
/// <see cref="QueryStoreIntervalWide.AsOfProbeClockSlack"/> after the end and the raw read reaches that far before the first execution.
/// </summary>
internal static class QueryStoreAsOfSplit
{
    /// <summary>The margin before the end that raw must hold a snapshot in, and that the raw read reaches back to: the skew margin plus <see cref="QueryStoreIntervalWide.AsOfProbeClockSlackSql"/> for the clock skew between collector and monitored server.</summary>
    internal static string LowerBound(string end) => $"({end} - interval '{PgFactCollector.PlanRegressionSkewMarginDays} day' - {QueryStoreIntervalWide.AsOfProbeClockSlackSql})";

    /// <summary>True when raw holds any snapshot of the server in the margin before <paramref name="end"/>.</summary>
    internal static string ReachesTheEnd(string rawRelation, string server, string end) =>
        $"EXISTS (SELECT 1 FROM {rawRelation} WHERE server_id = {server} AND collection_time <= {end} AND collection_time >= {LowerBound(end)})";

    /// <summary>The server's oldest raw snapshot, or NULL where raw does not reach <paramref name="end"/> (<see cref="ReachesTheEnd"/>).</summary>
    internal static string RawFloor(string rawRelation, string server, string end) =>
        $"SELECT CASE WHEN {ReachesTheEnd(rawRelation, server, end)} THEN {QueryStoreIntervalWide.AsOfRawFloorSql(rawRelation, server, end)} END AS raw_floor";

    /// <summary>
    /// #11358: the margin the late set's table rows and raw read floor <c>first_execution_time</c> by, below the end. As written it is
    /// <see cref="QueryStoreIntervalWide.PurgeEdgeMarginSql"/>, which holds for any server, so the statement answers as with no
    /// floor. A caller that measured the server's interval length passes it through <see cref="WithMeasuredLateFloorAsync"/>,
    /// which writes the measured margin in its place.
    /// </summary>
    private static readonly string LateFloorMarginSql = QueryStoreIntervalWide.PurgeEdgeMarginSql + " /* late floor */";

    /// <summary>
    /// #11358: <paramref name="sql"/> (built with <see cref="LateCte"/>) with the late set's floor margin written as
    /// <paramref name="margin"/> (<see cref="QueryStoreIntervalWide.EdgeMarginSqlFor"/>). Every stored row keeps
    /// <c>first_execution_time &gt; collection_time - margin</c> and a late row has <c>collection_time &gt; end</c>, so a late
    /// row's interval began after <c>end - margin</c>. The statement's other uses of the full margin are untouched.
    /// </summary>
    internal static string WithLateFloorMargin(string sql, TimeSpan margin) =>
        sql.Replace(LateFloorMarginSql, QueryStoreIntervalWide.EdgeMarginSqlFor(margin), StringComparison.Ordinal);

    /// <summary>
    /// #11358: <paramref name="sql"/> with the late set's floor margin measured for the server, on the read's connection and snapshot
    /// (<see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/>, full margin when the longest interval length cannot be trusted).
    /// A late interval can begin a full margin before the end, so trust is asked for that start, and not at all when it is past
    /// <see cref="QueryStoreIntervalPartitions.WideHorizonDays"/>: the wide table that lists the databases keeps no days that old.
    /// </summary>
    internal static async Task<string> WithMeasuredLateFloorAsync(
        string sql, NpgsqlConnection connection, int serverId, DateTime end, DateTime utcNow, int commandTimeoutSeconds,
        CancellationToken cancellationToken) =>
        WithLateFloorMargin(sql, await MeasureLateFloorMarginAsync(connection, serverId, end, utcNow, commandTimeoutSeconds, cancellationToken));

    /// <summary>
    /// #11408: that margin, measured once so a read can also cut its whole days by it with the same value
    /// (<see cref="QueryStoreRegressionBaseline.WholeMarginFor"/>): a day closed by <c>end - margin</c> then holds no snapshot of a
    /// late-set interval. It is <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> (equal to
    /// <see cref="PlanRegressionDaily.AsOfWholeMargin"/>) when the length cannot be trusted or the days are past the wide horizon.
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
    /// The late rows of an anchored table read, as <c>late_reach</c>, <c>late_t</c>, <c>late_raw</c>, <c>late_snap</c> and <c>late</c> CTEs (no leading WITH, no trailing comma).
    /// <paramref name="columns"/> are the raw snapshot's when raw holds a snapshot, else the table row's. <paramref name="tableFilter"/>
    /// bounds the table rows as the statement's table half does (no alias), <paramref name="probeFilter"/> the raw snapshot as its
    /// raw twin does (alias <c>s</c>).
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
        var rawList = string.Join(", ", tableColumns.Select(c => $"s.{c}"));
        var key = string.Join(", ", identity.Select(c => $"r.{c}"));
        var typeMatch = byExecutionType ? "\n    AND  p.execution_type_desc = t.execution_type_desc" : "";
        var slack = QueryStoreIntervalWide.AsOfProbeClockSlackSql;
        return $@"late_reach AS MATERIALIZED
(
    {RawFloor(rawRelation, server, end)}
),
late_t AS MATERIALIZED
(
    -- #11347: the table rows stored after the end whose interval began by it (or within the clock slack after it).
    SELECT {tableList}
    FROM {tableRelation}
    WHERE server_id = {server}
    AND   collection_time > {end}
    AND   first_execution_time <= {end} + {slack}
    AND   first_execution_time >= {end} - {LateFloorMarginSql} - {slack}
    AND   {tableFilter}
),
late_raw AS MATERIALIZED
(
    -- #13282: raw read once. A match has a late row's first execution, so late_t's bounds hold here, and the third collection_time bound follows from them.
    SELECT {rawList}, s.collection_time
    FROM {rawRelation} AS s
    WHERE s.server_id = {server}
    AND   s.collection_time <= {end}
    AND   s.collection_time >= {LowerBound(end)}
    AND   s.collection_time >= {end} - {LateFloorMarginSql} - {slack} - {slack}
    AND   s.first_execution_time <= {end} + {slack}
    AND   s.first_execution_time >= {end} - {LateFloorMarginSql} - {slack}
    AND   s.collection_time >= s.first_execution_time - {slack}
    AND   {probeFilter}
),
late_snap AS
(
    -- The newest snapshot of each late interval at or before the end.
    SELECT DISTINCT ON ({key}) r.*, TRUE AS found
    FROM late_raw AS r
    WHERE EXISTS
    (
        SELECT 1
        FROM late_t AS k
        WHERE k.database_name = r.database_name
        AND   k.query_id = r.query_id
        AND   k.plan_id = r.plan_id
        AND   k.first_execution_time = r.first_execution_time
    )
    ORDER BY {key}, r.collection_time DESC, r.execution_count DESC
),
late AS MATERIALIZED
(
    SELECT
        {select}
    FROM late_t AS t
    LEFT JOIN late_snap AS p
    ON   p.database_name = t.database_name
    AND  p.runtime_stats_interval_id = t.runtime_stats_interval_id
    AND  p.plan_id = t.plan_id
    AND  p.query_id = t.query_id
    AND  p.replica_role IS NOT DISTINCT FROM t.replica_role
    AND  p.first_execution_time = t.first_execution_time{typeMatch}
    -- Raw holds no snapshot at or before the end: left out while raw reaches from before the interval's start to the end, standing otherwise.
    -- The clock slack only widens what the raw read may find: a row that began after the end stands on nothing but the table's say-so, so it is left out.
    WHERE p.found OR (t.first_execution_time <= {end} AND NOT COALESCE((SELECT raw_floor FROM late_reach) <= t.first_execution_time - {slack}, FALSE))
)";
    }

    /// <summary>The caveat read's second half: whether the table holds a row stored after the end that the late set would carry. Asked only where raw does not reach the end, where every such row stands.</summary>
    /// <remarks>#11347: the first row that matches sits near the end of the (server_id, first_execution_time) index while the rows before it fail the collection_time test. EXISTS drops ORDER BY and LIMIT, so the planner walked the index from the floor and read the whole span. Asked as a scalar subquery with ORDER BY first_execution_time DESC LIMIT 1, the walk starts at the end and stops at the first match. The answer is the same.</remarks>
    internal static string LateRowsExist(string tableRelation, string server, string end, string tableFilter) =>
        $"SELECT (SELECT 1 FROM {tableRelation} WHERE server_id = {server} AND collection_time > {end} AND first_execution_time <= {end} AND {tableFilter} {PgSecondaryReplicaScope.Marker} ORDER BY first_execution_time DESC LIMIT 1) IS NOT NULL";

    /// <summary>
    /// #13435: <see cref="LateRowsExist"/> where raw reaches the end. Only an interval begun before raw's floor (plus the clock slack) stands
    /// on its table row, and only when raw holds no snapshot of it. <paramref name="outcome"/> is the raw snapshot's outcome test
    /// (alias <c>s</c>, table row <c>t</c>).
    /// </summary>
    internal static string LateRowsExistNearFloor(string rawRelation, string tableRelation, string server, string end, string tableFilter, string outcome) => $@"SELECT EXISTS
(
    SELECT 1
    FROM {tableRelation} AS t
    WHERE server_id = {server}
    AND   collection_time > {end}
    AND   first_execution_time <= {end}
    AND   first_execution_time >= {end} - {QueryStoreIntervalWide.PurgeEdgeMarginSql} - {QueryStoreIntervalWide.AsOfProbeClockSlackSql}
    AND   first_execution_time < {QueryStoreIntervalWide.AsOfRawFloorSql(rawRelation, server, end)} + {QueryStoreIntervalWide.AsOfProbeClockSlackSql}
    AND   {tableFilter}
    {PgSecondaryReplicaScope.Marker}
    AND   NOT EXISTS
    (
        SELECT 1
        FROM {rawRelation} AS s
        WHERE s.server_id = {server}
        AND   s.collection_time <= {end}
        AND   s.collection_time >= {LowerBound(end)}
        AND   s.database_name = t.database_name
        AND   s.query_id = t.query_id
        AND   s.plan_id = t.plan_id
        AND   s.runtime_stats_interval_id = t.runtime_stats_interval_id
        AND   s.first_execution_time = t.first_execution_time
        AND   s.replica_role IS NOT DISTINCT FROM t.replica_role
        AND   {outcome}
    )
)";
}
