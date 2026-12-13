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
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #5234: one Query Store query's history, plan by plan -- the read behind the web grid's History button, twin of the
/// desktop <c>QueryStoreHistoryWindow</c>. Store-only: it reads the collector's <c>query_store_stats</c> snapshots and
/// never connects to the monitored server. It follows the grid's own tier choice (<c>get_query_store_top</c>): the raw
/// tier, or <c>query_store_interval_wide</c> when the window is long enough and the grid's gate says that table holds
/// it, so History never covers less than the grid does. <c>window_truncated</c> says where stored history starts.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpQueryStoreHistoryTools
{
    /// <summary>
    /// The most per-interval points one answer carries; <c>points_truncated</c> marks a cut, and the NEWEST points are kept.
    /// A point serializes to 130-160 bytes (157 with every field at full width), so 150 points is about 23 KB: with <see cref="MaxPlans"/>
    /// plans of about 310 bytes each the answer stays under <see cref="McpResponseBudget.DefaultBytes"/>. <see cref="PointByteBudget"/>
    /// is the guard behind it for unusually wide values.
    /// </summary>
    internal const int MaxPoints = 150;

    /// <summary>The most plans one answer lists, by total duration; <c>plans_truncated</c> marks a cut.</summary>
    internal const int MaxPlans = 20;

    /// <summary>Bytes the points may take: the response budget less room for the envelope and a full plans list.</summary>
    internal const int PointByteBudget = McpResponseBudget.DefaultBytes - 8 * 1024;

    /// <summary>
    /// The newest points that fit <see cref="MaxPoints"/> and <paramref name="byteBudget"/>, oldest first. <paramref name="rows"/>
    /// is ordered oldest first; the cut drops the oldest.
    /// </summary>
    internal static List<T> NewestWithinBudget<T>(IReadOnlyList<T> rows, Func<T, int> byteLength, int maxPoints, int byteBudget)
    {
        var kept = new List<T>();
        var used = 0;
        for (var i = rows.Count - 1; i >= 0 && kept.Count < maxPoints; i--)
        {
            var size = byteLength(rows[i]) + 1;
            if (used + size > byteBudget) break;
            used += size;
            kept.Add(rows[i]);
        }
        kept.Reverse();
        return kept;
    }

    /// <summary>
    /// The read's order, a total one over the deduped rows (every column of the dedupe's partition plus the collection
    /// time), so rows at one instant always come back in the same order and a cut keeps the same ones every time (#5300).
    /// </summary>
    internal const string HistoryOrder =
        "ORDER BY collection_time, plan_id, runtime_stats_interval_id, execution_type_desc, replica_role, first_execution_time";

    /// <summary>
    /// Deduped per interval, as #1841 requires: the collector re-fetches the open interval every cycle, so the same
    /// interval is stored repeatedly with a growing execution_count. Only the latest snapshot of an interval is kept
    /// (the newest collection_time, then the largest execution_count), so no total adds one interval twice. The
    /// partition is the one <c>DarlingDataReader.QueryStoreTopRawPrefix</c> uses; PostgreSQL matches NULL to NULL in it.
    /// </summary>
    internal const string HistoryDedupeCte = """
        WITH deduped AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                                         ORDER BY collection_time DESC, execution_count DESC) AS rn
            FROM query_store_stats
            WHERE server_id = $1 AND database_name = $2 AND query_id = $3
            AND collection_time > $4 AND collection_time <= $5)
        """;

    internal const string HistorySql = HistoryDedupeCte + "\n" + """
        SELECT plan_id, collection_time, execution_count,
               CAST(avg_duration_us AS double precision) / 1000.0,
               CAST(avg_cpu_time_us AS double precision) / 1000.0,
               first_execution_time, last_execution_time, is_forced_plan
        FROM deduped WHERE rn = 1
        """ + " " + HistoryOrder;

    /// <summary>
    /// The interval-table read's FROM and WHERE (#5300, #5807, #5523), shared with <c>get_plan_force_precheck</c> (#5632) so a
    /// second reader of the same table takes the same index-friendly predicates and cannot drift from them.
    /// </summary>
    internal static readonly string HistoryTableFromWhere = $$"""
        FROM query_store_interval_wide
        WHERE server_id = $1 AND database_name = $2 AND query_id = $3
        AND collection_time > $4 AND collection_time <= $5
        AND first_execution_time >= $4 - {{QueryStoreIntervalWide.PurgeEdgeMarginSql}}
        AND first_execution_time <= $5 + {{QueryStoreIntervalWide.FirstExecUpperSlackSql}}
        """;

    /// <summary>
    /// The interval table's twin of <see cref="HistorySql"/> (#5300), the tier the grid reads below raw retention:
    /// <c>query_store_interval_wide</c> already holds ONE row per interval identity, its latest snapshot (the dedupe above,
    /// kept as the table is written), so this reads it directly. $4 is the gate's <c>ReadStart</c>. The
    /// <c>first_execution_time</c> floor is the grid's own (#4605): it filters index entries before the heap and drops
    /// no row. Its upper twin (#5523), <c>first_execution_time &lt;= $5 + </c><see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/>,
    /// closes the range <c>ix_query_store_interval_wide_server_first_exec</c> scans, so a window that ended days ago does not
    /// walk the server's newer rows; it drops a row only for a monitored-server clock more than the slack (twelve hours)
    /// ahead of the service's, or a collection cycle longer than that
    /// (<see cref="QueryStoreIntervalWide.FirstExecUpperSlack"/>'s summary). A static readonly because the interval literal is derived from a TimeSpan; <c>$$"""</c> keeps <c>$1</c> literal.
    /// <para><b>Index (#5807).</b> The three equalities and the <c>first_execution_time</c> range are exactly the key of
    /// <see cref="QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec"/>, so each partition the bound reaches is one
    /// range scan over this query's rows; <c>collection_time</c> and the order are applied to those rows only. Keep every
    /// predicate on the bare column (no cast or expression on it), or the planner can no longer take that index or prune
    /// on the bound. A store that has not built the index yet reads through the older ones, as before.</para>
    /// </summary>
    internal static readonly string HistoryTableSql = $$"""
        SELECT plan_id, collection_time, execution_count,
               CAST(avg_duration_us AS double precision) / 1000.0,
               CAST(avg_cpu_time_us AS double precision) / 1000.0,
               first_execution_time, last_execution_time, is_forced_plan
        """ + "\n" + HistoryTableFromWhere + " " + HistoryOrder;

    /// <summary>
    /// #11340: <see cref="HistoryTableSql"/> for an <c>as_of</c> end before the interval table's applied point. The table keeps the newest
    /// snapshot of an interval, so a row collected after the end must not answer an as-of read: the first half keeps the rows collected at or
    /// before the end (each already the interval's as-of value), and <c>asof_late</c> takes every interval whose table row was collected after the
    /// end at its newest raw snapshot in the window ($4 to $5), the row the raw read of that end shows. Where raw holds none and raw does not
    /// reach the end (no snapshot of the server in the margin before the end: raw drops whole chunks), the table row stands and
    /// <c>from_after_end</c> marks it, which the read's note counts. Where raw reaches the end and holds none, the interval had not been
    /// collected in the window by the end and is left out, as the raw read leaves it out. The same rules as
    /// <see cref="QueryStoreRegressionBaseline.AsOfLateSelectSql"/>, on this read's columns and its one query, including the probe's two
    /// lower bounds: the literal floor <c>$5 - margin - AsOfProbeClockSlack</c> and the per-row floor <c>w.first_execution_time - AsOfProbeClockSlack</c>
    /// (a snapshot is not collected before its interval's first execution by more than the slack, since the cycle stamps <c>collection_time</c> by
    /// the service's clock and <c>first_execution_time</c> is the monitored server's. Both are stored as UTC, so the slack is one hour, not the
    /// wide gate's twelve, which made a cold first call read two older raw chunks per probed row). The per-row floor is an outer-row parameter, so raw chunks are
    /// excluded at run time. Columns 9 to 11 are the
    /// interval id, the outcome and the flag; the first eight are <see cref="HistoryTableSql"/>'s.
    /// </summary>
    internal static readonly string HistoryTableAsOfSql = $$"""
        WITH asof_late AS MATERIALIZED (
            SELECT w.plan_id,
                   CASE WHEN r.found THEN r.collection_time ELSE w.collection_time END AS collection_time,
                   CASE WHEN r.found THEN r.execution_count ELSE w.execution_count END AS execution_count,
                   CASE WHEN r.found THEN r.avg_duration_us ELSE w.avg_duration_us END AS avg_duration_us,
                   CASE WHEN r.found THEN r.avg_cpu_time_us ELSE w.avg_cpu_time_us END AS avg_cpu_time_us,
                   w.first_execution_time,
                   CASE WHEN r.found THEN r.last_execution_time ELSE w.last_execution_time END AS last_execution_time,
                   CASE WHEN r.found THEN r.is_forced_plan ELSE w.is_forced_plan END AS is_forced_plan,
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
                ) AS covers
            ) AS c
            LEFT JOIN LATERAL (
                SELECT TRUE AS found, s.collection_time, s.execution_count, s.avg_duration_us, s.avg_cpu_time_us, s.last_execution_time, s.is_forced_plan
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
            AND   (r.found OR (NOT c.covers AND w.first_execution_time <= $5))
        )
        SELECT plan_id, collection_time, execution_count,
               CAST(avg_duration_us AS double precision) / 1000.0,
               CAST(avg_cpu_time_us AS double precision) / 1000.0,
               first_execution_time, last_execution_time, is_forced_plan, runtime_stats_interval_id, from_after_end
        FROM (
            SELECT plan_id, collection_time, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time,
                   is_forced_plan, runtime_stats_interval_id, execution_type_desc, replica_role, FALSE AS from_after_end
        """ + "\n" + HistoryTableFromWhere + $$"""

            UNION ALL
            SELECT plan_id, collection_time, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time,
                   is_forced_plan, runtime_stats_interval_id, execution_type_desc, replica_role, from_after_end
            FROM asof_late
        ) AS served
        """ + " " + HistoryOrder;

    internal readonly record struct HistoryRow(
        long PlanId, DateTime CollectionTime, long ExecutionCount, double? AvgDurationMs, double? AvgCpuMs,
        DateTime? FirstExecutionTime, DateTime? LastExecutionTime, bool IsForcedPlan, long? IntervalId = null, bool FromAfterEnd = false);

    /// <summary>The intervals of <paramref name="rows"/> that stand on a table row collected after the as-of end.</summary>
    internal static int CountAsOfAfterEnd(IEnumerable<HistoryRow> rows) =>
        rows.Where(r => r.FromAfterEnd).Select(r => r.IntervalId).Distinct().Count();

    internal sealed record PlanTotals(
        long PlanId, long ExecutionCount, double? AvgDurationMs, double TotalDurationMs, double? AvgCpuMs, double TotalCpuMs,
        DateTime? FirstExecutionTime, DateTime? LastExecutionTime, bool IsForcedPlan);

    /// <summary>One point of the per-interval series, as the answer writes it.</summary>
    internal sealed record HistoryPoint(
        [property: JsonPropertyName("collection_time")] string CollectionTime,
        [property: JsonPropertyName("plan_id")] long PlanId,
        [property: JsonPropertyName("execution_count")] long ExecutionCount,
        [property: JsonPropertyName("avg_duration_ms")] double? AvgDurationMs,
        [property: JsonPropertyName("avg_cpu_ms")] double? AvgCpuMs);

    /// <summary>
    /// Folds snapshot rows into one line per plan: totals are the sum of execution_count x average, and the average is
    /// that total over the summed executions (execution-weighted, which can differ from the grid's average of averages).
    /// </summary>
    internal static List<PlanTotals> FoldPlans(IEnumerable<HistoryRow> rows) =>
        rows.GroupBy(r => r.PlanId).OrderBy(g => g.Key).Select(g =>
        {
            var execs = g.Sum(r => r.ExecutionCount);
            var totalDuration = g.Sum(r => r.ExecutionCount * (r.AvgDurationMs ?? 0));
            var totalCpu = g.Sum(r => r.ExecutionCount * (r.AvgCpuMs ?? 0));
            return new PlanTotals(
                g.Key, execs,
                execs > 0 ? totalDuration / execs : null, totalDuration,
                execs > 0 ? totalCpu / execs : null, totalCpu,
                g.Min(r => r.FirstExecutionTime), g.Max(r => r.LastExecutionTime), g.Any(r => r.IsForcedPlan));
        }).ToList();

    /// <summary>
    /// One row per (plan_id, collection_time), oldest first and by plan within an instant (#5300): outcomes (Regular,
    /// Aborted, Exception) and replica roles that Query Store keeps in separate rows, and intervals one collection cycle
    /// stores at the same instant, are folded the way <see cref="FoldPlans"/> folds a plan (execution-weighted, so one
    /// instant draws one value per plan and a line never runs vertically). A lone row passes through unchanged.
    /// The order does not depend on the order of <paramref name="rows"/>.
    /// </summary>
    internal static List<HistoryRow> FoldPoints(IEnumerable<HistoryRow> rows) =>
        rows.GroupBy(r => (r.PlanId, r.CollectionTime))
            .OrderBy(g => g.Key.CollectionTime).ThenBy(g => g.Key.PlanId)
            .Select(g =>
            {
                var members = g.ToList();
                if (members.Count == 1) return members[0];
                var p = FoldPlans(members)[0];
                return new HistoryRow(p.PlanId, g.Key.CollectionTime, p.ExecutionCount, p.AvgDurationMs, p.AvgCpuMs, p.FirstExecutionTime, p.LastExecutionTime, p.IsForcedPlan);
            }).ToList();

    /// <summary>
    /// A millisecond figure as the answer writes it: three places, which is the whole microseconds Query Store stores. A stored
    /// row's average passes through unchanged, and an execution-weighted average or a total, which is a quotient or a sum of
    /// doubles, loses the digits past the microsecond that binary floating point adds.
    /// </summary>
    internal static double? WholeMicroseconds(double? milliseconds) => milliseconds is double value ? Math.Round(value, 3) : null;

    /// <summary>
    /// The series for the plans the answer lists (#5300): rows of any other plan are dropped BEFORE the points are built,
    /// so a plan the answer cuts never uses up the point cap, and the points come out in one fixed order.
    /// </summary>
    internal static List<HistoryPoint> BuildPoints(IEnumerable<HistoryRow> rows, IEnumerable<long> keptPlanIds)
    {
        var kept = keptPlanIds.ToHashSet();
        return FoldPoints(rows.Where(r => kept.Contains(r.PlanId)))
            .Select(r => new HistoryPoint(r.CollectionTime.ToString("o", CultureInfo.InvariantCulture), r.PlanId, r.ExecutionCount, WholeMicroseconds(r.AvgDurationMs), WholeMicroseconds(r.AvgCpuMs)))
            .ToList();
    }

    private static async Task<List<HistoryRow>> ReadRowsAsync(NpgsqlDataReader reader, CancellationToken cancellationToken)
    {
        var rows = new List<HistoryRow>();
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new HistoryRow(
                reader.GetInt64(0), reader.GetDateTime(1), reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetDouble(3), reader.IsDBNull(4) ? null : reader.GetDouble(4),
                reader.IsDBNull(5) ? null : reader.GetDateTime(5), reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                !reader.IsDBNull(7) && reader.GetBoolean(7),
                reader.FieldCount > 9 && !reader.IsDBNull(8) ? reader.GetInt64(8) : null,
                reader.FieldCount > 9 && !reader.IsDBNull(9) && reader.GetBoolean(9)));
        }

        return rows;
    }

    /// <summary>
    /// The grid's tier choice (#5300), mirroring <c>DarlingDataReader.TryGetQueryStoreTopFromTableAsync</c> for a read over
    /// every database: the same pre-check (<see cref="DarlingDataReader.QueryStoreTopMayReadTable"/>) and the same gate
    /// (<see cref="QueryStoreIntervalWide.ResolveReadAsync"/>, with <see cref="DarlingDataReader.QueryStoreTopMinWindow"/>), on one
    /// connection in one read-only REPEATABLE READ transaction so the gate's decision and the read it authorizes see one
    /// snapshot. The window's end is the gate's literal end: this read places its rows by collection time, so for an end before
    /// <c>applied_through</c> the table's newest snapshot of an interval can sit past the end where raw holds an earlier one. Null (never an empty list) when the gate says raw or anything
    /// before the table read fails; a fault falls back to raw, as the grid's does. Cancellation propagates.
    /// </summary>
    internal static Task<(List<HistoryRow> Rows, QueryStoreIntervalWide.WideReadPlan Plan)?> TryReadFromTableAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, DateTime start, DateTime end, CancellationToken cancellationToken) =>
        TryReadFromTableAsync(postgres, serverId, databaseName, queryId, start, end, HistoryTableSql, ReadRowsAsync, cancellationToken, HistoryTableAsOfSql);

    /// <summary>
    /// The tier choice with the row shape and the select list left to the caller (#5632): <c>get_plan_force_precheck</c> reads
    /// the same table under the same gate with more columns. <paramref name="tableSql"/> takes $1 to $5 as <see cref="HistoryTableSql"/> does.
    /// #11340: a caller that passes <paramref name="asOfTableSql"/> (the same parameters) handles an end before the applied point itself: the gate then
    /// serves the table for it and that text answers. Without it such an end reads raw, so a caller that does not know the split never lets a later
    /// snapshot into an as-of answer.
    /// </summary>
    internal static async Task<(List<T> Rows, QueryStoreIntervalWide.WideReadPlan Plan)?> TryReadFromTableAsync<T>(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, DateTime start, DateTime end,
        string tableSql, Func<NpgsqlDataReader, CancellationToken, Task<List<T>>> readRows, CancellationToken cancellationToken,
        string? asOfTableSql = null)
    {
        if (!DarlingDataReader.QueryStoreTopMayReadTable(start, end)) return null;
        var gateDecided = false;
        try
        {
            await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);
            await using (var readOnly = new NpgsqlCommand(DarlingDataReader.SetTransactionReadOnlySql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds })
            {
                await readOnly.ExecuteNonQueryAsync(cancellationToken);
            }

            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, serverId, start, end, end, DarlingDataReader.QueryStoreTopMinWindow,
                McpCommandDeadlines.ReadSeconds, ReadScope.Current?.Logger, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken,
                splitAtLiteralEnd: asOfTableSql is not null, inTransaction: true);
            if (!plan.UseTable)
            {
                if (plan.DecisionFailed) ReadScope.Note(ReadFallback.GateFailed);
                return null;
            }

            gateDecided = true;
            var readSql = plan.SplitAtEnd ? asOfTableSql! : tableSql;
            await using var command = new NpgsqlCommand(readSql, connection) { Transaction = transaction, CommandTimeout = McpCommandDeadlines.ReadSeconds };
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(databaseName);
            command.Parameters.AddWithValue(queryId);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(plan.ReadStart, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            var rows = await readRows(reader, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceIntervalTable);
            return (rows, plan);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.NoteFallback(gateDecided ? ReadFallback.FallbackRaw : ReadFallback.GateFailed, "#5300 Query Store history table read", ex);
            return null;
        }
    }

    /// <summary>
    /// The forces of one query that stand in their database's newest forced-plan capture in the window (#5632), with their state. A read that
    /// fails leaves the history answer whole and says so in <c>forced_plans_status</c>: a history is still worth giving without the forces.
    /// </summary>
    private static async Task<(List<ForcedPlanFact> Facts, string Status)> TryReadForcedPlansAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        try
        {
            var read = await DarlingForcedPlanStateReader.ReadAsync(
                postgres, serverId, DatabaseFilter.One(databaseName), queryId, start, end, null, McpCommandDeadlines.ReadSeconds, cancellationToken: cancellationToken);
            var facts = PickForces(read.Plans, databaseName, queryId);
            return (facts, read.Captures.Count == 0 ? "no_capture_in_window" : "ok");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ReadScope.NoteFallback(ReadFallback.FallbackRaw, "#5632 forced plans read", ex);
            return (new List<ForcedPlanFact>(), "unavailable");
        }
    }

    /// <summary>
    /// A plan forced in the newest capture is always listed, cut or not, run or not. One that never ran in the window gets a row of zeros that is
    /// forced only while its force stands (#6598), so a REMOVED force with no rows is not marked forced.
    /// </summary>
    internal static List<PlanTotals> WithForcedPlans(List<PlanTotals> plans, List<PlanTotals> allPlans, IReadOnlyList<ForcedPlanFact> facts) =>
        plans
            .Concat(allPlans.Where(p => facts.Any(f => f.PlanId == p.PlanId) && !plans.Any(k => k.PlanId == p.PlanId)))
            .Concat(facts.Where(f => !allPlans.Any(p => p.PlanId == f.PlanId))
                .Select(f => new PlanTotals(f.PlanId, 0, null, 0, null, 0, null, null, IsStanding(f))))
            .OrderBy(p => p.PlanId).ToList();

    /// <summary>A force that still stands. REMOVED is a record that a force ended (#6598).</summary>
    internal static bool IsStanding(ForcedPlanFact fact) => fact.State != ForcedPlanState.Removed;

    /// <summary>Forced when sampled, or standing now. A REMOVED fact alone does not make a plan forced (#6598).</summary>
    internal static bool IsForced(bool sampledForced, ForcedPlanFact? fact) =>
        sampledForced || (fact is not null && IsStanding(fact));

    /// <summary>
    /// The facts of the query in the named database (#6598), standing forces first, so a REMOVED force never pushes a standing one out of the
    /// <see cref="MaxPlans"/> cap. The reader emits one fact per (database, plan_id) (<c>DISTINCT ON</c>), so with the database named there is one fact
    /// per plan_id and no tiebreak is needed. Facts of other databases are dropped: a blank database_name widens the read to every database, the same
    /// plan_id can be forced in two of them, and the history rows never match a blank name.
    /// </summary>
    internal static List<ForcedPlanFact> PickForces(IEnumerable<ForcedPlanFact> facts, string databaseName, long queryId) =>
        facts.Where(f => f.QueryId == queryId && string.Equals(f.DatabaseName, databaseName, StringComparison.Ordinal))
            .OrderBy(f => f.State == ForcedPlanState.Removed ? 1 : 0).ThenBy(f => f.PlanId)
            .Take(MaxPlans).ToList();

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_query_history"), Description(
        "One Query Store query's history, plan by plan: per-plan executions, duration and CPU, plus a per-interval series. window_truncated marks a history floor. <<GUIDE>>" +
        "Per-plan averages are execution-weighted (total over executions), so they can differ from get_query_store_top, which averages the interval averages. " +
        "Outcomes (Regular, Aborted, Exception) and replica roles are combined, execution-weighted, into one value per plan and collection time. " +
        "Reads the raw tier, or the per-interval table (kept 10 days) past raw retention, by get_query_store_top's own rule, so it covers what that grid does; effective_start is where complete history begins. " +
        "points keeps the newest 150 of the listed plans (points_truncated) and plans the 20 longest by total duration (plans_truncated). " +
        "Every plan of the query forced in its database's newest forced-plan capture is listed (forced_state: WORKING, NOT_EXERCISED, IGNORED, FAILING or UNKNOWN_PLAN_NOT_COLLECTED; get_forced_plans explains the states), even with no executions in the window. " +
        "A force removed in the window is listed too, as forced_state REMOVED, after the standing forces in forced_plans; it does not make is_forced_plan true, which means forced when sampled or standing now. " +
        "A REMOVED entry has runs_read false and null run fields (forced_plan, variant_plans, other_plans, unknown_plans): its runs are not read, so null means not measured, not zero runs. The plans list has the plan's own executions. " +
        "is_forced_plan true with forced_state null: when forced_plans_status is ok, no force is in the capture at all; when it is no_capture_in_window or unavailable, the force state is unknown. " +
        "With an as_of before the interval table's applied point the table answers for the intervals it collected by then and the raw tier for the rest; truncation_note counts an interval whose snapshot as of that time is no longer kept, which the table answers with its newest snapshot (its figures can include runs after as_of). " +
        "Each forced_plans entry also lists variant_plans (plans SQL Server compiled to run the force, which count as the forced plan running) and plan_guide (a plan guide that covers the query), as get_forced_plans does.")]
    public static async Task<string> GetQueryStoreQueryHistory(
        NpgsqlDataSource postgres,
        [Description("The database_name from get_query_store_top.")] string database_name,
        [Description("The query_id (an integer) from get_query_store_top. Not query_hash: get_query_store_top returns both.")] long query_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history ending at as_of (default 24).")] int hours_back = 24,
        [Description("Window end, ISO 8601 UTC. Default: now.")] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            /* #5300: the grid's tier first. A window the grid reads from the interval table is read from it here, from the
               same bound, so a query the grid lists always has its history; anything else reads the raw tier as before. */
            var table = await TryReadFromTableAsync(postgres, resolved.ServerId, database_name, query_id, start, windowEnd, cancellationToken);
            List<HistoryRow> rows;
            string? asOfNote = null;
            if (table is { } served)
            {
                rows = served.Rows;
                /* #11340: an as-of read that took the table through the end and raw after it counts the intervals standing on a later snapshot. */
                var afterEnd = CountAsOfAfterEnd(rows);
                /* The regressions read's own wording (singular and plural), so the two reads say it one way. */
                asOfNote = afterEnd > 0 ? DarlingMcpQueryStoreRegressionTools.AsOfAfterEndNote(afterEnd) : null;
            }
            else
            {
                await using var command = postgres.CreateCommand(HistorySql);
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                command.Parameters.AddWithValue(resolved.ServerId);
                command.Parameters.AddWithValue(database_name);
                command.Parameters.AddWithValue(query_id);
                /* #1969: the columns are timestamp without time zone; a Utc-kinded bind is refused or shifted. */
                command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
                command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                rows = await ReadRowsAsync(reader, cancellationToken);
                ReadScope.NoteSource(ReadScope.SourceRaw);
            }

            /* #4966: say where the window starts before the empty check, so an empty answer over a cut window says the window
               was cut. When the interval table served, its own plan says how far back the answer reaches and the raw floor
               probe is not asked: raw's floor describes a tier that did not answer (the grid does the same). */
            DateTime effectiveStart;
            bool truncated;
            object? emptyHints;
            if (table is { } tableServed)
            {
                effectiveStart = tableServed.Plan.ReadStart;
                truncated = RawWindowFloor.IsTruncated(effectiveStart, start);
                emptyHints = new McpWindowNotice(
                    McpHelpers.FormatEffectiveStart(effectiveStart), truncated,
                    truncated ? DarlingMcpDataTools.QueryStoreTableNote(effectiveStart, tableServed.Plan.StartBound) : null).AsHints();
            }
            else
            {
                var floor = await DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
                effectiveStart = RawWindowFloor.EffectiveStart(floor, start);
                truncated = RawWindowFloor.IsTruncated(floor, start);
                emptyHints = DarlingMcpWindowNotice.Build(floor, start, "query_store_stats", emptyAnswer: true).AsHints();
            }

            /* #5632: the forced plans of this query, read apart from the history rows (HistorySql and HistoryTableSql are unchanged), so a forced
               plan that never ran in the window still appears. */
            var forced = await TryReadForcedPlansAsync(postgres, resolved.ServerId, database_name, query_id, start, windowEnd, cancellationToken);

            if (rows.Count == 0 && forced.Facts.Count == 0)
                /* #7167: an offline server's empty window answers unavailable, as the get_pg_* reads do. */
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                    ?? McpHelpers.Status("empty",
                        $"No Query Store history for query_id {query_id} in database '{database_name}' in the {hours_back}-hour window searched.",
                        emptyHints), cancellationToken, start);

            var allPlans = FoldPlans(rows);
            var plansTruncated = allPlans.Count > MaxPlans;
            var plans = plansTruncated ? allPlans.OrderByDescending(p => p.TotalDurationMs).Take(MaxPlans).OrderBy(p => p.PlanId).ToList() : allPlans;
            var forcedById = forced.Facts.ToDictionary(f => f.PlanId);
            /* A plan forced in the newest capture is always listed, cut or not, run or not. */
            plans = WithForcedPlans(plans, allPlans, forced.Facts);
            var allPoints = BuildPoints(rows, plans.Select(p => p.PlanId));
            var points = NewestWithinBudget(allPoints, p => JsonSerializer.SerializeToUtf8Bytes(p, McpHelpers.JsonOptions).Length, MaxPoints, PointByteBudget);
            var pointsTruncated = points.Count < allPoints.Count;
            return JsonSerializer.Serialize(new
            {
                database_name,
                query_id,
                effective_start = McpHelpers.FormatEffectiveStart(effectiveStart),
                window_truncated = truncated,
                truncation_note = asOfNote,
                plans = plans.Select(p => new
                {
                    plan_id = p.PlanId,
                    execution_count = p.ExecutionCount,
                    avg_duration_ms = WholeMicroseconds(p.AvgDurationMs),
                    total_duration_ms = WholeMicroseconds(p.TotalDurationMs),
                    avg_cpu_ms = WholeMicroseconds(p.AvgCpuMs),
                    total_cpu_ms = WholeMicroseconds(p.TotalCpuMs),
                    first_execution_time = p.FirstExecutionTime?.ToString("o", CultureInfo.InvariantCulture),
                    last_execution_time = p.LastExecutionTime?.ToString("o", CultureInfo.InvariantCulture),
                    is_forced_plan = IsForced(p.IsForcedPlan, forcedById.GetValueOrDefault(p.PlanId)),
                    forced_state = forcedById.TryGetValue(p.PlanId, out var forcedFact) ? DarlingMcpForcedPlanTools.StateName(forcedFact.State) : null
                }),
                plans_truncated = plansTruncated,
                forced_plans = forced.Facts.Select(DarlingMcpForcedPlanTools.ForceNode),
                forced_plans_status = forced.Status,
                points,
                points_truncated = pointsTruncated
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_query_history", ex);
        }
    }
}
