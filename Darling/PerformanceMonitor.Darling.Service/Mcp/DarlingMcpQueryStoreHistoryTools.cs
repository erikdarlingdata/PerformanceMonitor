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
/// #5234: one Query Store query's history, plan by plan, behind the web grid's History button (twin of <c>QueryStoreHistoryWindow</c>).
/// Store-only. It follows <c>get_query_store_top</c>'s tier choice, so History never covers less than the grid does.
/// <c>window_truncated</c> says where stored history starts.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpQueryStoreHistoryTools
{
    /// <summary>
    /// The most per-interval points one answer carries (the newest are kept; <c>points_truncated</c> marks a cut). A point is 130-160 bytes,
    /// so 150 points with <see cref="MaxPlans"/> plans stay under <see cref="McpResponseBudget.DefaultBytes"/>.
    /// <see cref="PointByteBudget"/> guards unusually wide values.
    /// </summary>
    internal const int MaxPoints = 150;

    /// <summary>The most plans one answer lists, by total duration; <c>plans_truncated</c> marks a cut.</summary>
    internal const int MaxPlans = 20;

    /// <summary>Bytes the points may take: the response budget less room for the envelope and a full plans list.</summary>
    internal const int PointByteBudget = McpResponseBudget.DefaultBytes - 12 * 1024;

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
    /// Deduped per interval (#1841): the collector re-fetches the open interval every cycle, so only the newest snapshot of an interval is kept
    /// (newest collection_time, then largest execution_count). The partition matches <c>DarlingDataReader.QueryStoreTopRawPrefix</c>.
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
               first_execution_time, last_execution_time, is_forced_plan,
               CAST(avg_logical_io_reads AS double precision), CAST(avg_logical_io_writes AS double precision), CAST(avg_rowcount AS double precision),
               CAST(avg_query_max_used_memory AS double precision) * 8.0 / 1024.0, CAST(max_dop AS bigint), CAST(force_failure_count AS bigint), last_force_failure_reason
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
    /// <see cref="HistorySql"/> over <c>query_store_interval_wide</c> (#5300), one row per interval. $4 is the gate's <c>ReadStart</c>.
    /// The <c>first_execution_time</c> floor is the grid's (#4605). The upper bound (#5523,
    /// <see cref="QueryStoreIntervalWide.FirstExecUpperSlackSql"/>) stops an old window walking newer rows, and drops a row only when clock
    /// skew exceeds the slack. Static readonly: the interval literal derives from a TimeSpan.
    /// <para>#5807: the equalities and the <c>first_execution_time</c> range are the key of
    /// <see cref="QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec"/>. Keep predicates on the bare column, or the index and pruning
    /// are lost.</para>
    /// </summary>
    internal static readonly string HistoryTableSql = $$"""
        SELECT plan_id, collection_time, execution_count,
               CAST(avg_duration_us AS double precision) / 1000.0,
               CAST(avg_cpu_time_us AS double precision) / 1000.0,
               first_execution_time, last_execution_time, is_forced_plan,
               CAST(avg_logical_io_reads AS double precision), CAST(avg_logical_io_writes AS double precision), CAST(avg_rowcount AS double precision),
               CAST(avg_query_max_used_memory AS double precision) * 8.0 / 1024.0, CAST(max_dop AS bigint), CAST(force_failure_count AS bigint), last_force_failure_reason
        """ + "\n" + HistoryTableFromWhere + " " + HistoryOrder;

    /// <summary>
    /// #11340: <see cref="HistoryTableSql"/> for an <c>as_of</c> end before the table's applied point. The table keeps an interval's newest
    /// snapshot, so a row collected after the end must not answer. <c>asof_late</c> reads each such interval at its newest raw snapshot in
    /// $4 to $5.
    /// Where raw holds none and does not reach the end, the table row stands, marked <c>from_after_end</c>. Where raw reaches the end and
    /// holds none, the interval is left out, as in the raw read. Same rules as
    /// <see cref="QueryStoreRegressionBaseline.AsOfLateSetSql"/>, with a raw probe per row, since one query has few late rows. The probe has a literal and a per-row floor (both
    /// less <c>AsOfProbeClockSlack</c>). The per-row one excludes raw chunks at run time. Both clocks are UTC, so the
    /// slack is far smaller than the wide gate's. After <see cref="HistoryTableSql"/>'s columns come the interval id,
    /// the outcome and the flag.
    /// </summary>
    internal static readonly string HistoryTableAsOfSql = HistoryTableAsOfSqlFor("""
        plan_id, collection_time, execution_count,
               CAST(avg_duration_us AS double precision) / 1000.0,
               CAST(avg_cpu_time_us AS double precision) / 1000.0,
               first_execution_time, last_execution_time, is_forced_plan,
               CAST(avg_logical_io_reads AS double precision), CAST(avg_logical_io_writes AS double precision), CAST(avg_rowcount AS double precision),
               CAST(avg_query_max_used_memory AS double precision) * 8.0 / 1024.0, CAST(max_dop AS bigint), CAST(force_failure_count AS bigint), last_force_failure_reason, runtime_stats_interval_id, from_after_end
        """,
        "avg_logical_io_reads", "avg_logical_io_writes", "avg_rowcount", "avg_query_max_used_memory", "max_dop", "force_failure_count", "last_force_failure_reason");

    /// <summary>
    /// <see cref="HistoryTableAsOfSql"/> with the select list left to the caller (#13005), as <see cref="HistoryTableFromWhere"/> leaves it for
    /// the plain table read. <paramref name="moreColumns"/> are the snapshot columns the list names beyond the history's own.
    /// </summary>
    internal static string HistoryTableAsOfSqlFor(string selectList, params string[] moreColumns)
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
                ) AS covers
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
            AND   (r.found OR (NOT c.covers AND w.first_execution_time <= $5))
        )
        SELECT {{selectList}}
        FROM (
            SELECT plan_id, collection_time, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time,
                   is_forced_plan, runtime_stats_interval_id, execution_type_desc, replica_role{{more}}, FALSE AS from_after_end
        """ + "\n" + HistoryTableFromWhere + $$"""

            UNION ALL
            SELECT plan_id, collection_time, execution_count, avg_duration_us, avg_cpu_time_us, first_execution_time, last_execution_time,
                   is_forced_plan, runtime_stats_interval_id, execution_type_desc, replica_role{{more}}, from_after_end
            FROM asof_late
        ) AS served
        """ + " " + HistoryOrder;
    }

    internal readonly record struct HistoryRow(
        long PlanId, DateTime CollectionTime, long ExecutionCount, double? AvgDurationMs, double? AvgCpuMs,
        DateTime? FirstExecutionTime, DateTime? LastExecutionTime, bool IsForcedPlan, long? IntervalId = null, bool FromAfterEnd = false,
        double? AvgReads = null, double? AvgWrites = null, double? AvgRows = null, double? AvgMemoryMb = null, long? MaxDop = null,
        long? ForceFailures = null, string? ForceFailureReason = null);

    /// <summary>The intervals of <paramref name="rows"/> that stand on a table row collected after the as-of end.</summary>
    internal static int CountAsOfAfterEnd(IEnumerable<HistoryRow> rows) =>
        rows.Where(r => r.FromAfterEnd).Select(r => r.IntervalId).Distinct().Count();

    internal sealed record PlanTotals(
        long PlanId, long ExecutionCount, double? AvgDurationMs, double TotalDurationMs, double? AvgCpuMs, double TotalCpuMs,
        DateTime? FirstExecutionTime, DateTime? LastExecutionTime, bool IsForcedPlan,
        double? AvgReads = null, double? AvgWrites = null, double? AvgRows = null, double? AvgMemoryMb = null, long? MaxDop = null,
        long? ForceFailures = null, string? ForceFailureReason = null);

    /// <summary>One point of the per-interval series, as the answer writes it.</summary>
    internal sealed record HistoryPoint(
        [property: JsonPropertyName("collection_time")] string CollectionTime,
        [property: JsonPropertyName("plan_id")] long PlanId,
        [property: JsonPropertyName("execution_count")] long ExecutionCount,
        [property: JsonPropertyName("avg_duration_ms")] double? AvgDurationMs,
        [property: JsonPropertyName("avg_cpu_ms")] double? AvgCpuMs,
        [property: JsonPropertyName("avg_logical_reads")] double? AvgReads = null,
        [property: JsonPropertyName("avg_rows")] double? AvgRows = null);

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
                g.Min(r => r.FirstExecutionTime), g.Max(r => r.LastExecutionTime), g.Any(r => r.IsForcedPlan),
                Weighted(g, r => r.AvgReads), Weighted(g, r => r.AvgWrites), Weighted(g, r => r.AvgRows), Weighted(g, r => r.AvgMemoryMb),
                g.Max(r => r.MaxDop), g.Max(r => r.ForceFailures), g.Max(r => r.ForceFailureReason));
        }).ToList();

    /* Execution-weighted over the rows that hold the figure, so a NULL is not read as 0. */
    private static double? Weighted(IEnumerable<HistoryRow> rows, Func<HistoryRow, double?> value)
    {
        var held = rows.Where(r => value(r) is not null).ToList();
        var executions = held.Sum(r => r.ExecutionCount);
        return executions > 0 ? held.Sum(r => r.ExecutionCount * value(r)!.Value) / executions : null;
    }

    /// <summary>
    /// One row per (plan_id, collection_time), oldest first and by plan within an instant (#5300). Outcomes, replica roles and intervals stored at the
    /// same instant are folded as <see cref="FoldPlans"/> folds a plan (execution-weighted), so a line never runs vertically. The order does not
    /// depend on <paramref name="rows"/>.
    /// </summary>
    internal static List<HistoryRow> FoldPoints(IEnumerable<HistoryRow> rows) =>
        rows.GroupBy(r => (r.PlanId, r.CollectionTime))
            .OrderBy(g => g.Key.CollectionTime).ThenBy(g => g.Key.PlanId)
            .Select(g =>
            {
                var members = g.ToList();
                if (members.Count == 1) return members[0];
                var p = FoldPlans(members)[0];
                return new HistoryRow(p.PlanId, g.Key.CollectionTime, p.ExecutionCount, p.AvgDurationMs, p.AvgCpuMs, p.FirstExecutionTime, p.LastExecutionTime, p.IsForcedPlan,
                    AvgReads: p.AvgReads, AvgRows: p.AvgRows);
            }).ToList();

    /// <summary>
    /// A millisecond figure as the answer writes it: three places, the whole microseconds Query Store stores. A weighted average or a sum of doubles
    /// would otherwise carry digits past the microsecond.
    /// </summary>
    internal static double? WholeMicroseconds(double? milliseconds) => milliseconds is double value ? Math.Round(value, 3) : null;

    /// <summary>An average of reads as the answer writes it: three places, or two significant digits when it is smaller, so it is not sent as 0.</summary>
    private static double? AverageReads(double? reads) => TrendPayloads.RoundRate(reads, 3);

    /// <summary>
    /// The series for the plans the answer lists (#5300): rows of any other plan are dropped BEFORE the points are built,
    /// so a plan the answer cuts never uses up the point cap, and the points come out in one fixed order.
    /// </summary>
    internal static List<HistoryPoint> BuildPoints(IEnumerable<HistoryRow> rows, IEnumerable<long> keptPlanIds)
    {
        var kept = keptPlanIds.ToHashSet();
        return FoldPoints(rows.Where(r => kept.Contains(r.PlanId)))
            .Select(r => new HistoryPoint(McpHelpers.FormatUtcInstant(r.CollectionTime), r.PlanId, r.ExecutionCount, WholeMicroseconds(r.AvgDurationMs), WholeMicroseconds(r.AvgCpuMs), AverageReads(r.AvgReads), WholeMicroseconds(r.AvgRows)))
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
                reader.FieldCount > 16 && !reader.IsDBNull(15) ? reader.GetInt64(15) : null,
                reader.FieldCount > 16 && !reader.IsDBNull(16) && reader.GetBoolean(16),
                reader.IsDBNull(8) ? null : reader.GetDouble(8), reader.IsDBNull(9) ? null : reader.GetDouble(9),
                reader.IsDBNull(10) ? null : reader.GetDouble(10), reader.IsDBNull(11) ? null : reader.GetDouble(11),
                reader.IsDBNull(12) ? null : reader.GetInt64(12), reader.IsDBNull(13) ? null : reader.GetInt64(13),
                reader.IsDBNull(14) ? null : reader.GetString(14)));
        }

        return rows;
    }

    /// <summary>
    /// The grid's tier choice (#5300): the pre-check and gate of <c>DarlingDataReader.TryGetQueryStoreTopFromTableAsync</c> in one
    /// read-only REPEATABLE READ transaction, so decision and read see one snapshot. The window's end is the gate's
    /// literal end, because before <c>applied_through</c> the table's newest snapshot can sit past it. Null when the
    /// gate says raw or the read fails, and the failure is thrown when raw holds none of the window (#13010).
    /// Cancellation propagates.
    /// </summary>
    internal static Task<(List<HistoryRow> Rows, QueryStoreIntervalWide.WideReadPlan Plan)?> TryReadFromTableAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, long queryId, DateTime start, DateTime end, CancellationToken cancellationToken) =>
        TryReadFromTableAsync(postgres, serverId, databaseName, queryId, start, end, HistoryTableSql, ReadRowsAsync, cancellationToken, HistoryTableAsOfSql);

    /// <summary>
    /// The tier choice with the row shape and select list left to the caller (#5632): <c>get_plan_force_precheck</c> reads the same table under the
    /// same gate. <paramref name="tableSql"/> takes $1 to $5 as <see cref="HistoryTableSql"/> does.
    /// #11340: a caller that passes <paramref name="asOfTableSql"/> handles an end before the applied point itself. Without it such an end reads
    /// raw, so a later snapshot never enters an as-of answer.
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
                if (plan.DecisionError is { } decisionError)
                {
                    await QueryStoreIntervalWide.ThrowIfRawHoldsNoneOnConnectionAsync(decisionError, connection, transaction, [serverId], end, McpCommandDeadlines.ReadSeconds, cancellationToken);
                    ReadScope.Note(ReadFallback.GateFailed);
                }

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
            await QueryStoreIntervalWide.ThrowIfRawHoldsNoneAsync(ex, postgres, [serverId], end, McpCommandDeadlines.ReadSeconds, cancellationToken);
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
    /// The facts of the query in the named database (#6598), standing forces first, so a removed force never pushes a standing one out of the
    /// <see cref="MaxPlans"/> cap. Facts of other databases are dropped: a blank database_name widens the read to every database and the same
    /// plan_id can be forced in two of them.
    /// </summary>
    internal static List<ForcedPlanFact> PickForces(IEnumerable<ForcedPlanFact> facts, string databaseName, long queryId) =>
        facts.Where(f => f.QueryId == queryId && string.Equals(f.DatabaseName, databaseName, StringComparison.Ordinal))
            .OrderBy(f => f.State == ForcedPlanState.Removed ? 1 : 0).ThenBy(f => f.PlanId)
            .Take(MaxPlans).ToList();

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_query_history"), Description(
        "One Query Store query's history, plan by plan: per-plan totals and averages, plus a per-interval series. window_truncated marks a history floor. <<GUIDE>>" +
        "Each plan carries executions, duration, CPU, reads, writes, rows, memory, DOP and force failures. " +
        "Per-plan averages are execution-weighted (total over executions), so they can differ from get_query_store_top, which averages the interval averages. " +
        "Outcomes (Regular, Aborted, Exception) and replica roles are combined, execution-weighted, into one value per plan and collection time. " +
        "Reads the raw tier, or the per-interval table (kept 10 days) past raw retention, by get_query_store_top's own rule, so it covers what that grid does; effective_start is where complete history begins. " +
        "points keeps the newest 150 of the listed plans (points_truncated) and plans the 20 longest by total duration (plans_truncated). " +
        "Every plan of the query forced in its database's newest forced-plan capture is listed (forced_state: WORKING, NOT_EXERCISED, IGNORED, FAILING or UNKNOWN_PLAN_NOT_COLLECTED; get_forced_plans explains the states), even with no executions in the window. " +
        "A force removed in the window is listed too, as forced_state REMOVED, after the standing forces in forced_plans; it does not make is_forced_plan true, which means forced when sampled or standing now. " +
        "A REMOVED entry has runs_read false and null run fields (forced_plan, variant_plans, other_plans, unknown_plans): its runs are not read, so null means not measured, not zero runs. The plans list has the plan's own executions. " +
        "is_forced_plan true with forced_state null: when forced_plans_status is ok, no force is in the capture at all; when it is no_capture_in_window or unavailable, the force state is unknown. " +
        "With an as_of before the interval table's applied point the table answers for the intervals it collected by then and the raw tier for the rest; truncation_note counts an interval whose snapshot as of that time is no longer kept, which the table answers with its newest snapshot (its figures can include runs after as_of). " +
        "Each forced_plans entry also lists variant_plans (plans SQL Server compiled to run the force, which count as the forced plan running) and plan_guide (a plan guide that covers the query), as get_forced_plans does. " +
        "detail=snapshots returns snapshots instead of plans and points: one row per stored snapshot, newest first, with every figure the desktop history grid has, paged by limit and offset. " +
        "Snapshots are not folded per interval: an interval that was still open appears again with a higher execution_count, told apart by first_execution_time, so never sum execution_count across rows. They are read from the raw tier only.")]
    public static Task<string> GetQueryStoreQueryHistory(
        NpgsqlDataSource postgres,
        [Description("The database_name from get_query_store_top.")] string database_name,
        [Description("The query_id (an integer) from get_query_store_top. Not query_hash: get_query_store_top returns both.")] long query_id,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history ending at as_of (default 24).")] int hours_back = 24,
        [Description("Window end, ISO 8601 UTC. Default: now.")] string? as_of = null,
        [Description("plans (default) or snapshots.")] string? detail = null,
        [Description("Snapshot rows to return, for detail=snapshots (default 200).")] int limit = 200,
        [Description("Snapshot rows to skip, newest first, for detail=snapshots.")] int offset = 0,
        CancellationToken cancellationToken = default)
        => ReadHistoryAsync(postgres, database_name, query_id, server_name, hours_back, as_of, detail, limit, offset, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>#12805: the read behind the tool. A null budget leaves the snapshot page uncut (the web grid).</summary>
    internal static async Task<string> ReadHistoryAsync(
        NpgsqlDataSource postgres, string database_name, long query_id, string? server_name, int hours_back, string? as_of,
        string? detail, int limit, int offset, int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        var snapshots = string.Equals(detail, "snapshots", StringComparison.OrdinalIgnoreCase);
        if (!snapshots && !string.IsNullOrEmpty(detail) && !string.Equals(detail, "plans", StringComparison.OrdinalIgnoreCase))
            return McpHelpers.Refusal("detail", $"Invalid detail value '{detail}'. Use plans or snapshots.");
        var pageRefusal = McpHelpers.ValidateTop(limit)
            ?? (offset < 0 ? McpHelpers.Refusal("offset", $"Invalid offset value '{offset}'. Must be 0 or more.") : null);
        if (pageRefusal != null) return pageRefusal;

        try
        {
            if (snapshots)
                return await ReadSnapshotsAsync(postgres, resolved.ServerId, resolved.DisplayName, database_name, query_id, hours_back, start, windowEnd,
                    limit, offset, responseByteBudget, cancellationToken);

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
            McpWindowNotice emptyNotice;
            if (table is { } tableServed)
            {
                effectiveStart = tableServed.Plan.ReadStart;
                truncated = RawWindowFloor.IsTruncated(effectiveStart, start);
                emptyNotice = new McpWindowNotice(
                    McpHelpers.FormatEffectiveStart(effectiveStart), truncated,
                    truncated ? DarlingMcpDataTools.QueryStoreTableNote(effectiveStart, tableServed.Plan.StartBound) : null);
            }
            else
            {
                var floor = await DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
                effectiveStart = RawWindowFloor.EffectiveStart(floor, start);
                truncated = RawWindowFloor.IsTruncated(floor, start);
                emptyNotice = DarlingMcpWindowNotice.Build(floor, start, "query_store_stats", emptyAnswer: true);
            }

            /* #5632: the forced plans of this query, read apart from the history rows (HistorySql and HistoryTableSql are unchanged), so a forced
               plan that never ran in the window still appears. */
            var forced = await TryReadForcedPlansAsync(postgres, resolved.ServerId, database_name, query_id, start, windowEnd, cancellationToken);

            if (rows.Count == 0 && forced.Facts.Count == 0)
            {
                /* #12948: "no history" is a claim about the whole range, so the collector's runs over it are asked. */
                var watched = await DarlingMcpWindowNotice.JudgeQueryStoreAsync(
                    postgres, resolved.ServerId, start, windowEnd, heldElsewhere: table is not null, cancellationToken, table?.Plan.ReadStart);
                /* An all-clear covers what the store holds too, also when the runs stored nothing and left no row to start from. */
                emptyNotice = (watched.IsAllClear ? DarlingMcpWindowNotice.Build(start, start, "query_store_stats", emptyAnswer: true) : emptyNotice).Judged(watched, windowEnd);
                /* #7167: an offline server's empty window answers unavailable, as the get_pg_* reads do. */
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken)
                    ?? McpHelpers.Status("empty",
                        $"No Query Store history for query_id {query_id} in database '{database_name}' in the {hours_back}-hour window searched."
                        + (emptyNotice.WatchSentence is { } unwatched ? " " + unwatched : ""),
                        emptyNotice.AsHints()), cancellationToken, start);
            }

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
                    avg_logical_reads = AverageReads(p.AvgReads),
                    avg_logical_writes = WholeMicroseconds(p.AvgWrites),
                    avg_rows = WholeMicroseconds(p.AvgRows),
                    avg_memory_mb = WholeMicroseconds(p.AvgMemoryMb),
                    max_dop = p.MaxDop,
                    force_failure_count = p.ForceFailures,
                    last_force_failure_reason = p.ForceFailureReason,
                    first_execution_time = McpHelpers.FormatUtcInstant(p.FirstExecutionTime),
                    last_execution_time = McpHelpers.FormatUtcInstant(p.LastExecutionTime),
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

    /// <summary>
    /// #12805: the desktop history grid's read (ViewerDataService.QueryStoreHistorySql), newest first and paged. Not folded per interval: an
    /// interval that was still open appears again with a higher execution_count. $1 server_id, $2 database_name, $3 query_id, $4/$5 window
    /// (naive UTC), $6 limit, $7 offset.
    /// </summary>
    internal const string SnapshotSql = """
        SELECT
            collection_time,
            execution_count,
            CAST(avg_duration_us AS double precision) / 1000.0 AS avg_duration_ms,
            CAST(avg_cpu_time_us AS double precision) / 1000.0 AS avg_cpu_time_ms,
            CAST(avg_logical_io_reads AS double precision) AS avg_logical_reads,
            CAST(avg_logical_io_writes AS double precision) AS avg_logical_writes,
            CAST(avg_physical_io_reads AS double precision) AS avg_physical_reads,
            CAST(avg_rowcount AS double precision) AS avg_rowcount,
            last_execution_time,
            min_dop,
            max_dop,
            execution_type_desc,
            first_execution_time,
            module_name,
            CAST(avg_num_physical_io_reads AS double precision) AS avg_num_physical_reads,
            CAST(min_num_physical_io_reads AS double precision) AS min_num_physical_reads,
            CAST(max_num_physical_io_reads AS double precision) AS max_num_physical_reads,
            CAST(avg_clr_time_us AS double precision) / 1000.0 AS avg_clr_time_ms,
            CAST(min_clr_time_us AS double precision) / 1000.0 AS min_clr_time_ms,
            CAST(max_clr_time_us AS double precision) / 1000.0 AS max_clr_time_ms,
            CAST(avg_log_bytes_used AS double precision) / 1048576.0 AS avg_log_mb,
            CAST(min_log_bytes_used AS double precision) / 1048576.0 AS min_log_mb,
            CAST(max_log_bytes_used AS double precision) / 1048576.0 AS max_log_mb,
            plan_id,
            CAST(min_duration_us AS double precision) / 1000.0 AS min_duration_ms,
            CAST(max_duration_us AS double precision) / 1000.0 AS max_duration_ms,
            CAST(min_cpu_time_us AS double precision) / 1000.0 AS min_cpu_time_ms,
            CAST(max_cpu_time_us AS double precision) / 1000.0 AS max_cpu_time_ms,
            CAST(min_logical_io_reads AS double precision) AS min_logical_reads,
            CAST(max_logical_io_reads AS double precision) AS max_logical_reads,
            CAST(min_logical_io_writes AS double precision) AS min_logical_writes,
            CAST(max_logical_io_writes AS double precision) AS max_logical_writes,
            CAST(min_physical_io_reads AS double precision) AS min_physical_reads,
            CAST(max_physical_io_reads AS double precision) AS max_physical_reads,
            CAST(min_rowcount AS double precision) AS min_rowcount,
            CAST(max_rowcount AS double precision) AS max_rowcount,
            CAST(avg_query_max_used_memory AS double precision) * 8.0 / 1024.0 AS avg_memory_mb,
            CAST(min_query_max_used_memory AS double precision) * 8.0 / 1024.0 AS min_memory_mb,
            CAST(max_query_max_used_memory AS double precision) * 8.0 / 1024.0 AS max_memory_mb,
            CAST(avg_tempdb_space_used AS double precision) * 8.0 / 1024.0 AS avg_tempdb_mb,
            CAST(min_tempdb_space_used AS double precision) * 8.0 / 1024.0 AS min_tempdb_mb,
            CAST(max_tempdb_space_used AS double precision) * 8.0 / 1024.0 AS max_tempdb_mb,
            plan_type,
            is_forced_plan,
            force_failure_count,
            last_force_failure_reason,
            plan_forcing_type,
            compatibility_level,
            query_hash,
            query_plan_hash,
            runtime_stats_interval_id,
            replica_role
        FROM query_store_stats
        WHERE server_id = $1
        AND   database_name = $2
        AND   query_id = $3
        AND   collection_time > $4
        AND   collection_time <= $5
        ORDER BY collection_time DESC, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
        LIMIT $6 OFFSET $7
        """;

    private static async Task<string> ReadSnapshotsAsync(
        NpgsqlDataSource postgres, int serverId, string displayName, string databaseName, long queryId, int hoursBack, DateTime start, DateTime windowEnd,
        int limit, int offset, int? responseByteBudget, CancellationToken cancellationToken)
    {
        var rows = new List<Dictionary<string, object?>>();
        await using (var command = postgres.CreateCommand(SnapshotSql))
        {
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(databaseName);
            command.Parameters.AddWithValue(queryId);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified));
            /* One over the page, so truncated is known and not guessed from a full page. */
            command.Parameters.AddWithValue(limit + 1);
            command.Parameters.AddWithValue(offset);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var row = new Dictionary<string, object?>(reader.FieldCount + 2);
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    var value = reader.IsDBNull(i) ? null : reader.GetValue(i);
                    var name = reader.GetName(i);
                    row[name] = value switch
                    {
                        DateTime time => McpHelpers.FormatUtcInstant(time),
                        double reads when name.StartsWith("avg_", StringComparison.Ordinal) && name.EndsWith("_reads", StringComparison.Ordinal) => AverageReads(reads),
                        double number => WholeMicroseconds(number),
                        _ => value,
                    };
                }

                var executions = row["execution_count"] is { } count ? Convert.ToDouble(count, CultureInfo.InvariantCulture) : (double?)null;
                row["total_duration_ms"] = row["avg_duration_ms"] is double duration && executions is { } d ? WholeMicroseconds(duration * d) : null;
                row["total_cpu_ms"] = row["avg_cpu_time_ms"] is double cpu && executions is { } c ? WholeMicroseconds(cpu * c) : null;
                rows.Add(row);
            }
        }

        ReadScope.NoteSource(ReadScope.SourceRaw);
        var floor = await DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, serverId, start, windowEnd, cancellationToken);
        var more = rows.Count > limit;
        if (more) rows.RemoveAt(rows.Count - 1);

        if (rows.Count == 0)
            return await DarlingServerOfflineNote.EmptyAsync(postgres, serverId, displayName, windowEnd,
                await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, displayName, "query_store", cancellationToken)
                ?? McpHelpers.Status("empty",
                    offset > 0
                        ? $"No more snapshots at offset {offset} for query_id {queryId} in database '{databaseName}' in the {hoursBack}-hour window searched."
                        : "No snapshots are stored for this query in this window.",
                    DarlingMcpWindowNotice.Build(floor, start, "query_store_stats", emptyAnswer: true).AsHints()), cancellationToken, start);

        var reply = JsonSerializer.Serialize(new
        {
            database_name = databaseName,
            query_id = queryId,
            effective_start = McpHelpers.FormatEffectiveStart(RawWindowFloor.EffectiveStart(floor, start)),
            window_truncated = RawWindowFloor.IsTruncated(floor, start),
            offset,
            snapshots_returned = rows.Count,
            truncated = more,
            snapshots = rows
        }, McpHelpers.JsonOptions);

        return responseByteBudget is int budget
            ? McpResponseBudget.CapOffsetReply(reply, "snapshots", "newest first", "snapshots", "limit", offset, McpResponseBudget.AsOfArgument(windowEnd),
                (payload, kept, inScope) =>
                {
                    payload["snapshots_returned"] = kept;
                    payload["truncated"] = more || kept < inScope;
                }, budget)
            : reply;
    }
}
