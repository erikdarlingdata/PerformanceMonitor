/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /// <summary>
    /// #11356: <see cref="ProcedureStatsSql"/>'s figures with the middle whole hours <c>[$4, $5)</c> read from
    /// <c>collect.procedure_stats_io_hourly</c> and the two edges read from raw: <c>[$2, $4)</c> and <c>[$5, $3]</c>. The rollup keeps the
    /// sums of the rows with a measured interval, the population <see cref="ProcedureStatsSql"/> reads, per procedure and hour, so the grouping
    /// by name after the union gives the same sums and the same names. The statement runs only after the count guard proved the hours
    /// (<see cref="PlanProcedureStatsMidAsync"/>).
    /// </summary>
    public const string ProcedureStatsHourlyEdgesSql = @"
SELECT
    COUNT(g.object_name) AS distinct_procs,
    SUM(g.executions) AS total_executions,
    SUM(g.cpu_time_us) AS total_cpu_time_us,
    SUM(g.elapsed_time_us) AS total_elapsed_time_us,
    SUM(g.logical_reads) AS total_logical_reads
FROM
(
    SELECT
        u.object_name,
        SUM(u.executions) AS executions,
        SUM(u.cpu_time_us) AS cpu_time_us,
        SUM(u.elapsed_time_us) AS elapsed_time_us,
        SUM(u.logical_reads) AS logical_reads
    FROM
    (
        SELECT object_name, delta_execution_count AS executions, delta_worker_time AS cpu_time_us,
               delta_elapsed_time AS elapsed_time_us, delta_logical_reads AS logical_reads
        FROM procedure_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time < $4
        AND   sample_interval_seconds IS DISTINCT FROM 0
        UNION ALL
        SELECT object_name, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads
        FROM procedure_stats
        WHERE server_id = $1
        AND   collection_time >= $5
        AND   collection_time <= $3
        AND   sample_interval_seconds IS DISTINCT FROM 0
        UNION ALL
        SELECT object_name, execution_count_sum, worker_time_sum, elapsed_time_sum, logical_reads_sum
        FROM collect.procedure_stats_io_hourly
        WHERE server_id = $1
        AND   bucket >= $4
        AND   bucket < $5
    ) AS u
    GROUP BY u.object_name
) AS g";

    /// <summary>The shortest middle worth the guard's three catalog reads and its statement: a shorter one is a read of a few thousand raw rows.</summary>
    internal static readonly TimeSpan ProcedureStatsMinMid = TimeSpan.FromHours(2);

    /// <summary>
    /// The guard's own server-side deadline. The raw read it protects is under a second on the busiest field store, so a guard that has not
    /// answered in this long is no cheaper than the read, and the read stays on raw.
    /// </summary>
    internal const int ProcedureStatsGuardSeconds = 3;

    /// <summary>The schema version, whether the io hourly and its sample-count child exist, and the io hourly's watermark when it is a continuous aggregate.</summary>
    private const string ProcedureStatsMidProbeSql = @"
SELECT COALESCE((SELECT MAX(version) FROM darling_schema_version), 0),
       to_regclass('collect.procedure_stats_io_hourly') IS NOT NULL,
       to_regclass('collect.' || $1) IS NOT NULL";

    /// <summary>
    /// #11356: the middle whole hours of the window that <c>procedure_stats_io_hourly</c> may answer, or null to read raw alone.
    /// The mid runs from the first whole hour at or after the window's start to the last whole hour at or before its end, and stops at
    /// the rollup's materialization watermark, so an hour the rollup has not built reads raw with the edge after it. It is trusted only
    /// when the count guard dashboards run (<see cref="IntervalRollupCountGuard.SqlForBound"/>, the bound form of
    /// <see cref="IntervalRollupCountGuard.SqlFor(string, bool, bool, string, bool)"/>, over the io hourly
    /// and its sample-count child, one row per hour, <see cref="IoHourlySampleCounts"/>) proves that the rollup holds every raw row the hour
    /// ledger counted, hour by hour, in the same snapshot as the read. The plain form of the guard sums every rollup row of the window, which
    /// costs more than the raw read it would protect, so a store without the child (below its rung, or not yet created) reads raw. A guard
    /// that fails, covers too little of the window, times out or faults reads raw too: the window is the same and the figures are the same, only
    /// slower. A fault is undone to its savepoint so the read still runs in the snapshot. The caller owns <paramref name="snapshot"/>.
    /// </summary>
    private async Task<(DateTime Start, DateTime End)?> PlanProcedureStatsMidAsync(
        NpgsqlConnection connection, NpgsqlTransaction snapshot, int serverId, DateTime start, DateTime end, AnalysisContext context)
    {
        /* #11356: the route this read takes, with why and how long the choice took, goes on the call's timeline. One note per read, at
           whichever way out it leaves by. A choice that throws leaves no note: the fact's own catch reports it. */
        var checkStart = Stopwatch.GetTimestamp();
        var trace = new GuardTrace();
        var (mid, rawReason) = await ChooseProcedureStatsMidAsync(connection, snapshot, serverId, start, end, context, trace);
        NoteRoute(
            context, CollectionFailure.FamilyOf(nameof(CollectProcedureStatsFactsAsync)), null,
            mid is null ? ReadRoute.Raw : ReadRoute.Rollup, rawReason, checkStart, trace.Ms);
        return mid;
    }

    /// <summary>The count guard's own time, for the route note, which the choice cannot return from its catch.</summary>
    private sealed class GuardTrace
    {
        public long? Ms { get; set; }
        public long StartedAt { get; set; }
    }

    private async Task<((DateTime Start, DateTime End)? Mid, string? RawReason)> ChooseProcedureStatsMidAsync(
        NpgsqlConnection connection, NpgsqlTransaction snapshot, int serverId, DateTime start, DateTime end, AnalysisContext context, GuardTrace trace)
    {
        var midStart = start.Date.AddHours(start.Hour);
        if (midStart < start)
        {
            midStart = midStart.AddHours(1);
        }

        var midEnd = end.Date.AddHours(end.Hour);
        if (midEnd - midStart < ProcedureStatsMinMid)
        {
            return (null, ReadRoute.NoWholeHourSpan);
        }

        const string savepoint = "SAVEPOINT procedure_stats_mid";
        await ExecuteInSnapshotAsync(connection, snapshot, savepoint, context);
        try
        {
            var child = IntervalRollupCountGuard.SampleCountViewFor("procedure_stats", TimescaleSupport.ProcedureStatsIoHourlyView);
            int version;
            bool hasIo;
            bool hasChild;
            await using (var probe = new NpgsqlCommand(ProcedureStatsMidProbeSql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                probe.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = child });
                await using var reader = await probe.ExecuteReaderAsync(context.CancellationToken);
                await reader.ReadAsync(context.CancellationToken);
                version = Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
                hasIo = reader.GetBoolean(1);
                hasChild = reader.GetBoolean(2);
            }

            /* The ledger exists from its rung and the child from the io hourly's. Without either the proof cannot be made cheaply. */
            if (version < IntervalRollupCountGuard.RungVersionFor("procedure_stats")
                || version < IntervalRollupCountGuard.SampleCountRungVersionFor("procedure_stats", TimescaleSupport.ProcedureStatsIoHourlyView))
            {
                return (null, ReadRoute.RungTooOld);
            }

            if (!hasIo)
            {
                return (null, ReadRoute.RollupMissing);
            }

            if (!hasChild)
            {
                return (null, ReadRoute.ChildMissing);
            }

            DateTime? watermark;
            await using (var mark = new NpgsqlCommand(RollupMaterializationWatermark.WatermarkSql(TimescaleSupport.ProcedureStatsIoHourlyView), connection, snapshot)
            { CommandTimeout = FactCommandTimeoutSeconds })
            {
                watermark = await mark.ExecuteScalarAsync(context.CancellationToken) as DateTime?;
            }

            if (watermark is not DateTime built)
            {
                return (null, ReadRoute.Unbuilt);
            }

            var builtHour = built.Date.AddHours(built.Hour);
            if (builtHour < midEnd)
            {
                midEnd = builtHour;
            }

            if (midEnd - midStart < ProcedureStatsMinMid)
            {
                return (null, ReadRoute.Unbuilt);
            }

            /* #11356: the guard's time counts from here, so a guard that hits its own timeout also reports a real time from the catch. */
            trace.StartedAt = Stopwatch.GetTimestamp();
            await ExecuteInSnapshotAsync(connection, snapshot, FormattableString.Invariant($"SET LOCAL statement_timeout = '{ProcedureStatsGuardSeconds}s'"), context);
            await ExecuteInSnapshotAsync(connection, snapshot, "SET LOCAL plan_cache_mode = force_custom_plan", context);
            /* #11356: the guard reads the child's mark and the pending hours through subqueries, which TimescaleDB cannot exclude chunks
               by at plan time, so the planner opened every compressed chunk of the rollup before the read ran. One small gate statement
               reads both in this snapshot and the guard takes them as parameters ($4, $5), so its plan names only the window's chunks.
               A custom plan keeps the planner on the bound values. The guard's time covers the gate and the guard together. */
            DateTime boundMark;
            DateTime[] pendingHours;
            var gateSql = IntervalRollupCountGuard.BoundGateSql("procedure_stats", TimescaleSupport.ProcedureStatsIoHourlyView);
            await using (var gate = new NpgsqlCommand(gateSql, connection, snapshot) { CommandTimeout = ProcedureStatsGuardSeconds + 5 })
            {
                gate.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = midStart });
                gate.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = midEnd });
                await using var gateReader = await gate.ExecuteReaderAsync(context.CancellationToken);
                await gateReader.ReadAsync(context.CancellationToken);
                boundMark = gateReader.GetFieldValue<DateTime>(0);
                pendingHours = gateReader.GetFieldValue<DateTime[]>(1);
            }

            long mismatches;
            var guardSql = IntervalRollupCountGuard.SqlForBound("procedure_stats", false, TimescaleSupport.ProcedureStatsIoHourlyView, byResolvedIds: true);
            await using (var guard = new NpgsqlCommand(guardSql, connection, snapshot) { CommandTimeout = ProcedureStatsGuardSeconds + 5 })
            {
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = midStart });
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = midEnd });
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = new[] { serverId } });
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = boundMark });
                guard.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = pendingHours });
                mismatches = Convert.ToInt64(await guard.ExecuteScalarAsync(context.CancellationToken), System.Globalization.CultureInfo.InvariantCulture);
            }

            trace.Ms = (long)Stopwatch.GetElapsedTime(trace.StartedAt).TotalMilliseconds;
            await ExecuteInSnapshotAsync(connection, snapshot, "SET LOCAL statement_timeout = DEFAULT", context);
            await ExecuteInSnapshotAsync(connection, snapshot, "SET LOCAL plan_cache_mode = DEFAULT", context);
            return mismatches == 0 ? ((midStart, midEnd), null) : (null, ReadRoute.GuardFailed);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* #11356: a guard that ran into its own deadline (the server's statement timeout, or the command's) is told from one that
               threw something else, because the first says the rollup is slow and the second says it is broken. */
            trace.Ms ??= trace.StartedAt is 0 ? null : (long)Stopwatch.GetElapsedTime(trace.StartedAt).TotalMilliseconds;
            var reason = GuardFailureReason(ex);
            /* The proof could not be made, so the read takes raw, which answers the same figures. The undo keeps the snapshot usable; if
               it fails too the transaction cannot be trusted and the failure propagates to the fact's own catch. */
            ReportCollectionFailure(ex, context, record: false); /* #2826: logged with its classified reason, and not recorded, because the fact still reads raw and is whole */
            await ExecuteInSnapshotAsync(connection, snapshot, "ROLLBACK TO SAVEPOINT procedure_stats_mid", context);
            return (null, reason);
        }
    }

    /// <summary>
    /// #11356: the route reason for a count guard that threw. The server's statement timeout (query_canceled) and the command's own timeout
    /// say the rollup was slow. Anything else says it was broken.
    /// </summary>
    internal static string GuardFailureReason(Exception ex) =>
        ex is PostgresException { SqlState: PostgresErrorCodes.QueryCanceled } || ex is NpgsqlException { InnerException: TimeoutException }
            ? ReadRoute.GuardTimedOut
            : ReadRoute.GuardFaulted;

    private static async Task ExecuteInSnapshotAsync(NpgsqlConnection connection, NpgsqlTransaction snapshot, string sql, AnalysisContext context)
    {
        await using var command = new NpgsqlCommand(sql, connection, snapshot) { CommandTimeout = FactCommandTimeoutSeconds };
        await command.ExecuteNonQueryAsync(context.CancellationToken);
    }
}
