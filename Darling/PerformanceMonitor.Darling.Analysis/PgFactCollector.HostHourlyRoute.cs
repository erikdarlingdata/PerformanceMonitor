/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /// <summary>
    /// #11356: the whole hours of the analysis window the hourly host rollup (<c>query_stats_host_hourly</c>) may serve a query fact read, or null
    /// to read raw alone: too few whole hours, no rollup, or an hour not held whole (<see cref="QueryStatsHostHourly.UsableMidAsync"/> names the rules).
    /// Run it on the read's own repeatable-read transaction, with the read's statement, so a build or late row cannot change what it answered.
    /// </summary>
    private static async Task<(DateTime MidStart, DateTime MidEnd)?> UsableHostHourlyMidAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, AnalysisContext context, string family, string? read,
        long? schedulerLimit = null)
    {
        var checkStart = Stopwatch.GetTimestamp();
        if (QueryStatsHostHourly.PlanMid(AsNaive(context.TimeRangeStart), AsNaive(context.TimeRangeEnd), DateTime.UtcNow) is not var (midStart, planned))
        {
            NoteRoute(context, family, read, ReadRoute.Raw, ReadRoute.NoWholeHourSpan, checkStart);
            return null;
        }

        var choice = await QueryStatsHostHourly.ChooseMidAsync(
            connection, transaction, context.ServerId, midStart, planned, FactCommandTimeoutSeconds, context.CancellationToken);
        if (choice.Mid is null)
        {
            NoteRoute(context, family, read, ReadRoute.Raw, choice.Reason switch
            {
                QueryStatsHostHourly.NoMidReason.RollupMissing => ReadRoute.RollupMissing,
                QueryStatsHostHourly.NoMidReason.HoleInSpan => ReadRoute.HoleInSpan,
                _ => ReadRoute.Unbuilt
            }, checkStart);
        }
        else if (schedulerLimit is { } limit && await HostHourlyMaxDopAsync(connection, transaction, context, choice.Mid.Value) > limit)
        {
            NoteRoute(context, family, read, ReadRoute.Raw, ReadRoute.MaxDopAboveSchedulers, checkStart);
            return null;
        }
        else
        {
            NoteRoute(context, family, read, ReadRoute.Rollup, null, checkStart);
        }

        return choice.Mid;
    }

    /// <summary>
    /// #11356: records the route a family's read took on the call's timeline, with the time the route decision took counted from
    /// <paramref name="checkStartTimestamp"/>. A pass with no timeline (the scheduled pass) records nothing.
    /// </summary>
    private static void NoteRoute(
        AnalysisContext context, string family, string? read, string route, string? rawReason, long checkStartTimestamp, long? guardMs = null)
    {
        context.ReadTimeline?.NoteRoute(
            ReadTimeline.FamilyStage, family,
            new RouteNote(read, route, rawReason, (long)Stopwatch.GetElapsedTime(checkStartTimestamp).TotalMilliseconds, guardMs));
    }

    /// <summary>
    /// #11356: the two cases where a test against the rollup's per-hour maximum can differ from the per-row test. A max degree of parallelism
    /// above the high-DOP floor keeps the read on raw. An unlimited one with more schedulers than the floor returns that count (#13799),
    /// and the read stays on raw only when the rollup holds a maximum above it.
    /// </summary>
    private static async Task<(bool CapsAboveFloor, long? SchedulerLimit)> ReadDopLimitAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, AnalysisContext context)
    {
        async Task<long?> ReadAsync(string sql)
        {
            await using var cmd = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            var value = await cmd.ExecuteScalarAsync(context.CancellationToken);
            return value is null or DBNull ? null : ToInt64(value);
        }

        var setting = await ReadAsync(CurrentMaxDopSql);
        if (setting != FactThresholds.QueryHighDop.MaxDopUnlimited)
        {
            return (setting > FactThresholds.QueryHighDop.DopFloor, null);
        }

        var schedulers = await ReadAsync(SchedulerCountSql);
        return (false, schedulers > FactThresholds.QueryHighDop.DopFloor ? schedulers : null);
    }

    private static async Task<long?> HostHourlyMaxDopAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, AnalysisContext context, (DateTime MidStart, DateTime MidEnd) mid)
    {
        await using var cmd = new NpgsqlCommand(HostHourlyMaxDopSql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        AddMidParameters(cmd, mid);
        var value = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return value is null or DBNull ? null : ToInt64(value);
    }

    /// <summary>The two extra binds of a host-hourly statement: the first whole hour of the rollup's span and the hour it stops before.</summary>
    private static void AddMidParameters(NpgsqlCommand command, (DateTime MidStart, DateTime MidEnd) mid)
    {
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(mid.MidStart, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(mid.MidEnd, DateTimeKind.Unspecified));
    }
}
