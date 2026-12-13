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
    /// to read raw alone: a window with fewer whole hours than the rollup's floor, a store without the rollup, or an hour of the span the rollup does
    /// not hold whole anywhere but at either end (<see cref="QueryStatsHostHourly.UsableMidAsync"/>, which names the rules). Run it on the read's own
    /// repeatable-read transaction and run the read's statement on the same one, so a build or a late row between the two cannot change what this answered.
    /// </summary>
    private static async Task<(DateTime MidStart, DateTime MidEnd)?> UsableHostHourlyMidAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, AnalysisContext context, string family, string? read)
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
    /// #11356: true when the server's current max degree of parallelism is above the high-DOP floor, the one case where a test against the rollup's
    /// per-hour maximum can differ from the per-row test (<see cref="CurrentMaxDopSql"/>). The read for such a server stays on raw.
    /// </summary>
    private static async Task<bool> MaxDopCapsAboveFloorAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, AnalysisContext context)
    {
        await using var cmd = new NpgsqlCommand(CurrentMaxDopSql, connection, transaction) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        var setting = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return setting is not null and not DBNull
            && ToInt64(setting) is var cap
            && cap != FactThresholds.QueryHighDop.MaxDopUnlimited
            && cap > FactThresholds.QueryHighDop.DopFloor;
    }

    /// <summary>The two extra binds of a host-hourly statement: the first whole hour of the rollup's span and the hour it stops before.</summary>
    private static void AddMidParameters(NpgsqlCommand command, (DateTime MidStart, DateTime MidEnd) mid)
    {
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(mid.MidStart, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(mid.MidEnd, DateTimeKind.Unspecified));
    }
}
