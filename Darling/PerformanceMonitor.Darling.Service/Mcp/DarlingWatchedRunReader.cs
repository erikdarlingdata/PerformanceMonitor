/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using CoveredRange = PerformanceMonitor.Darling.Service.Mcp.DarlingBlockingTrendReader.CoveredRange;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The stretches of a window in which a collector looked at the server (#13805), so a chart of events draws 0 only there. The gap rule is
/// the desktop charts' (<c>StripGaps.SpansWithoutRuns</c>, #13798), with <see cref="LongestWatchedTicks"/> on top. Change both together.
/// </summary>
internal static class DarlingWatchedRunReader
{
    private const int GapFactor = 3;
    private const int SideSpacings = 3;
    private static readonly long GapFloorTicks = TimeSpan.FromMinutes(5).Ticks;

    /// <summary>The longest time between two runs that counts as watched, whatever the schedule (#7850): the ring buffers drop their oldest events
    /// when full and lose all in a restart. An hour, and five minutes so that an hourly schedule may run late.</summary>
    private static readonly long LongestWatchedTicks = TimeSpan.FromMinutes(ObservedQuietGaps.GapFloorMinutes).Ticks + GapFloorTicks;

    /// <summary>A collector's runs in the window, oldest first, and whether each looked at the server. $1 server_id, $2/$3 window (naive UTC),
    /// $4 collector name.</summary>
    public const string RunsSql = $"""
        SELECT collection_time, ({CollectorWatchRules.GoodRunPredicateSql}) IS TRUE AS looked
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   collector_name = $4
        ORDER BY collection_time
        """;

    /// <summary>
    /// The time any of <paramref name="collectors"/> watched, merged and ascending. Null when none of them tells: no good run,
    /// fewer than three runs, or a read that failed, which is logged and costs the answer nothing else.
    /// </summary>
    public static async Task<List<CoveredRange>?> TryReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, ILogger? logger, CancellationToken cancellationToken,
        params string[] collectors)
    {
        List<CoveredRange>? watched = null;
        foreach (var collector in collectors)
        {
            try
            {
                if (RangesOf(await ReadRunsAsync(postgres, serverId, startUtc, endUtc, collector, cancellationToken), startUtc, endUtc) is { } own)
                {
                    watched = [.. watched ?? [], .. own];
                }
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                logger?.LogWarning(ex, "The runs of {Collector} for server {ServerId} could not be read; its events are drawn alone.", collector, serverId);
            }
        }

        return watched is null
            ? null
            : DarlingBlockingTrendReader.MergeCovered(watched.OrderBy(r => r.Start).Select(r => (r.Start, r.End)), startUtc, endUtc);
    }

    /// <summary>
    /// The watched stretches of the window from a collector's ascending runs. A jump between two good runs is a gap when it is over five minutes
    /// and over three times the usual spacing of all runs beside it, so a changed schedule is none and failed runs do not stretch what is usual.
    /// A jump over <see cref="LongestWatchedTicks"/> is always one.
    /// </summary>
    internal static List<CoveredRange>? RangesOf(IReadOnlyList<(DateTime Time, bool Looked)> runs, DateTime startUtc, DateTime endUtc)
    {
        var all = runs.Select(r => r.Time.Ticks).Distinct().ToArray();
        var looked = runs.Where(r => r.Looked).Select(r => r.Time).Distinct().ToArray();
        if (looked.Length == 0 || all.Length < 3)
        {
            return null;
        }

        var spacings = all.Zip(all.Skip(1), (a, b) => b - a).ToArray();
        var overall = LowerMedian(spacings);

        /* The longer of the two sides, so a jump at a change of schedule is held to the slower one. before and after are the places in all of
           the runs at its two ends. One spacing alone does not say what is usual. */
        long Usual(int before, int after)
        {
            var left = spacings[Math.Max(0, before - SideSpacings)..before];
            var right = spacings[after..Math.Min(spacings.Length, after + SideSpacings)];
            var usual = Math.Max(left.Length < 2 ? 0 : LowerMedian(left), right.Length < 2 ? 0 : LowerMedian(right));
            return usual == 0 ? overall : usual;
        }

        bool IsGap(TimeSpan jump, int before, int after) =>
            jump.Ticks > Math.Min(Math.Max(GapFactor * Usual(before, after), GapFloorTicks), LongestWatchedTicks);

        /* The run on the other side of a window's edge is not read, so a schedule that is too slow leaves the edge out. */
        bool IsEdgeGap(TimeSpan jump, int before, int after) => Usual(before, after) > LongestWatchedTicks || IsGap(jump, before, after);

        int Place(DateTime run) => Array.BinarySearch(all, run.Ticks);

        var ranges = new List<CoveredRange>();
        var from = IsEdgeGap(looked[0] - startUtc, 0, Place(looked[0])) ? looked[0] : startUtc;
        for (var i = 0; i + 1 < looked.Length; i++)
        {
            if (IsGap(looked[i + 1] - looked[i], Place(looked[i]), Place(looked[i + 1])))
            {
                ranges.Add(new CoveredRange(from, looked[i]));
                from = looked[i + 1];
            }
        }

        /* While the newest run failed, nobody has read the time since the last good one, whatever the schedule. Only a range that ends now
           tells: a run after the end of an earlier one can have read it. */
        var tail = endUtc - looked[^1];
        var tailUnread = all[^1] > looked[^1].Ticks && tail.Ticks > GapFloorTicks && endUtc.Ticks > DateTime.UtcNow.Ticks - GapFloorTicks;
        ranges.Add(new CoveredRange(from, tailUnread || IsEdgeGap(tail, Place(looked[^1]), spacings.Length) ? looked[^1] : endUtc));

        /* One run between two gaps watched a moment, not a stretch. */
        ranges.RemoveAll(r => r.End <= r.Start);
        return ranges;
    }

    /// <summary>The middle value, the smaller of two, so one outage beside another does not pass for the schedule.</summary>
    private static long LowerMedian(long[] values) => values.Order().ElementAt((values.Length - 1) / 2);

    private static async Task<List<(DateTime Time, bool Looked)>> ReadRunsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string collector, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(RunsSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddText(command, collector);
        var runs = new List<(DateTime Time, bool Looked)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add((reader.GetDateTime(0), reader.GetBoolean(1)));
        }

        return runs;
    }
}
