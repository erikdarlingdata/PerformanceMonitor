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
using CoveredRange = PerformanceMonitor.Darling.Service.Mcp.DarlingBlockingTrendReader.CoveredRange;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The stretches of a window in which a collector looked at the server (#13805), so a chart of events draws 0 only there. The time
/// between two runs is a gap when it is much longer than the runs around it are apart.
/// </summary>
internal static class DarlingWatchedRunReader
{
    private const int GapFactor = 3;
    private const int Neighbours = 5;
    private static readonly TimeSpan GapFloor = TimeSpan.FromMinutes(5);

    /// <summary>A collector's good runs in the window, oldest first. $1 server_id, $2/$3 window (naive UTC), $4 collector name.</summary>
    public const string GoodRunTimesSql = $"""
        SELECT collection_time
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   collector_name = $4
        AND   {CollectorWatchRules.GoodRunPredicateSql}
        ORDER BY collection_time
        """;

    /// <summary>
    /// The time any of <paramref name="collectors"/> watched, merged and ascending. Null when none of them tells: fewer than three good
    /// runs, or a read that failed, which is logged and costs the answer nothing else.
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
    /// The watched stretches of the window from ascending run times. A step is a gap when it is over three times the median of up to five
    /// steps on each side of it, and over five minutes. The window's edges are judged by the steps next to them. Null under three runs.
    /// </summary>
    internal static List<CoveredRange>? RangesOf(IReadOnlyList<DateTime> runTimes, DateTime startUtc, DateTime endUtc)
    {
        var runs = runTimes.Distinct().ToList();
        if (runs.Count < 3)
        {
            return null;
        }

        var steps = runs.Zip(runs.Skip(1), (a, b) => (b - a).Ticks).ToList();

        /* Step -1 is the window's start to the first run, step Count the last run to the window's end. */
        bool IsGap(int i, TimeSpan length)
        {
            var around = new List<long>(2 * Neighbours);
            for (var j = Math.Max(0, i - Neighbours); j < steps.Count && j <= i + Neighbours; j++)
            {
                if (j != i)
                {
                    around.Add(steps[j]);
                }
            }

            around.Sort();
            var median = (around[(around.Count - 1) / 2] + around[around.Count / 2]) / 2;
            return length > GapFloor && length.Ticks > GapFactor * median;
        }

        var ranges = new List<CoveredRange>();
        var from = IsGap(-1, runs[0] - startUtc) ? runs[0] : startUtc;
        for (var i = 0; i < steps.Count; i++)
        {
            if (IsGap(i, runs[i + 1] - runs[i]))
            {
                ranges.Add(new CoveredRange(from, runs[i]));
                from = runs[i + 1];
            }
        }

        ranges.Add(new CoveredRange(from, IsGap(steps.Count, endUtc - runs[^1]) ? runs[^1] : endUtc));

        /* One run between two gaps watched a moment, not a stretch. */
        ranges.RemoveAll(r => r.End <= r.Start);
        return ranges;
    }

    private static async Task<List<DateTime>> ReadRunsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string collector, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(GoodRunTimesSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddText(command, collector);
        var runs = new List<DateTime>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            runs.Add(reader.GetDateTime(0));
        }

        return runs;
    }
}
