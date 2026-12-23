/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public sealed partial class ViewerDataService
{
    /// <summary>
    /// Whether an empty read of <paramref name="collectorName"/> over the range is a real all-clear (#12948). With
    /// <paramref name="orCollectorName"/>, either collector is enough: a surface that reads both tables shows an event from either.
    /// </summary>
    internal async Task<WatchVerdict> JudgeWatchedRangeAsync(
        int serverId, string collectorName, string? orCollectorName, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime)
    {
        var verdict = await JudgeAsync(collectorName);
        return verdict.IsAllClear || orCollectorName is null
            ? verdict
            : WatchVerdict.Either(verdict, await JudgeAsync(orCollectorName));

        Task<WatchVerdict> JudgeAsync(string collector) => CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, collector, startUtc, endUtc, formatTime,
            onFailure: ex => ViewerLogger.Warn("ViewerDataService", $"The {collector} watched-range read failed | {ex.GetType().Name}: {ex.Message}"),
            cancellationToken: ViewerReadScope.Effective(default));
    }
}
