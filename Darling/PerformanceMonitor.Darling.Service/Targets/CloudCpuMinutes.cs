/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>Which minutes of a cloud CPU read can be stored now. The next read starts at the newest stored minute, so nothing before it is
/// read again (#13406).</summary>
internal static class CloudCpuMinutes
{
    /// <summary>How long a minute waits for a figure that is not published yet.</summary>
    internal static readonly TimeSpan HoldBack = TimeSpan.FromMinutes(10);

    /// <summary>A sample can start a few seconds off the minute, so only a longer step than this is a missing minute.</summary>
    private static readonly TimeSpan LongestStep = TimeSpan.FromSeconds(90);

    /// <summary>The rows before the first minute that still waits: one with only one of its two figures, or one that is absent before a newer
    /// one. A minute older than <see cref="HoldBack"/> does not wait.</summary>
    /// <param name="minutes">One row per minute, oldest first.</param>
    /// <param name="after">The newest stored minute when the read started there, else null.</param>
    /// <param name="hasMemory">False for a service that has no memory figure.</param>
    internal static List<PgCpuUtilizationCollector.Row> Ready(
        IEnumerable<PgCpuUtilizationCollector.Row> minutes, DateTime? after, DateTime now, bool hasMemory)
    {
        var ready = new List<PgCpuUtilizationCollector.Row>();
        var waitsFrom = now - HoldBack;
        var previous = after;
        foreach (var row in minutes)
        {
            var absentBefore = previous is { } last && row.SampleTime - last > LongestStep && row.SampleTime.AddMinutes(-1) >= waitsFrom;
            var isPartial = hasMemory && (row.CpuPercent is null || row.MemoryPercent is null) && row.SampleTime >= waitsFrom;
            if (absentBefore || isPartial)
            {
                break;
            }

            ready.Add(row);
            previous = row.SampleTime;
        }

        return ready;
    }
}
