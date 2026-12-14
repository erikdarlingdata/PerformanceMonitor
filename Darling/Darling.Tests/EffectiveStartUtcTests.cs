/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4966: <c>effective_start</c> names its instant as UTC, with the trailing Z, on every path of the window-floor
/// tools, in both apps. The served start is either the start that was asked for (UTC, so a plain "o" printed the Z)
/// or the floor read off the store (a naive instant, so it printed none), which made the zone marker come and go
/// with <c>window_truncated</c>. One formatter, <see cref="McpHelpers.FormatEffectiveStart"/>, now serves both.
/// </summary>
public sealed class EffectiveStartUtcTests
{
    /// <summary>A naive instant and a UTC instant print the same text, ending in Z, and the instant is never shifted.</summary>
    [Fact]
    public void FormatEffectiveStart_NamesTheInstantAsUtc_WhicheverKindItCameWith()
    {
        var instant = new DateTime(2026, 9, 3, 4, 5, 6, 789, DateTimeKind.Unspecified);
        const string expected = "2026-09-03T04:05:06.7890000Z";

        Assert.Equal(expected, McpHelpers.FormatEffectiveStart(instant));
        Assert.Equal(expected, McpHelpers.FormatEffectiveStart(DateTime.SpecifyKind(instant, DateTimeKind.Utc)));
        /* Only the kind is set: a Local-kind value is not shifted to UTC, so a naive floor is never mistaken for local time. */
        Assert.Equal(expected, McpHelpers.FormatEffectiveStart(DateTime.SpecifyKind(instant, DateTimeKind.Local)));
    }

    /// <summary>
    /// Every <c>effective_start</c> the window-floor tools write goes through the shared formatter: none is a bare
    /// <c>ToString("o")</c> of a value that is the store's naive floor on one path and the requested UTC start on
    /// another. The null write (a forced-raw read over a window raw no longer holds) is the one exception.
    /// </summary>
    [Theory]
    [InlineData("DarlingMcpConfigHistoryTools.cs", 3)]
    [InlineData("DarlingMcpDataTools.cs", 7)]
    [InlineData("DarlingMcpLatchSpinlockTools.cs", 2)]
    [InlineData("DarlingMcpQueryStoreClutterTools.cs", 1)]
    [InlineData("DarlingMcpSessionTools.cs", 2)]
    [InlineData("DarlingMcpMemoryGrantTools.cs", 1)]
    [InlineData("DarlingMcpPlanCorrectionTools.cs", 1)]
    [InlineData("DarlingMcpPgStatementTools.cs", 1)]
    [InlineData("DarlingMcpPgDatabaseTools.cs", 2)]
    [InlineData("DarlingMcpPgIoTools.cs", 1)]
    [InlineData("DarlingMcpPgPlanTools.cs", 1)]
    [InlineData("DarlingMcpPgCpuUtilizationTools.cs", 1)]
    [InlineData("DarlingMcpPgBlockingTools.cs", 2)]
    [InlineData("DarlingMcpPgSessionStatesTools.cs", 2)]
    [InlineData("DarlingMcpPgReplicationStatsTools.cs", 1)]
    [InlineData("DarlingMcpPgXminTools.cs", 1)]
    [InlineData("DarlingMcpPgDeadlockTools.cs", 1)]
    [InlineData("DarlingMcpPgLogEventTools.cs", 1)]
    [InlineData("DarlingMcpQueryHeatmapTools.cs", 1)]
    [InlineData("DarlingMcpQueryStoreRegressionTools.cs", 1)]
    [InlineData("DarlingMcpQueryStoreHistoryTools.cs", 1)]
    [InlineData("DarlingMcpPgWaitTools.cs", 1)]
    [InlineData("DarlingMcpPgWaitSamplingTools.cs", 1)]
    [InlineData("DarlingMcpPgKernelStatsTools.cs", 1)]
    [InlineData("DarlingMcpPgPredicateTools.cs", 1)]
    [InlineData("DarlingMcpPgServerStateTools.cs", 3)]
    [InlineData("DarlingMcpHealthParserTools.cs", 9)]
    [InlineData("DarlingMcpDefaultTraceTools.cs", 1)]
    [InlineData("DarlingMcpPgIndexUsageTools.cs", 1)]
    public void EveryWindowFloorWrite_RoutesThroughTheSharedFormatter(string file, int minimumRouted)
    {
        var source = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "Mcp", file);
        var writes = source
            .Split('\n')
            .Select(line => line.Trim())
            .Where(line => line.StartsWith("effective_start = ", StringComparison.Ordinal))
            .ToList();

        /* #4966: a tool that writes the shared notice (DarlingMcpWindowNotice) writes the value the helper formatted, and the
           helper's own formatting is pinned below. */
        bool IsRouted(string line) =>
            line.StartsWith("effective_start = McpHelpers.FormatEffectiveStart(", StringComparison.Ordinal)
            || line == "effective_start = notice.EffectiveStart,"
            || line == "effective_start = notice?.EffectiveStart,";
        var routed = writes.Count(IsRouted);
        var others = writes.Where(line => !IsRouted(line)).ToList();

        Assert.True(routed >= minimumRouted, $"{file} writes effective_start through McpHelpers.FormatEffectiveStart {routed} time(s); expected at least {minimumRouted}.");
        Assert.All(others, line => Assert.Equal("effective_start = (string?)null,", line));
    }

    /// <summary>
    /// #4966, #5015: where a page's rows stop and start (<c>oldest_returned_*</c> and <c>newest_returned_*</c>: collection,
    /// event, deadlock and alert time) describe the window the page covers, so every tool that carries them prints them the
    /// same way as <c>effective_start</c>: UTC, with the Z, through the shared formatter, in both apps. The sweep reads
    /// every tool file of both apps, so a field added later is judged too: none of them can keep a bare
    /// <c>ToString("o")</c> of the store's naive instant. The one exception is the PostgreSQL log events' pair, which
    /// reads a <c>DateTime</c> the reader already marks UTC (<c>OccurredAtUtc</c>, which serializes with the Z). Row times
    /// keep the store's form.
    /// </summary>
    [Fact]
    public void EveryReturnedBoundWrite_OfBothApps_RoutesThroughTheSharedFormatter()
    {
        var found = 0;
        var unrouted = new List<string>();
        foreach (var directory in new[] { new[] { "Lite", "Mcp" }, new[] { "Darling", "PerformanceMonitor.Darling.Service", "Mcp" } })
        {
            foreach (var file in Directory.EnumerateFiles(RepoFile.PathTo(directory), "*.cs").Order(StringComparer.Ordinal))
            {
                foreach (var line in File.ReadAllLines(file).Select(l => l.Trim()))
                {
                    if (!Regex.IsMatch(line, @"^(oldest|newest)_returned_\w+ = "))
                    {
                        continue;
                    }

                    found++;
                    var routed = line.Contains("McpHelpers.FormatEffectiveStart(", StringComparison.Ordinal);
                    var alreadyUtcByType = Regex.IsMatch(line, @"^(oldest|newest)_returned_at = rows\[(\^1|0)\]\.OccurredAtUtc,$");
                    if (!routed && !alreadyUtcByType)
                    {
                        unrouted.Add($"{Path.GetFileName(file)}: {line}");
                    }
                }
            }
        }

        Assert.True(found >= 46, $"the sweep found {found} oldest/newest_returned_* writes; it should find every one in both apps (46 today).");
        Assert.True(unrouted.Count == 0, "These oldest_returned_* / newest_returned_* writes print the store's naive instant, without the Z:\n" + string.Join("\n", unrouted));
    }
}
