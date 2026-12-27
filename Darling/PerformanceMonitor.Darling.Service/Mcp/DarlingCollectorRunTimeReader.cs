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
using Npgsql;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #4938: the service's side of <see cref="CollectorRunTimeReads"/>, for <c>get_collection_health</c>. It supplies the
/// service's read deadline, its server clock, its log, and the worker's connect-time floor: a last run older than
/// <see cref="DarlingWorker.WatermarkFloorLookback"/> counts as never run
/// (<see cref="DarlingWorker.ReadCollectorWatermarksAsync"/>).
/// </summary>
internal static class DarlingCollectorRunTimeReader
{
    public const string ScheduleSql = CollectorRunTimeReads.ScheduleSql;

    public const string RunTimeSql = CollectorRunTimeReads.RunTimeSql;

    public const string AllRunTimeSql = CollectorRunTimeReads.AllRunTimeSql;

    public static Task<IReadOnlyDictionary<string, CollectorRunTimeReading>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<CollectorHealth> rows, DateTime nowUtc,
        Microsoft.Extensions.Logging.ILogger? logger = null, CancellationToken cancellationToken = default) =>
        CollectorRunTimeReads.ReadAsync(
            postgres, serverId, rows.Select(ToRow).ToList(), nowUtc, DarlingWorker.WatermarkFloorLookback, McpCommandDeadlines.ReadSeconds,
            async token => (await DarlingServerClockReader.ReadAsync(postgres, serverId, token)).ToUtc,
            () => WarnDenied(WarnTo(logger)), cancellationToken);

    /// <summary>#13585: <see cref="ReadAsync"/>, plus the enabled collectors with a run time that <paramref name="rows"/> does not hold.</summary>
    public static Task<(IReadOnlyDictionary<string, CollectorRunTimeReading> Readings, IReadOnlyList<CollectorNoRunRow> NoRun)> ReadWithNoRunAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyCollection<CollectorHealth> rows, DateTime nowUtc,
        Microsoft.Extensions.Logging.ILogger? logger = null, CancellationToken cancellationToken = default) =>
        CollectorRunTimeReads.ReadWithNoRunAsync(
            postgres, serverId, rows.Select(ToRow).ToList(), nowUtc, DarlingWorker.WatermarkFloorLookback, McpCommandDeadlines.ReadSeconds,
            async token => (await DarlingServerClockReader.ReadAsync(postgres, serverId, token)).ToUtc,
            () => WarnDenied(WarnTo(logger)), cancellationToken);

    /// <summary><see cref="CollectorRunTimeReads.ReadRunTimesAsync(NpgsqlDataSource,int?,int,Action,CancellationToken)"/>.</summary>
    internal static Task<IReadOnlyList<RunTimeOverride>> ReadRunTimesAsync(
        NpgsqlDataSource postgres, int? serverId, Microsoft.Extensions.Logging.ILogger? logger, CancellationToken cancellationToken) =>
        CollectorRunTimeReads.ReadRunTimesAsync(
            postgres, serverId, McpCommandDeadlines.ReadSeconds, () => WarnDenied(WarnTo(logger)), cancellationToken);

    /// <summary>The read and the warning passed in, so the two refusals are testable without a store.</summary>
    internal static Task<IReadOnlyList<RunTimeOverride>> ReadRunTimesAsync(
        Func<Task<List<RunTimeOverride>>> read, Action<string> warn) =>
        CollectorRunTimeReads.ReadRunTimesAsync(read, () => WarnDenied(warn));

    private static void WarnDenied(Action<string> warn) =>
        warn("get_collection_health: the MCP role cannot read config.config_collector_run_times (42501), so collector run times are not shown. "
            + "Run " + DarlingManagedRoles.ProvisionRolesScriptPath + " on the store to grant it SELECT.");

    /// <summary>The warning's destination: the MCP tool's logger, which reaches the service log. The service wires no Trace
    /// listener, so a Trace warning would reach nothing; Trace stays only as the fallback when no logger was passed.</summary>
    internal static Action<string> WarnTo(Microsoft.Extensions.Logging.ILogger? logger) =>
        message =>
        {
            if (logger is null)
            {
                System.Diagnostics.Trace.TraceWarning(message);
            }
            else
            {
                Microsoft.Extensions.Logging.LoggerExtensions.LogWarning(logger, "{Message}", message);
            }
        };

    internal static IReadOnlyDictionary<string, CollectorRunTimeReading> Compute(
        int serverId, IReadOnlyList<ScheduleOverride> overrides, IEnumerable<CollectorHealth> rows,
        Func<DateTime, DateTime> localToUtc, DateTime nowUtc) =>
        CollectorRunTimeReads.Compute(serverId, overrides, rows.Select(ToRow), localToUtc, nowUtc, DarlingWorker.WatermarkFloorLookback);

    internal static string? SkippedDayNoteFor(CollectorHealth row, int intervalMinutes, DateTime nextRunUtc, DateTime nowUtc) =>
        CollectorRunTimeReads.SkippedDayNoteFor(ToRow(row), intervalMinutes, nextRunUtc, nowUtc);

    private static CollectorLastRunRow ToRow(CollectorHealth row) => new(row.CollectorName, row.LastRunTime, row.FrequencyMinutes);
}
