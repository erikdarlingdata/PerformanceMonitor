/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpFinOpsTools
{
    internal const string DatabaseResourcesView = "database_resources";

    internal const string DatabaseResourcesViewLine =
        "database_resources: CPU, reads, writes and I/O per database.";

    internal const string DatabaseResourcesViewGuide =
        "database_resources gives one row per database: CPU ms, logical and physical reads, logical writes and executions from the query-stats window, and read and write MB and stall ms from the file-I/O window. cpu_share_pct and io_share_pct are the database's share of the server's CPU and I/O, rounded to 0.01. rows lists every database up to 500, ordered by CPU, then I/O, then name; database_count is the number of databases and truncated says when there were more. Older windows read the hourly or daily rollups, chosen by the same rule as the desktop viewer. cpu_source, top_cpu_source and io_source name the relation each figure came from, and a rollup read that spans two relations names both with the time each covers. file_io_stats has no rollup, so past raw retention the I/O figures are cut where raw ends while the CPU figures can reach further. effective_start and window_truncated name the later of the two starts, and the note says which half starts late. top_by_total and top_by_avg rank databases by total CPU and by CPU per execution, from the query-grain window, and limit caps only these two lists. top_by_total can include databases with 0 CPU that only had file I/O; a database with no executions is left out of top_by_avg, so top_by_avg is empty when no database has executions in the window; an unattributed one is left out of top_by_total. Above 72 hours, rows reads the per-database rollup and the top lists read the query-grain rollup, so one database's CPU can differ between them. avg_cpu_ms has 2 decimals and top_by_avg is ranked on it before any rounding, avg_io_mb has 4 decimals, io_total_mb has 2, and total_cpu_ms is the total behind the average. The top lists follow hours_back, while the desktop's top-consumer grids always cover 24 hours, so send hours_back=24 to match them. No cost fields.";

    /// <summary>The fixed ceiling on <c>rows</c>; <c>limit</c> caps only the two top lists.</summary>
    internal const int MaxDatabaseRows = 500;

    /// <summary>The database ordering: CPU, then total I/O, then name, so a cut never depends on SQL order.</summary>
    internal static System.Collections.Generic.List<DatabaseResourceUsage> OrderDatabaseRows(
        System.Collections.Generic.IEnumerable<DatabaseResourceUsage> rows) =>
        rows.OrderByDescending(r => r.CpuTimeMs)
            .ThenByDescending(r => r.IoReadMb + r.IoWriteMb)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .ToList();

    private static async Task<string> ReadDatabaseResourcesAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, int hoursBack, int limit, CancellationToken ct, ILogger? logger = null)
    {
        /* The cutoff is taken before the rollup probe, the viewer's order. */
        var cutoff = DateTime.UtcNow.AddHours(-hoursBack);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);
        /* #11777: both reads take the whole-hours route, so it is resolved once, with its hole check, for the one answer. */
        var route = DarlingFinOpsDatabaseResourcesReader.SharedRoute(postgres, resolved.ServerId, rollups, coverage, cutoff, ct);
        var rows = await DarlingFinOpsDatabaseResourcesReader.GetDatabaseResourceUsageAsync(
            postgres, resolved.ServerId, rollups, coverage, cutoff, McpCommandDeadlines.ReadSeconds, ct, route);
        if (rows.Count == 0)
        {
            /* The view reads two collectors, so it is not_collected only when both are gated. */
            var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", ct);
            if (gated is not null
                && await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", ct) is not null)
            {
                return gated;
            }

            /* #7010: the window-floor notice of the two tables the view windows (the not_collected answer above stays bare). */
            var noRows = await ViewWindowNoticeAsync(postgres, resolved.ServerName, hoursBack, ["query_stats", "file_io_stats"], "query_stats and file_io_stats", true, ct);
            return await DarlingMcpWindowNotice.FinishEmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, DateTime.UtcNow, McpHelpers.Status("empty",
                    $"No query statistics or file I/O were collected for this server {McpHelpers.InTheLast($"{hoursBack} hours")}, so there is no per-database usage to show.", noRows.AsHints()), noRows, ct, cutoff);
        }

        var ordered = OrderDatabaseRows(rows);
        var (byTotal, byAvg) = await DarlingFinOpsDatabaseResourcesReader.GetTopResourceConsumersAsync(
            postgres, resolved.ServerId, rollups, coverage, cutoff, McpCommandDeadlines.ReadSeconds, limit, ct, route);

        /* #11918: the notice describes the tiers that answered. The CPU half may read a rollup, the I/O half is always raw file_io_stats, so each
           half is probed on its own and the reply says which one starts the window late. */
        var cpuRoute = await DarlingFinOpsDatabaseResourcesReader.ResolveCpuReadRouteAsync(rollups, coverage, cutoff, route);
        var notice = await DatabaseResourcesNoticeAsync(postgres, resolved.ServerName, hoursBack, cpuRoute, logger, ct);
        /* #7725: a database the server no longer lists keeps its row (the figures are real) and is marked database_dropped, so the page can say so. */
        var dropped = await CurrentDatabaseScope.ReadDroppedAsync(postgres, resolved.ServerId, windowStartUtc: cutoff, logger: logger, cancellationToken: ct);
        var payload = JsonSerializer.SerializeToNode(new
        {
            server = resolved.DisplayName,
            view = DatabaseResourcesView,
            hours_back = hoursBack,
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            cpu_source = CpuSourceText(cpuRoute.RowsTier, cpuRoute.WholeHours is not null, cpuRoute.RowsArms),
            top_cpu_source = CpuSourceText(cpuRoute.TopTier, cpuRoute.WholeHours is not null, cpuRoute.TopArms),
            io_source = "collect.file_io_stats",
            database_count = ordered.Count,
            truncated = ordered.Count > MaxDatabaseRows,
            rows = ordered.Take(MaxDatabaseRows).Select(DatabaseResourcesRow).ToList(),
            top_by_total = byTotal.Select(TopByTotalRow).ToList(),
            top_by_avg = byAvg.Select(TopByAvgRow).ToList(),
        }, McpHelpers.JsonOptions)!.AsObject();
        DroppedDatabaseRows.MarkByName(payload, dropped, "rows", "top_by_total", "top_by_avg");
        return DarlingMcpWindowNotice.Finish(payload.ToJsonString(McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// #11918: the relation a CPU figure came from, in the words <c>get_cpu_by_database</c> uses for its own <c>cpu_source</c>. #11944: on a rollup
    /// tier it names the relations the read's stitched FROM item named (<paramref name="arms"/>): one when a single rollup answered, and for a split
    /// the frozen rollup below the bucket the next relation starts at and each later relation from its own start.
    /// </summary>
    internal static string CpuSourceText(RetentionTier tier, bool wholeHours, System.Collections.Generic.IReadOnlyList<RollupCoverage.StitchedArm> arms)
    {
        if (tier == RetentionTier.Raw)
        {
            return wholeHours
                ? "collect.query_stats_io_hourly (hourly rollup) for the whole hours, collect.query_stats for the edges"
                : "collect.query_stats";
        }

        var grain = tier == RetentionTier.Hourly ? "hourly" : "daily";
        if (arms.Count == 0)
        {
            return $"({grain} rollup)";
        }

        var parts = new System.Collections.Generic.List<string>();
        for (var i = 0; i < arms.Count; i++)
        {
            var at = (i + 1 < arms.Count ? arms[i + 1].FromUtc : null) is DateTime next
                ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" before {next:yyyy-MM-dd HH:mm} UTC")
                : "";
            var from = i > 0 && arms[i].FromUtc is DateTime start
                ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $" from {start:yyyy-MM-dd HH:mm} UTC")
                : "";
            parts.Add($"collect.{arms[i].Relation}{(i == 0 ? " (" + grain + " rollup)" : "")}{at}{from}");
        }

        return string.Join(", ", parts);
    }

    /// <summary>
    /// #11918: the relations whose floors say where the CPU half of the answer starts: raw query_stats when either read took the raw tier, the io hourly
    /// rollup when a read took the whole-hours route, and the relations each rollup tier's stitched FROM item reads (#11944), the successor of a stitch
    /// bounded at the bucket the read takes it from. The earliest of them is where the CPU figures start.
    /// </summary>
    internal static System.Collections.Generic.List<DataWindowFloor.Source> CpuFloorSources(DarlingFinOpsDatabaseResourcesReader.CpuReadRoute route)
    {
        var sources = new System.Collections.Generic.List<DataWindowFloor.Source>();
        var seen = new System.Collections.Generic.HashSet<(string, DateTime?)>();
        void AddRollup(string relation, DateTime? fromUtc)
        {
            if (relation.Length > 0 && seen.Add((relation, fromUtc)) && DataWindowFloor.Source.TryForRollup(relation, out var source, fromUtc))
            {
                sources.Add(source);
            }
        }

        if (route.RowsTier == RetentionTier.Raw || route.TopTier == RetentionTier.Raw)
        {
            sources.Add(DataWindowFloor.Source.ForCollectorTable("query_stats"));
        }

        if (route.WholeHours is not null)
        {
            AddRollup(TimescaleSupport.QueryStatsIoHourlyView, null);
        }

        foreach (var arm in route.RowsArms.Concat(route.TopArms))
        {
            AddRollup(arm.Relation, arm.FromUtc);
        }

        return sources;
    }

    /// <summary>
    /// #11944: the word the window note puts before <c>query_stats</c>: <c>raw</c> when only raw rows answered, <c>rollup of</c> when only rollups did,
    /// and <c>raw and rolled-up</c> when the CPU half mixes them (one read on a rollup and one on raw, or the whole-hours route that reads
    /// the io hourly and raw edges), because the note's floor is the earliest of the relations read and either kind can be the one that starts it.
    /// </summary>
    internal static string CpuTierWord(DarlingFinOpsDatabaseResourcesReader.CpuReadRoute route)
    {
        var raw = route.RowsTier == RetentionTier.Raw || route.TopTier == RetentionTier.Raw;
        var rolledUp = route.RowsTier != RetentionTier.Raw || route.TopTier != RetentionTier.Raw || route.WholeHours is not null;
        return raw ? (rolledUp ? "raw and rolled-up" : "raw") : "rollup of";
    }

    /// <summary>
    /// #11918: the window notice of a database-resources answer. The CPU half and the I/O half are probed on their own, because the CPU half can
    /// read a rollup that reaches past raw retention while the I/O half is always raw <c>file_io_stats</c> (it has no rollup). Each half is judged
    /// against the table it read and worded by <see cref="DarlingMcpWindowNotice.Build"/>, the helper every windowed read uses. The answer starts
    /// where its later half starts, and a half that starts the window late is the one the note names, never the other.
    /// </summary>
    private static async Task<McpWindowNotice> DatabaseResourcesNoticeAsync(
        NpgsqlDataSource postgres, string serverName, int hoursBack, DarlingFinOpsDatabaseResourcesReader.CpuReadRoute route, ILogger? logger, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var start = now.AddHours(-hoursBack);
        var cpuSources = CpuFloorSources(route);
        var cpu = await DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, cpuSources, serverName, start, now, ct),
            start, now, "query_stats", tail: "The CPU, read, write and execution figures start there.", logger: logger, cancellationToken: ct,
            tierWord: CpuTierWord(route));
        var io = await DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, "file_io_stats", serverName, start, now, ct),
            start, now, "file_io_stats",
            tail: cpu.WindowTruncated ? "The file I/O figures start there." : "The file I/O figures start there, and the CPU figures cover the whole window.",
            logger: logger, cancellationToken: ct);
        if (cpu.IsUnavailable || io.IsUnavailable)
        {
            return McpWindowNotice.Unavailable;
        }

        if (!cpu.WindowTruncated && !io.WindowTruncated)
        {
            return cpu;
        }

        if (cpu.WindowTruncated && io.WindowTruncated)
        {
            var later = string.CompareOrdinal(cpu.EffectiveStart, io.EffectiveStart) >= 0 ? cpu.EffectiveStart : io.EffectiveStart;
            return new McpWindowNotice(later, true, DarlingMcpWindowNotice.JoinNotes(cpu.TruncationNote, io.TruncationNote));
        }

        return cpu.WindowTruncated ? cpu : io;
    }

    /// <summary>One database-resources row in the wire shape: snake_case keys, no cost fields.</summary>
    internal static object DatabaseResourcesRow(DatabaseResourceUsage r) => new
    {
        database_name = r.DatabaseName,
        cpu_time_ms = r.CpuTimeMs,
        logical_reads = r.LogicalReads,
        physical_reads = r.PhysicalReads,
        logical_writes = r.LogicalWrites,
        execution_count = r.ExecutionCount,
        io_read_mb = FinOpsWireFigures.Clean(r.IoReadMb),
        io_write_mb = FinOpsWireFigures.Clean(r.IoWriteMb),
        io_stall_ms = r.IoStallMs,
        cpu_share_pct = FinOpsWireFigures.Clean(r.PctCpuShare),
        io_share_pct = FinOpsWireFigures.Clean(r.PctIoShare),
    };

    /// <summary>One top-by-total-CPU row in the wire shape.</summary>
    internal static object TopByTotalRow(TopResourceConsumer r) => new
    {
        database_name = r.DatabaseName,
        cpu_time_ms = r.CpuTimeMs,
        execution_count = r.ExecutionCount,
        io_total_mb = FinOpsWireFigures.Clean(r.IoTotalMb),
        cpu_share_pct = FinOpsWireFigures.Clean(r.PctCpu),
        io_share_pct = FinOpsWireFigures.Clean(r.PctIo),
    };

    /// <summary>One top-by-CPU-per-execution row in the wire shape; <c>AvgCpuMs</c> holds the unrounded average on these rows (#5644 W4).</summary>
    internal static object TopByAvgRow(TopResourceConsumer r) => new
    {
        database_name = r.DatabaseName,
        avg_cpu_ms = FinOpsWireFigures.Clean(r.AvgCpuMs),
        execution_count = r.ExecutionCount,
        total_cpu_ms = r.TotalCpuTimeMs,
        io_total_mb = FinOpsWireFigures.Clean(r.IoTotalMb),
        avg_io_mb = FinOpsWireFigures.Clean(r.AvgIoMb),
    };
}
