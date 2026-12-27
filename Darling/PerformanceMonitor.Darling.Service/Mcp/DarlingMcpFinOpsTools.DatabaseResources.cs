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
        "database_resources gives one row per database: CPU ms, logical and physical reads, logical writes and executions from the query-stats window, and read and write MB and stall ms from the file-I/O window. cpu_share_pct and io_share_pct are the database's share of the server's CPU and I/O, rounded to 0.01. rows lists every database up to 500, ordered by CPU, then I/O, then name; database_count is the number of databases and truncated says when there were more. Older windows read the hourly or daily rollups, chosen by the same rule as the desktop viewer. cpu_source, top_cpu_source and io_source name the relation each figure came from, and a rollup read that spans two relations names both with the time each covers. file_io_stats has no rollup, so past raw retention the I/O figures are cut where raw ends while the CPU figures can reach further. effective_start and window_truncated name the later of the two starts, and the note says which half starts late. When the CPU half reads the hourly rollup, raw rows fill the hours after its last built one and the partial first hour while raw still holds it. window_edges_note, served_start, start_dropped_from, materialized_to and end_unknown appear only when a part is missing: the partial first hour, the days after materialized_to in the daily rollup, or a rollup whose built end is unknown. effective_start is then at least served_start. top_by_total and top_by_avg rank databases by total CPU and by CPU per execution, from the query-grain window, and limit caps only these two lists. top_by_total can include databases with 0 CPU that only had file I/O; a database with no executions is left out of top_by_avg, so top_by_avg is empty when no database has executions in the window; an unattributed one is left out of top_by_total. Above 72 hours, rows reads the per-database rollup and the top lists read the query-grain rollup, so one database's CPU can differ between them. avg_cpu_ms has 2 decimals and top_by_avg is ranked on it before any rounding, avg_io_mb has 4 decimals, io_total_mb has 2, and total_cpu_ms is the total behind the average. The top lists follow hours_back, while the desktop's top-consumer grids always cover 24 hours, so send hours_back=24 to match them. No cost fields.";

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
                    $"No query statistics or file I/O were collected for this server {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, so there is no per-database usage to show.", noRows.AsHints()), noRows, ct, cutoff);
        }

        var ordered = OrderDatabaseRows(rows);
        var (byTotal, byAvg) = await DarlingFinOpsDatabaseResourcesReader.GetTopResourceConsumersAsync(
            postgres, resolved.ServerId, rollups, coverage, cutoff, McpCommandDeadlines.ReadSeconds, limit, ct, route);

        /* #11918: the notice describes the tiers that answered. The CPU half may read a rollup, the I/O half is always raw file_io_stats, so each
           half is probed on its own and the reply says which one starts the window late. */
        var cpuRoute = await DarlingFinOpsDatabaseResourcesReader.ResolveCpuReadRouteAsync(rollups, coverage, cutoff, route);
        var notice = await DatabaseResourcesNoticeAsync(postgres, resolved.ServerName, hoursBack, cpuRoute, logger, ct);
        var edges = CpuEdgeFields(await DarlingFinOpsDatabaseResourcesReader.ReadCpuEdgesAsync(
            postgres, resolved.ServerId, coverage, cpuRoute, includeTop: true, cutoff, DateTime.UtcNow, McpCommandDeadlines.ReadSeconds, ct));
        var rowsRawFrom = DarlingFinOpsDatabaseResourcesReader.HourlySplitOf(cpuRoute.RowsTier, coverage, TimescaleSupport.QueryStatsDbHourlyView, cutoff)?.EndUtc;
        var topRawFrom = DarlingFinOpsDatabaseResourcesReader.HourlySplitOf(
            cpuRoute.TopTier, coverage, coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, cutoff), cutoff)?.EndUtc;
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
            cpu_source = CpuSourceText(cpuRoute.RowsTier, cpuRoute.WholeHours is not null, cpuRoute.RowsArms, rowsRawFrom),
            top_cpu_source = CpuSourceText(cpuRoute.TopTier, cpuRoute.WholeHours is not null, cpuRoute.TopArms, topRawFrom),
            io_source = "collect.file_io_stats",
            database_count = ordered.Count,
            truncated = ordered.Count > MaxDatabaseRows,
            rows = ordered.Take(MaxDatabaseRows).Select(DatabaseResourcesRow).ToList(),
            top_by_total = byTotal.Select(TopByTotalRow).ToList(),
            top_by_avg = byAvg.Select(TopByAvgRow).ToList(),
        }, McpHelpers.JsonOptions)!.AsObject();
        DroppedDatabaseRows.MarkByName(payload, dropped, "rows", "top_by_total", "top_by_avg");
        if (edges is not null)
        {
            /* #12399: effective_start is the later of the two halves' starts, as the note says. */
            foreach (var (key, value) in edges)
            {
                if (value is not null)
                {
                    payload[key] = JsonSerializer.SerializeToNode(value, McpHelpers.JsonOptions);
                }
            }

            var served = $"{edges["served_start"]}";
            if (!notice.IsUnavailable && (notice.EffectiveStart is null || string.CompareOrdinal(served, notice.EffectiveStart) > 0))
            {
                payload["effective_start"] = served;
            }
        }

        return DarlingMcpWindowNotice.Finish(payload.ToJsonString(McpHelpers.JsonOptions), notice);
    }

    /// <summary>
    /// What the CPU half leaves out, in the field names <c>get_cpu_by_database</c> uses, or null when it covers the window. The end is named
    /// only when no raw rows were read after the rollup: the daily rollup, or an hourly one whose built end is unknown.
    /// </summary>
    internal static System.Collections.Generic.Dictionary<string, object?>? CpuEdgeFields(DarlingFinOpsDatabaseResourcesReader.CpuEdges? edges)
    {
        if (edges is null)
        {
            return null;
        }

        static string At(DateTime utc) => McpHelpers.FormatEffectiveStart(DateTime.SpecifyKind(utc, DateTimeKind.Utc))!;
        var grain = edges.Daily ? "daily" : "hourly";
        var parts = new System.Collections.Generic.List<string>();
        if (edges.StartDroppedFromUtc is DateTime from)
        {
            parts.Add($"the {grain} rollup counts whole buckets: the CPU figures from {At(from)} to {At(edges.ServedStartUtc)} are not included");
        }

        if (edges.MaterializedToUtc is DateTime built)
        {
            parts.Add($"the {grain} rollup is built only to {At(built)}; no CPU figure after it is included");
        }

        if (edges.EndUnknown)
        {
            parts.Add(edges.MaterializedToUtc is null
                ? $"how far the {grain} rollup is built is not known, so the newest CPU figures can be missing"
                : "for part of the CPU figures it is not known how far the rollup is built, so more of the newest ones can be missing");
        }

        return new System.Collections.Generic.Dictionary<string, object?>
        {
            ["window_edges_note"] = string.Join("; ", parts),
            ["served_start"] = At(edges.ServedStartUtc),
            ["start_dropped_from"] = edges.StartDroppedFromUtc is DateTime dropped ? At(dropped) : null,
            ["materialized_to"] = edges.MaterializedToUtc is DateTime end ? At(end) : null,
            ["end_unknown"] = edges.EndUnknown,
        };
    }

    /// <summary>
    /// #11918, #11944: the relation a CPU figure came from, in the words <c>get_cpu_by_database</c> uses for <c>cpu_source</c>. On a rollup
    /// tier it names the relations the stitched FROM item named (<paramref name="arms"/>).
    /// </summary>
    internal static string CpuSourceText(RetentionTier tier, bool wholeHours, System.Collections.Generic.IReadOnlyList<RollupCoverage.StitchedArm> arms, DateTime? rawFrom = null)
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

        if (rawFrom is DateTime newest)
        {
            parts.Add(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"collect.query_stats for the partial first hour and from {newest:yyyy-MM-dd HH:mm} UTC"));
        }

        return string.Join(", ", parts);
    }

    /// <summary>
    /// #11918, #11944: the relations whose floors say where the CPU half starts: raw query_stats, the io hourly rollup on the
    /// whole-hours route, and the relations each rollup tier's stitched FROM item reads. The earliest is where the CPU figures start.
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
    /// #11944: the word the window note puts before <c>query_stats</c>: <c>raw</c>, <c>rollup of</c>, or <c>raw and rolled-up</c> when the CPU half
    /// mixes them, because the note's floor is the earliest relation read and either kind can start it.
    /// </summary>
    internal static string CpuTierWord(DarlingFinOpsDatabaseResourcesReader.CpuReadRoute route)
    {
        var raw = route.RowsTier == RetentionTier.Raw || route.TopTier == RetentionTier.Raw;
        var rolledUp = route.RowsTier != RetentionTier.Raw || route.TopTier != RetentionTier.Raw || route.WholeHours is not null;
        return raw ? (rolledUp ? "raw and rolled-up" : "raw") : "rollup of";
    }

    /// <summary>
    /// #11918: the window notice of a database-resources answer. The CPU half can read a rollup past raw retention while the I/O half is
    /// always raw <c>file_io_stats</c>, so each is probed on its own and worded by <see cref="DarlingMcpWindowNotice.Build"/>.
    /// The note names whichever half starts the window later.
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
