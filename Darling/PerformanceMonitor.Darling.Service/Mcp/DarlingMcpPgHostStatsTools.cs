/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12100: <c>get_pg_host_stats</c>, the host CPU, memory, load average and free disk of a self-hosted PostgreSQL server, which no core PostgreSQL view reports. A STORED read of the
/// <c>pg_host_stats</c> collector through <see cref="DarlingPgHostStatsReader"/>. The collector reads the optional <c>system_stats</c> extension, so a server without it (or
/// without the grant on its functions) answers <c>precondition</c> naming the remedy, and an Aurora cluster answers <c>not_collected</c> with the engine as the reason.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgHostStatsTools
{
    /// <summary>The default window: a day of five-minute snapshots.</summary>
    internal const int DefaultHoursBack = 24;

    /// <summary>The longest window: a week, which <see cref="DarlingPgHostStatsReader.MaxRows"/> holds at the default five-minute cadence. A server collected every minute holds more, so the series is a page of the newest rows and the summary covers the whole window.</summary>
    internal const int MaxHoursBack = 168;

    /// <summary>The most points the series lists, newest last. A longer window is thinned to this many evenly spaced snapshots.</summary>
    internal const int MaxSeriesPoints = 48;

    /// <summary>The collector table the window notice probes.</summary>
    private const string CollectorTable = "pg_host_stats";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    private static double? Percent(long? part, long? whole) =>
        part is { } p && whole is { } w && w > 0 ? Math.Round(p * 100.0 / w, 2) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_host_stats"), Description(
        "Host CPU, memory, load average and free disk of a self-hosted PostgreSQL server, read through the optional system_stats extension. <<GUIDE>> " +
        "Core PostgreSQL reports none of these. The pg_host_stats collector (every 5 minutes) stores one row per snapshot: latest is the newest, summary covers every snapshot in the window, series lists up to 48 points oldest first. " +
        "At a collection interval of a minute or two a week holds more snapshots than one read returns: the series is then drawn from the newest 2100 only and series_truncated is true with series_oldest_at naming its first point, while summary still covers the whole window. " +
        "cpu busy_percent is a sample of a fraction of a second taken when the collector ran, with I/O wait counted as idle, not an average over the five minutes: judge a trend, not one point. " +
        "load_per_cpu is the 1-minute load average over cpu_count, and is null on Windows, which has no load average. memory used_percent is used over total as the extension reports it, and cache_bytes is stored beside it because whether used includes cache is the operating system's definition. " +
        "data_dir is the mount that holds data_directory (null when the login cannot see that setting), the figure to watch for free space, and disks[] lists every mount, largest first, with free_percent. " +
        "An absent extension answers status precondition naming CREATE EXTENSION system_stats, and a login without the grant answers precondition naming GRANT monitor_system_stats TO the monitoring login: pg_monitor does not cover the extension's functions. " +
        "An Aurora cluster answers not_collected because it does not allow the extension. Reads the pg_host_stats collector, never a monitored server. Status words: empty, unavailable, not_collected, precondition.")]
    public static async Task<string> GetPgHostStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of snapshots ending at as_of (default 24, most 168).")] int hours_back = DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var stored = await DarlingPgHostStatsReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, DarlingPgHostStatsReader.MaxRows + 1, cancellationToken);
            /* One row over the page proves the window holds more than the page: drop it and say so. The summary is its own aggregate over every row (#12100 review). */
            var seriesTruncated = stored.Count > DarlingPgHostStatsReader.MaxRows;
            if (seriesTruncated) stored.RemoveAt(stored.Count - 1);
            var stats = await DarlingPgHostStatsReader.ReadSummaryAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "summary and series cover only effective_start onward, so a short history understates the window.",
                emptyAnswer: stored.Count == 0, cancellationToken: cancellationToken);

            if (stored.Count == 0)
            {
                /* Engine first, so an Aurora target is never told to install an extension it cannot. Then the collector's own recorded outcome: EXTENSION_MISSING names
                   system_stats, PERMISSIONS names the grant. Only a collector that is running clean with no row in the window falls through to unavailable. */
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_host_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_host_stats", cancellationToken);
                if (unmet is not null) return unmet;

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No host snapshot in the {hours_back}-hour window ending {Format(windowEnd)}. The pg_host_stats collector runs every 5 minutes, so a window of a few minutes can be empty on a healthy server.",
                        notice.AsHints()),
                    cancellationToken, start);
            }

            var newest = stored[0];
            var cpuCount = newest.CpuCount;
            var oldestFirst = Enumerable.Reverse(stored).ToList();
            var series = Thin(oldestFirst, MaxSeriesPoints).Select(r => new
            {
                at = Format(r.CollectionTime),
                cpu_busy_percent = r.CpuBusyPercent,
                memory_used_percent = Percent(r.MemoryUsedBytes, r.MemoryTotalBytes),
                load_avg_1m = r.LoadAvg1M,
                data_dir_free_bytes = r.DataDirFreeBytes,
            }).ToList();

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                latest = new
                {
                    collected_at = Format(newest.CollectionTime),
                    cpu = new
                    {
                        busy_percent = newest.CpuBusyPercent,
                        user_percent = newest.CpuUserPercent,
                        system_percent = newest.CpuSystemPercent,
                        iowait_percent = newest.CpuIowaitPercent,
                        cpu_count = cpuCount,
                        cpu_cores = newest.CpuCores,
                    },
                    memory = new
                    {
                        total_bytes = newest.MemoryTotalBytes,
                        used_bytes = newest.MemoryUsedBytes,
                        free_bytes = newest.MemoryFreeBytes,
                        cache_bytes = newest.MemoryCacheBytes,
                        used_percent = Percent(newest.MemoryUsedBytes, newest.MemoryTotalBytes),
                        swap_total_bytes = newest.SwapTotalBytes,
                        swap_used_bytes = newest.SwapUsedBytes,
                    },
                    load = new
                    {
                        avg_1m = newest.LoadAvg1M,
                        avg_5m = newest.LoadAvg5M,
                        avg_15m = newest.LoadAvg15M,
                        load_per_cpu = newest.LoadAvg1M is { } l && cpuCount is > 0 ? Math.Round(l / cpuCount.Value, 3) : (double?)null,
                    },
                    data_dir = new
                    {
                        mount = newest.DataDirMount,
                        total_bytes = newest.DataDirTotalBytes,
                        used_bytes = newest.DataDirUsedBytes,
                        free_bytes = newest.DataDirFreeBytes,
                        free_percent = Percent(newest.DataDirFreeBytes, newest.DataDirTotalBytes),
                    },
                    disks = ParseDisks(newest.Disks),
                },
                summary = new
                {
                    samples = stats.Samples,
                    first_sample_at = Format(stats.FirstSampleAt),
                    last_sample_at = Format(stats.LastSampleAt),
                    cpu_busy_avg_percent = stats.CpuBusyAvgPercent is { } avg ? Math.Round(avg, 2) : (double?)null,
                    cpu_busy_max_percent = stats.CpuBusyMaxPercent is { } max ? Math.Round(max, 2) : (double?)null,
                    load_per_cpu_max = stats.LoadPerCpuMax is { } load ? Math.Round(load, 3) : (double?)null,
                    memory_used_max_percent = stats.MemoryUsedMaxPercent is { } mem ? Math.Round(mem, 2) : (double?)null,
                    data_dir_free_min_bytes = stats.DataDirFreeMinBytes,
                    data_dir_free_min_percent = Percent(stats.DataDirFreeMinBytes, stats.DataDirFreeMinTotalBytes),
                    data_dir_free_min_at = Format(stats.DataDirFreeMinAt),
                },
                series_truncated = seriesTruncated,
                series_oldest_at = seriesTruncated ? Format(oldestFirst[0].CollectionTime) : null,
                series_points = series.Count,
                series,
                note = "Times are UTC and sizes are bytes. summary covers every snapshot in the window, series only the newest rows when series_truncated is true. cpu busy_percent is a short sample, not a five-minute average, and counts I/O wait as idle. A null is a figure the host or the extension " +
                       "does not report (load on Windows, I/O wait on Windows, data_dir when the login cannot read data_directory), never zero.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_host_stats", ex);
        }
    }

    /// <summary>At most <paramref name="max"/> evenly spaced items, the first and the last always kept.</summary>
    internal static List<T> Thin<T>(List<T> items, int max)
    {
        if (items.Count <= max) return items;
        var picked = new List<T>(max);
        for (var i = 0; i < max; i++)
        {
            picked.Add(items[(int)Math.Round(i * (items.Count - 1) / (double)(max - 1))]);
        }
        return picked;
    }

    /// <summary>The stored <c>disks</c> JSON as a list with a free percent. An unparsable value is an empty list: the stored text came from the collector's own statement.</summary>
    internal static List<object> ParseDisks(string? json)
    {
        var list = new List<object>();
        if (string.IsNullOrEmpty(json)) return list;
        using var doc = JsonDocument.Parse(json);
        foreach (var d in doc.RootElement.EnumerateArray())
        {
            long? Bytes(string name) => d.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.Number ? v.GetInt64() : null;
            var total = Bytes("total_bytes");
            var free = Bytes("free_bytes");
            list.Add(new
            {
                mount = d.TryGetProperty("mount", out var m) && m.ValueKind == JsonValueKind.String ? m.GetString() : null,
                fs_type = d.TryGetProperty("fs_type", out var f) && f.ValueKind == JsonValueKind.String ? f.GetString() : null,
                total_bytes = total,
                used_bytes = Bytes("used_bytes"),
                free_bytes = free,
                free_percent = Percent(free, total),
            });
        }
        return list;
    }
}
