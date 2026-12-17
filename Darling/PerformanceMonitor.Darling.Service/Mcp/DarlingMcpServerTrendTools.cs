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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// <c>get_server_trend</c> (#4843): the per-server instance trends the desktop viewer charts on its CPU, Memory and
/// Overview, Activity, Latch / Spinlock and Collection Health, tempdb and File I/O tabs, behind one tool with a <c>metric</c> switch: <c>total_waits</c>,
/// <c>cpu_scheduler</c>, <c>memory_clerks</c>, <c>plan_cache</c>, <c>latch</c>, <c>spinlock</c>, <c>session_stats</c> and
/// <c>collector_duration</c>, <c>tempdb_file_io</c>, <c>tempdb_size</c> and <c>file_io_throughput</c>. Every metric reads the same SQL the viewer's chart reads
/// (<see cref="ServerTrendSql"/>), windowed on both sides, bucketed to the same width ladder as the other trend tools
/// (<see cref="TrendBuckets"/>), and ends with the shared <c>discontinuities[]</c> block.
///
/// <para>Points are stamped at the bucket's start. A field with no value is omitted rather than written as null,
/// except a cpu_scheduler count, which the shared SQL averages as 0 when a collection did not report it.
/// An empty window is a status envelope that tells a quiet window from a collector that never ran, and a
/// gated engine from both.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpServerTrendTools
{
    /// <summary>The metrics this tool serves, in the order its description lists them.</summary>
    internal static readonly string[] Metrics = ["total_waits", "cpu_scheduler", "memory_clerks", "plan_cache", "latch", "spinlock", "session_stats", "collector_duration", "tempdb_file_io", "tempdb_size", "file_io_throughput"];

    /// <summary>The most points an explicitly requested width may put on the wire, across every clerk series.</summary>
    internal const int MaxPoints = 1500;

    /// <summary>How many series (clerk types, latch classes, spinlocks or collectors) a call follows when the caller names none.</summary>
    internal const int DefaultClerkCount = 5;

    /// <summary>The most clerk types, or the most <c>names</c>, one call may name.</summary>
    internal const int MaxClerkCount = 10;

    private const string TrendGuide =
        " total_waits is every wait type summed into one wait_time_ms_per_second rate (summed wait time over the seconds it covered); a collection whose interval was unknowable is left out, not drawn as 0. cpu_scheduler points average the runnable, blocked and queued task counts; a count a collection did not report averages as 0, not as missing. memory_clerks gives one series per clerk type, in MB; clerk_types names them (comma-separated, up to 10, matched exactly), default the 5 heaviest in the window; named types with no samples in the window come back in missing_clerk_types. plan_cache gives single-use and multi-use plan cache MB. latch gives wait_time_ms_per_second and spinlock collisions_per_second, one series per latch class or spinlock name, as a rate over the seconds each collection covered (a collection whose interval was unknowable is left out); names narrows them (comma-separated, up to 10, matched exactly), default the 5 with the most wait time or collisions in the window, and named ones with no samples come back in missing_names. session_stats averages the server-wide session counts per bucket and carries the top application and host of the newest collection in each bucket. collector_duration gives one series per collector of its longest and average successful run and the run count per bucket; names narrows it, default the 5 with the longest run. tempdb_file_io gives one series per tempdb file of avg_read_latency_ms and avg_write_latency_ms (summed stall over summed operations; 0 when the file did no reads or writes in the bucket); names are tempdb file names, default the 5 with the most operations. tempdb_size is the allocated size, reserved plus unallocated MB, averaged per bucket. file_io_throughput gives read_mb_per_sec and write_mb_per_sec per file, named database.file (for example tempdb.tempdev), as bytes over the seconds each collection covered; a collection whose interval was unknowable is left out; names narrows them, default the 5 with the most bytes. Everything else is a level, averaged per bucket.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_server_trend"), Description(
        "Gets one instance trend over time in buckets, ending at as_of. metric is one of total_waits, cpu_scheduler, memory_clerks, plan_cache, latch, spinlock, session_stats, collector_duration, tempdb_file_io, tempdb_size, file_io_throughput. A quiet window answers empty; unavailable means the collector has never run; not_collected covers a gated engine. No CPU % metric (cpu_scheduler is runnable-task counts): use get_cpu_utilization. total_waits names no wait type: use get_wait_stats. file_io_throughput is MB/s only: latency is get_file_io_trend. <<GUIDE>>" + TrendGuide + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetServerTrend(
        NpgsqlDataSource postgres,
        [Description("Required. One of total_waits, cpu_scheduler, memory_clerks, plan_cache, latch, spinlock, session_stats, collector_duration, tempdb_file_io, tempdb_size, file_io_throughput.")] string metric,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("memory_clerks only: clerk types, comma-separated, exact case. Default the 5 heaviest.")] string? clerk_types = null,
        [Description("Series names, exact case; default top 5.")] string? names = null,
        CancellationToken cancellationToken = default) =>
        GetServerTrend(postgres, metric, server_name, hours_back, as_of, bucket_minutes, clerk_types, names, TrendBudget.Mcp(MaxPoints), cancellationToken);

    /// <summary>get_server_trend under an explicit <paramref name="budget"/>: the MCP tool passes its own, the web
    /// viewer's <c>/api/read</c> mirror passes <see cref="TrendBudget.Chart"/>.</summary>
    internal static async Task<string> GetServerTrend(
        NpgsqlDataSource postgres, string? metric, string? server_name, int hours_back, string? as_of, int? bucket_minutes,
        string? clerk_types, string? names, TrendBudget budget, CancellationToken cancellationToken = default)
    {
        var name = (metric ?? string.Empty).Trim().ToLowerInvariant();
        if (!Metrics.Contains(name, StringComparer.Ordinal))
        {
            return McpHelpers.Refusal(
                "metric",
                $"Invalid metric '{metric}'. Must be one of: {string.Join(", ", Metrics)}.");
        }

        if (!string.IsNullOrWhiteSpace(clerk_types) && name != "memory_clerks")
        {
            return McpHelpers.Refusal("clerk_types", $"clerk_types applies to metric memory_clerks only, not {name}. Omit it.");
        }

        var kind = SeriesOf(name);
        if (!string.IsNullOrWhiteSpace(names) && (kind is null || kind.Param != "names"))
        {
            return McpHelpers.Refusal("names", $"names applies to metrics latch, spinlock, collector_duration, tempdb_file_io and file_io_throughput only, not {name}. Omit it.");
        }

        var selected = ParseClerks(kind?.Param == "names" ? names : clerk_types);
        if (selected.Count > MaxClerkCount)
        {
            return McpHelpers.Refusal(kind?.Param ?? "clerk_types", $"{kind?.Param ?? "clerk_types"} names {selected.Count} {kind?.Noun ?? "clerk types"}; at most {MaxClerkCount} per call.");
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var widthError = TrendBuckets.ValidateWidth(bucket_minutes);
        if (widthError != null) return widthError;

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);

            if (kind is not null)
            {
                if (selected.Count == 0)
                {
                    selected = await ReadTopNamesAsync(postgres, kind, resolved.ServerId, start, end, name, cancellationToken);
                }

                if (selected.Count == 0)
                {
                    return await EmptyAsync(postgres, resolved, name, start, end, hours_back, cancellationToken);
                }
            }

            /* A session_stats point carries twelve fields, four of them text, so it is sized as several single-field points. */
            var seriesCount = kind is not null ? selected.Count : name == "session_stats" ? SessionPointWeight : 1;
            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, seriesCount, budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var envelope = new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["metric"] = name,
                ["hours_back"] = hours_back,
                ["bucket"] = TrendBuckets.Word(bucketMinutes),
                ["bucket_minutes"] = bucketMinutes,
                ["aggregate_note"] = Note(name, bucketMinutes, bucket_minutes is not null, budget.AutoFor(seriesCount)),
            };

            if (kind is not null)
            {
                var series = await ReadSeriesAsync(postgres, name, kind, resolved.ServerId, selected, start, end, bucketMinutes, cancellationToken);
                var named = !string.IsNullOrWhiteSpace(kind.Param == "names" ? names : clerk_types);
                if (series.Count == 0)
                {
                    return named
                        ? await NoNamedSeriesAsync(postgres, resolved, kind, selected, start, end, hours_back, name, cancellationToken)
                        : await EmptyAsync(postgres, resolved, name, start, end, hours_back, cancellationToken);
                }

                var missing = named ? selected.Where(c => !series.ContainsKey(c)).ToList() : [];
                if (missing.Count > 0)
                {
                    envelope[kind.Missing] = missing;
                }

                envelope["series"] = selected
                    .Where(series.ContainsKey)
                    .Select(c => new Dictionary<string, object?> { [kind.Key] = c, ["trend"] = series[c] })
                    .ToList();
            }
            else
            {
                var points = await ReadPointsAsync(postgres, name, resolved.ServerId, start, end, bucketMinutes, cancellationToken);
                if (points.Count == 0)
                {
                    return await EmptyAsync(postgres, resolved, name, start, end, hours_back, cancellationToken);
                }

                envelope["trend"] = points;
            }

            /* #7010: the window-floor notice, on the collector table the metric reads. */
            var dataNotice = await NoticeAsync(postgres, resolved.ServerName, Describe(name).Collector, start, end, emptyAnswer: false, cancellationToken);
            if (!dataNotice.IsUnavailable)
            {
                envelope["effective_start"] = dataNotice.EffectiveStart;
                envelope["window_truncated"] = dataNotice.WindowTruncated;
                envelope["truncation_note"] = dataNotice.TruncationNote;
            }

            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, start, end, cancellationToken);
            envelope[BaselineDiscontinuities.PayloadKey] = BaselineDiscontinuities.ToPayload(discontinuities);
            return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_server_trend", ex);
        }
    }

    /// <summary>The clerk types a caller named: trimmed, de-duplicated, in the order given.</summary>
    internal static List<string> ParseClerks(string? clerkTypes) =>
        string.IsNullOrWhiteSpace(clerkTypes)
            ? []
            : clerkTypes.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).Distinct(StringComparer.Ordinal).ToList();

    /// <summary>The fields each metric's points carry, in column order after the bucket stamp. Notes may name only these.</summary>
    internal static string[] Fields(string metric) => metric switch
    {
        "total_waits" => ["wait_time_ms_per_second"],
        "cpu_scheduler" => ["runnable_tasks", "blocked_tasks", "queued_requests"],
        "memory_clerks" => ["memory_mb"],
        "latch" => ["wait_time_ms_per_second"],
        "spinlock" => ["collisions_per_second"],
        "session_stats" => SessionFields,
        "collector_duration" => ["max_duration_ms", "avg_duration_ms", "run_count"],
        "tempdb_file_io" => ["avg_read_latency_ms", "avg_write_latency_ms"],
        "tempdb_size" => ["allocated_mb"],
        "file_io_throughput" => ["read_mb_per_sec", "write_mb_per_sec"],
        _ => ["single_use_mb", "multi_use_mb"],
    };

    private static readonly string[] SessionFields =
    [
        "total_sessions", "running_sessions", "sleeping_sessions", "background_sessions", "dormant_sessions",
        "idle_sessions_over_30min", "sessions_waiting_for_memory", "databases_with_connections",
        "top_application_name", "top_application_connections", "top_host_name", "top_host_connections",
    ];

    /// <summary>How many single-field points one session_stats point weighs when the bucket width is sized to the response budget.</summary>
    internal const int SessionPointWeight = 4;

    /// <summary>How a metric that follows named series is read: the series key in the answer, the parameter that names them,
    /// the answer key that reports the ones with no samples, and the plural noun the miss note uses.</summary>
    internal sealed record SeriesKind(string Key, string Param, string Missing, string Noun, string HeaviestKey);

    /// <summary>The series shape of a metric, or null for a metric that is one series.</summary>
    internal static SeriesKind? SeriesOf(string metric) => metric switch
    {
        "memory_clerks" => new("clerk_type", "clerk_types", "missing_clerk_types", "clerk types", "heaviest_clerk_types"),
        "latch" => new("latch_class", "names", "missing_names", "latch classes", "top_names"),
        "spinlock" => new("spinlock_name", "names", "missing_names", "spinlocks", "top_names"),
        "collector_duration" => new("collector_name", "names", "missing_names", "collectors", "top_names"),
        "tempdb_file_io" => new("file_name", "names", "missing_names", "tempdb files", "top_names"),
        "file_io_throughput" => new("file_label", "names", "missing_names", "files", "top_names"),
        _ => null,
    };

    /// <summary>The note that tells a reader how each point was rolled up. It names only fields the metric emits.</summary>
    internal static string Note(string metric, int bucketMinutes, bool requested, int budgetPoints)
    {
        var stamp = $"is stamped at the bucket's start (a point in the window's first bucket at the window's start). ";
        if (metric == "total_waits")
        {
            return $"Each point summarizes the collections in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
                + "wait_time_ms_per_second is recomputed from the summed wait time over the seconds the collections covered, never averaged from per-collection rates, so a bucket the window cuts short still holds a true rate. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        if (metric is "latch" or "spinlock")
        {
            var field = Fields(metric)[0];
            return $"Each point summarizes the collections in one {TrendBuckets.Adjective(bucketMinutes)} bucket of one series and {stamp}"
                + $"{field} is recomputed from the summed delta over the seconds the collections covered, never averaged from per-collection rates; a collection whose interval was unknowable is left out. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        if (metric == "collector_duration")
        {
            return $"Each point summarizes the successful runs of one collector in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
                + "max_duration_ms is the longest run in the bucket, so a slow run shows however wide the bucket is; avg_duration_ms is the average and run_count the number of runs. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        if (metric == "tempdb_file_io")
        {
            return $"Each point summarizes the collections of one tempdb file in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
                + "avg_read_latency_ms and avg_write_latency_ms are recomputed from the summed stall time over the summed operations, never averaged from per-collection latencies; a collection whose interval was unknowable is left out; a bucket with usable rows but no reads (or no writes) reads 0 for that side, and a bucket with no usable read row at all (writes only) is left out. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        if (metric == "file_io_throughput")
        {
            return $"Each point summarizes the collections of one file in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
                + "read_mb_per_sec and write_mb_per_sec are recomputed from the summed bytes over the seconds the collections covered, never averaged from per-collection rates; a collection whose interval was unknowable is left out. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        if (metric == "tempdb_size")
        {
            return $"Each point averages the collections in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
                + "allocated_mb is the average reserved space plus the average unallocated space, a level, never summed across collections. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        if (metric == "session_stats")
        {
            return $"Each point averages the collections in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
                + "The session counts are levels, averaged, never summed; top_application_name, top_application_connections, top_host_name and top_host_connections are the newest collection's own values in the bucket. A count a collection did not report averages as 0. "
                + TrendBuckets.Sizing(requested, budgetPoints);
        }

        var zero = metric == "cpu_scheduler" ? " A count a collection did not report averages as 0." : string.Empty;
        return $"Each point averages the samples in one {TrendBuckets.Adjective(bucketMinutes)} bucket and {stamp}"
            + $"A level is averaged, never summed, so a spike inside a bucket is smoothed into its average; narrow the bucket to see it.{zero} "
            + TrendBuckets.Sizing(requested, budgetPoints);
    }

    /// <summary>The three window-floor keys added to a hints dictionary; none when the probe failed.</summary>
    private static Dictionary<string, object?> AddNotice(Dictionary<string, object?> hints, McpWindowNotice notice)
    {
        if (!notice.IsUnavailable)
        {
            hints["effective_start"] = notice.EffectiveStart;
            hints["window_truncated"] = notice.WindowTruncated;
            hints["truncation_note"] = notice.TruncationNote;
        }

        return hints;
    }

    /// <summary>
    /// #7010: the window-floor notice of the metric's collector table (the collection log for collector_duration, which reads the log itself).
    /// </summary>
    private static Task<McpWindowNotice> NoticeAsync(
        NpgsqlDataSource postgres, string serverName, string collector, DateTime start, DateTime end, bool emptyAnswer, CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(
                postgres,
                collector == "collection_log" ? DataWindowFloor.Source.ForCollectionLog() : DataWindowFloor.Source.ForCollectorTable(collector),
                serverName, start, end, cancellationToken),
            start, end, collector, emptyAnswer: emptyAnswer, cancellationToken: cancellationToken);

    /// <summary>Series were named and none has a sample in the window: say so, and list what the window did record.</summary>
    private static async Task<string> NoNamedSeriesAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, SeriesKind kind, List<string> named, DateTime start, DateTime end,
        int hoursBack, string metric, CancellationToken cancellationToken)
    {
        var heaviest = await ReadTopNamesAsync(postgres, kind, resolved.ServerId, start, end, metric, cancellationToken);
        if (heaviest.Count == 0)
        {
            return await EmptyAsync(postgres, resolved, metric, start, end, hoursBack, cancellationToken);
        }

        var spelling = kind.Param == "names" ? "Names" : "Clerk types";
        var notice = await NoticeAsync(postgres, resolved.ServerName, Describe(metric).Collector, start, end, emptyAnswer: false, cancellationToken);
        return McpHelpers.Status(
            "empty",
            $"None of the named {kind.Noun} were recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. {spelling} are matched exactly, so check the spelling and case. The window does hold others: {kind.HeaviestKey} lists the top of them.",
            AddNotice(new Dictionary<string, object?> { [kind.Missing] = named, [kind.HeaviestKey] = heaviest }, notice));
    }

    private static (string Sql, string Collector, string EverSql, string What) Describe(string metric) => metric switch
    {
        "total_waits" => (ServerTrendSql.TotalWaits, "wait_stats", ServerTrendSql.HasAnyWaits, "wait statistics"),
        "cpu_scheduler" => (ServerTrendSql.CpuScheduler, "cpu_scheduler_stats", ServerTrendSql.HasAnyCpuScheduler, "CPU scheduler samples"),
        "memory_clerks" => (string.Empty, "memory_clerks", ServerTrendSql.HasAnyMemoryClerks, "memory clerk samples"),
        "latch" => (string.Empty, "latch_stats", ServerTrendSql.HasAnyLatch, "latch statistics"),
        "spinlock" => (string.Empty, "spinlock_stats", ServerTrendSql.HasAnySpinlock, "spinlock statistics"),
        "session_stats" => (ServerTrendSql.SessionSummary, "session_stats", ServerTrendSql.HasAnySessionSummary, "session summary samples"),
        "collector_duration" => (string.Empty, "collection_log", ServerTrendSql.HasAnyCollectionLog, "collector runs"),
        "tempdb_file_io" => (string.Empty, "file_io_stats", ServerTrendSql.HasAnyTempDbFileIo, "tempdb file I/O samples"),
        "tempdb_size" => (ServerTrendSql.TempDbSize, "tempdb_stats", ServerTrendSql.HasAnyTempDb, "tempdb space samples"),
        "file_io_throughput" => (string.Empty, "file_io_stats", ServerTrendSql.HasAnyFileIo, "file I/O samples"),
        _ => (ServerTrendSql.PlanCache, "plan_cache_stats", ServerTrendSql.HasAnyPlanCache, "plan cache samples"),
    };

    /// <summary>The two kinds of nothing, plus the gated engine: asked only on the path that already found no rows.</summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, (int ServerId, string ServerName, string DisplayName) resolved, string metric, DateTime start, DateTime end, int hoursBack,
        CancellationToken cancellationToken)
    {
        var (_, collector, everSql, what) = Describe(metric);
        /* One literal per metric, so the engine-capability census can read which collectors this tool asks about. */
        var gated = metric switch
        {
            "total_waits" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "wait_stats", cancellationToken),
            "cpu_scheduler" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "cpu_scheduler_stats", cancellationToken),
            "memory_clerks" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_clerks", cancellationToken),
            "latch" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "latch_stats", cancellationToken),
            "spinlock" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "spinlock_stats", cancellationToken),
            "session_stats" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "session_stats", cancellationToken),
            "collector_duration" => null,
            "tempdb_file_io" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", cancellationToken),
            "tempdb_size" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "tempdb_stats", cancellationToken),
            "file_io_throughput" => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", cancellationToken),
            _ => await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "plan_cache_stats", cancellationToken),
        };
        if (gated != null)
        {
            return gated;
        }

        /* #6439: an Azure SQL Database never has tempdb file rows (file_io_stats runs there but sees only the user database's
           files), so the tempdb file I/O read says the permanent engine gap instead of "check that collection is running". */
        if (metric == "tempdb_file_io"
            && await DarlingEngineCapability.TempDbFileIoNotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken) is { } azureGap)
        {
            return azureGap;
        }

        /* #6177: the tempdb reads are fed by the tempdb DMVs, which a contained database user on Azure SQL Database is
           refused on every run. That is a setup step (a server login in ##MS_ServerStateReader##), so it answers
           precondition with the one message the Collection Health row and get_tempdb_trend carry, not "check that
           collection is running". tempdb_file_io is asked about too: its rows arrive with the same tempdb read. */
        if (metric is "tempdb_size" or "tempdb_file_io"
            && await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.ServerName, "tempdb_stats", cancellationToken) is { } refused)
        {
            return refused;
        }

        await using var command = postgres.CreateCommand(everSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, resolved.ServerId);
        var everCollected = await command.ExecuteScalarAsync(cancellationToken) is not null;

        /* #7010: the window-floor notice, only where the server HAS collected the metric (a never-collected server answers bare: there is no window
           to be short of data). Under hints, because a window the store does not reach back to is not a true negative. */
        var notice = everCollected ? await NoticeAsync(postgres, resolved.ServerName, collector, start, end, emptyAnswer: true, cancellationToken) : McpWindowNotice.Unavailable;
        /* #7167: these metrics are periodic snapshots, so no rows in a cut window is not a quiet window, and an offline server answers unavailable, as the get_pg_* reads do. */
        var answer = everCollected
            ? DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status(
                "empty",
                McpHelpers.QuietUnlessCut(
                    notice.WindowTruncated, notice.EffectiveStart,
                    factual: $"No {what} recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}",
                    coveredClaim: ". This server HAS collected them before, so this window is genuinely quiet rather than broken - widen hours_back to find the most recent samples."),
                notice.AsHints()), notice)
            : McpHelpers.Status(
                "unavailable",
                metric == "tempdb_file_io"
                    ? $"No {what} have EVER been recorded for {resolved.DisplayName}. This is not an empty window - the {collector} collector has stored no rows for the tempdb files of this server (it may have stored other databases' files). Check that collection is running and that the server is enabled."
                    : $"No {what} have EVER been recorded for {resolved.DisplayName}. This is not an empty window - the {collector} collector has stored nothing at all for this server. Check that collection is running and that the server is enabled.");
        return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, end, answer, cancellationToken, start);
    }

    private static async Task<List<string>> ReadTopNamesAsync(
        NpgsqlDataSource postgres, SeriesKind kind, int serverId, DateTime start, DateTime end, string metric, CancellationToken cancellationToken)
    {
        var items = new List<string>();
        var topSql = metric switch
        {
            "latch" => ServerTrendSql.TopLatchClasses,
            "spinlock" => ServerTrendSql.TopSpinlocks,
            "collector_duration" => ServerTrendSql.TopCollectors,
            "tempdb_file_io" => ServerTrendSql.TopTempDbFiles,
            "file_io_throughput" => ServerTrendSql.TopIoFiles,
            _ => ServerTrendSql.TopMemoryClerks,
        };
        await using var command = postgres.CreateCommand(topSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, start, end);
        DarlingMcpReadParameters.AddInt(command, DefaultClerkCount);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(reader.GetString(0));
        }

        return items;
    }

    private static async Task<Dictionary<string, List<Dictionary<string, object?>>>> ReadSeriesAsync(
        NpgsqlDataSource postgres, string metric, SeriesKind kind, int serverId, List<string> selected, DateTime start, DateTime end, int bucketMinutes,
        CancellationToken cancellationToken)
    {
        var fields = Fields(metric);
        var sql = metric switch
        {
            "latch" => ServerTrendSql.LatchWaits(selected.Count),
            "spinlock" => ServerTrendSql.SpinlockCollisions(selected.Count),
            "collector_duration" => ServerTrendSql.CollectorDurations(selected.Count),
            "tempdb_file_io" => ServerTrendSql.TempDbFileIo(selected.Count),
            "file_io_throughput" => ServerTrendSql.FileIoThroughput(selected.Count),
            _ => ServerTrendSql.MemoryClerks(selected.Count),
        };
        var series = new Dictionary<string, List<Dictionary<string, object?>>>(StringComparer.Ordinal);
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, start, end);
        foreach (var item in selected)
        {
            DarlingMcpReadParameters.AddText(command, item);
        }

        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var key = reader.GetString(0);
            if (!series.TryGetValue(key, out var list))
            {
                list = [];
                series[key] = list;
            }

            var point = new Dictionary<string, object?> { ["time"] = Stamp(reader.GetDateTime(1)) };
            for (var i = 0; i < fields.Length; i++)
            {
                AddNumber(point, fields[i], reader, i + 2);
            }

            list.Add(point);
        }

        return series;
    }

    private static async Task<List<Dictionary<string, object?>>> ReadPointsAsync(
        NpgsqlDataSource postgres, string metric, int serverId, DateTime start, DateTime end, int bucketMinutes,
        CancellationToken cancellationToken)
    {
        var fields = Fields(metric);

        var items = new List<Dictionary<string, object?>>();
        await using var command = postgres.CreateCommand(Describe(metric).Sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, start, end);
        DarlingMcpReadParameters.AddInt(command, bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var point = new Dictionary<string, object?> { ["time"] = Stamp(reader.GetDateTime(0)) };
            for (var i = 0; i < fields.Length; i++)
            {
                AddNumber(point, fields[i], reader, i + 1);
            }

            items.Add(point);
        }

        return items;
    }

    /// <summary>Adds a number, a text column as it is, or nothing when the column is NULL. A number is rounded to 2 places, except a rate
    /// (a column named <c>..._per_sec</c> or <c>..._per_second</c>), which keeps 4 significant digits and never fewer than 2 places (#7586): a
    /// file moving 0.0042 MB/s is not 0, and a steady small rate is not a line that jumps between 0.01 and 0.02.</summary>
    private static void AddNumber(Dictionary<string, object?> point, string key, NpgsqlDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal))
        {
            return;
        }

        point[key] = reader.GetFieldType(ordinal) switch
        {
            var type when type == typeof(string) => reader.GetString(ordinal),
            var type when type == typeof(int) => reader.GetInt32(ordinal),
            _ => Rounded(reader.GetDouble(ordinal), IsRate(key)),
        };
    }

    internal static bool IsRate(string key) => key.EndsWith("_per_sec", StringComparison.Ordinal) || key.EndsWith("_per_second", StringComparison.Ordinal);

    /// <summary>2 places, or for a rate 4 significant digits (at least 2 places): 0.0042 stays 0.0042, 1234.5678 reads 1234.57.</summary>
    internal static double Rounded(double value, bool rate)
    {
        if (!rate || value == 0 || !double.IsFinite(value))
        {
            return Math.Round(value, 2);
        }

        var places = Math.Clamp(3 - (int)Math.Floor(Math.Log10(Math.Abs(value))), 2, 15);
        return Math.Round(value, places);
    }

    /* #11922: the store's collection_time is UTC, so a point's time carries the Z like every other instant in the reply. */
    private static string Stamp(DateTime value) => McpHelpers.FormatUtcInstant(value);
}
