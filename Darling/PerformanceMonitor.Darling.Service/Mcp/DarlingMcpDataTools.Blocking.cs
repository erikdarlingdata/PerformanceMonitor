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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpDataTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_current_waits_trend"), Description("Gets the two Current Waits series over time for a server: waiting-task total wait duration per wait type, and blocked-session counts per database, in time buckets. Each point is the figure of ONE collection averaged over every collection that ran in its bucket, a collection with nothing waiting or blocked counting as 0 (with the largest single collection as peak_* and the number of collections that ran as collection_count), so a wider bucket never reads as a bigger wait and a series seen in 1 of 60 collections reads about 1/60 of one seen in all 60. get_waiting_tasks answers 'what is waiting right now' and can never say whether it is worse than an hour ago: this is that question. Use it to tell a server that is always mildly blocked from one that just started, and to see which database owns the blocking over the window rather than in one snapshot." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetCurrentWaitsTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 4. No upper bound (this read exists to look further back than the 168-hour reads allow); a negative or zero value is refused rather than read as its absolute value.")] [HoursBackLimit(HoursBackLimitAttribute.None)] int hours_back = 4,
        [Description("Limit the blocked-session series to one database. Omit for all databases. Sessions listed as (unknown database) have no name to filter on.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetCurrentWaitsTrend(
            postgres, server_name, hours_back, DatabaseFilter.One(database_name), as_of, bucket_minutes,
            TrendBudget.Mcp(TrendBuckets.WaitMaxPoints), cancellationToken);

    /// <summary>
    /// #5244: <see cref="GetCurrentWaitsTrend(NpgsqlDataSource,string,int,string,string,int?,CancellationToken)"/> over a SET of databases.
    /// The list limits the blocked-session series only, since the waiting-task series is per wait type. The both-series-empty answers name no
    /// database, because the unfiltered waiting-task series is empty too.
    /// </summary>
    internal static Task<string> GetCurrentWaitsTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, DatabaseFilter databases, string? as_of,
        CancellationToken cancellationToken = default) =>
        GetCurrentWaitsTrend(postgres, server_name, hours_back, databases, as_of, null, TrendBudget.Mcp(TrendBuckets.WaitMaxPoints), cancellationToken);

    /// <summary>
    /// get_current_waits_trend under an explicit <paramref name="budget"/> (#7877, #7904): the MCP tool passes
    /// <see cref="TrendBuckets.WaitMaxPoints"/>'s own, the web <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>. The bucket width covers
    /// the wait types plus the databases in the window, because the budget counts points across every series.
    /// </summary>
    internal static async Task<string> GetCurrentWaitsTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, DatabaseFilter databases, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* ValidateUncappedWindow, deliberately NOT ValidateWindow. These three reads have never capped
           hours_back, so routing them through the shared validator would impose the 168-hour ceiling every
           other read carries and take reach away from exactly the read whose premise is looking FURTHER back
           than the default. What they no longer do is Math.Abs() a negative span (#3541 A13): a window that
           ends before it starts is a caller error, and flipping the sign answered a different question with
           nothing to say so. Refused, like every other unusable parameter here. */
        var anchorError = DarlingReadWindow.ValidateUncapped(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        /* An unusable width is refused before anything is read; the cap waits for the series count, as get_file_io_trend does. */
        var widthError = TrendBuckets.ValidateWidth(bucket_minutes);
        if (widthError != null) return widthError;

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);

            var seriesCount = await DarlingDataReader.CountWaitingTaskSeriesAsync(postgres, resolved.ServerId, start, end, cancellationToken)
                + await DarlingDataReader.CountBlockedSessionSeriesAsync(postgres, resolved.ServerId, start, end, databases, cancellationToken);
            var bucketError = TrendBuckets.Resolve(
                hours_back, bucket_minutes, Math.Max(1, seriesCount), budget, out var bucketMinutes,
                "Narrow hours_back, move as_of, or filter database_name to read this.");
            if (bucketError != null) return bucketError;
            var overTarget = TrendBuckets.PointsOverTarget(hours_back, bucketMinutes, Math.Max(1, seriesCount), budget.AutoFor(Math.Max(1, seriesCount)), bucket_minutes is not null);

            var waits = await DarlingDataReader.GetWaitingTaskTrendAsync(postgres, resolved.ServerId, start, end, bucketMinutes, cancellationToken);
            var blocked = await DarlingDataReader.GetBlockedSessionTrendAsync(
                postgres, resolved.ServerId, start, end, databases, bucketMinutes, cancellationToken);

            if (waits.Count == 0 && blocked.Count == 0)
            {
                /*
                    Both series empty is two facts again, and here the wrong one is actively reassuring:
                    "nothing was waiting" reads as an all-clear, while the truth may be that the
                    waiting_tasks collector never ran. A caller told all-clear stops looking.
                */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or healthy-empty message. */
                var precondition = await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", (start, windowEnd), cancellationToken);
                if (precondition != null)
                {
                    return precondition;
                }

                var everCollected = await DarlingDataReader.HasAnyWaitingTaskSampleAsync(postgres, resolved.ServerId, cancellationToken);
                /* #7010: the empty answers carry the window floor under hints, and a cut window does not claim an all-clear. waiting_tasks is
                   the probe's table (both series window on collection_time). */
                var emptyNotice = await TableNoticeAsync(postgres, "waiting_tasks", resolved.ServerName, start, end, emptyAnswer: true, cancellationToken);

                /* #6453: no row EVER stored is not "unavailable" when the collector's own newest run completed clean: the
                   server was sampled and had nothing waiting, which is what get_collection_health calls HEALTHY. */
                var healthyEmpty = everCollected
                    ? null
                    : await DarlingRuntimePrecondition.HealthyEmptyMessageAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "waiting_tasks", "waiting-task samples", (start, end), cancellationToken);
                if (healthyEmpty != null)
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, end, McpHelpers.Status("empty", healthyEmpty, emptyNotice.AsHints()), cancellationToken, start);
                }

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, end, everCollected
                    ? McpHelpers.Status(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"Nothing was waiting on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". The collector has sampled this server, so this is a genuine all-clear for the window rather than missing data."),
                        emptyNotice.AsHints())
                    : McpHelpers.Status(
                        "unavailable",
                        $"No waiting-task samples have EVER been recorded for {resolved.DisplayName}, so this is NOT an all-clear: there is nothing to read. Check that collection is running for this server before concluding it was quiet.",
                        emptyNotice.AsHints()), cancellationToken, start);
            }

            var notice = await TableNoticeAsync(postgres, "waiting_tasks", resolved.ServerName, start, end, emptyAnswer: false, cancellationToken);
            var head = new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["hours_back"] = hours_back,
                ["effective_start"] = notice.EffectiveStart,
                ["window_truncated"] = notice.WindowTruncated,
                ["truncation_note"] = notice.TruncationNote,
                /* #5244: the name for one database, "the chosen databases" for two or more, null for all. */
                ["database_name"] = databases.Describe(),
            };
            /* One builder for both SKUs' envelope (TrendPayloads), so the keys and the meaning of each figure cannot drift. */
            return DarlingMcpWindowNotice.Finish(
                TrendPayloads.CurrentWaitsTrend(head, waits, blocked, bucketMinutes, bucket_minutes is not null, budget.AutoPoints, overTarget), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_current_waits_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_blocking_stats"), Description("Gets blocking SEVERITY over time for a server: per-minute blocking duration (event count, total, max and average wait) and per-minute deadlock severity (victim count plus total, max and average wait across every process in the graphs). get_blocking_trend and get_deadlock_trend count incidents; this is how BAD they were. Ten one-second blocks and one ten-minute block are the same count and are not the same problem, which is the distinction this read exists to make. The source key names the collector that answered: blocked-process-report, or DMV snapshot for the minutes with no report (judged per database on Azure SQL Database), or both, and then count_note says what a minute counts. The windows key holds each series' watched_ranges: in one, a minute with no row is one where the collector found nothing (a snapshot sees only its own moment, and lost events are named apart). Null when the series has no rows, too few runs tell, or the runs could not be read." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetBlockingStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24. No upper bound (this read exists to look further back than the 168-hour reads allow); a negative or zero value is refused rather than read as its absolute value.")] [HoursBackLimit(HoursBackLimitAttribute.None)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit the blocking series to one database. Omit for all databases.")] string? database_name = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetBlockingStats(postgres, server_name, hours_back, DatabaseFilter.One(database_name), as_of, registryState, logger, cancellationToken);

    /// <summary>
    /// #5244: <see cref="GetBlockingStats(NpgsqlDataSource,string,int,string,string,MonitoredServerRegistryState,ILogger,CancellationToken)"/> with the blocking series limited to
    /// a SET of databases. The deadlock series always covers every database, so the texts say "blocking or deadlocks". The
    /// empty answer names the chosen databases rather than claiming the whole window was clear.
    /// </summary>
    internal static async Task<string> GetBlockingStats(
        NpgsqlDataSource postgres, string? server_name, int hours_back, DatabaseFilter databases, string? as_of,
        MonitoredServerRegistryState? registryState = null, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* ValidateUncappedWindow, deliberately NOT ValidateWindow. These three reads have never capped
           hours_back, so routing them through the shared validator would impose the 168-hour ceiling every
           other read carries and take reach away from exactly the read whose premise is looking FURTHER back
           than the default. What they no longer do is Math.Abs() a negative span (#3541 A13): a window that
           ends before it starts is a caller error, and flipping the sign answered a different question with
           nothing to say so. Refused, like every other unusable parameter here. */
        var anchorError = DarlingReadWindow.ValidateUncapped(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);

            var blocking = await DarlingDataReader.GetBlockingDurationStatsAsync(postgres, resolved.ServerId, start, end, databases, cancellationToken);

            /* Parsed and bucketed by the shared aggregator rather than re-derived here: a second copy of
               "what counts as a victim" is how two surfaces end up disagreeing about one deadlock. */
            var graphs = await DarlingDataReader.GetDeadlockGraphsAsync(postgres, resolved.ServerId, start, end, cancellationToken);
            var deadlocks = DeadlockSeverityAggregator.Aggregate(graphs);

            if (blocking.Count == 0 && deadlocks.Count == 0)
            {
                /*
                    The denominator is whether we LOOKED, not whether we ever FOUND anything. Blocking and
                    deadlocks are edge tables: a server collected perfectly for months that simply never
                    blocked has no rows at all, so asking "was an event ever captured" answers no and
                    reports a healthy server as uncollected -- the reassuring-answer failure inverted, and
                    a false alarm sends someone to fix collection that is working.

                    So the watched-range rule (#12948) is asked for each half: the deadlock collector, and either of the
                    two blocking collectors.
                */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the blocked-process-report collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "blocked_process_report", (start, windowEnd), cancellationToken)
                    /* get_blocking_stats also reads the deadlocks collector, so its newest run is asked second. */
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "deadlocks", (start, windowEnd), cancellationToken);
                if (precondition != null)
                {
                    return precondition;
                }

                var blockingWatch = await WatchVerdictAsync(postgres, resolved.ServerName, start, end, false, logger, cancellationToken, "blocked_process_report", "dmv_blocking_snapshot");
                var deadlockWatch = await WatchVerdictAsync(postgres, resolved.ServerName, start, end, false, logger, cancellationToken, "deadlocks");
                /* #12948: the sentence claims both halves, so both have to be watched. */
                var emptyNotice = await BlockingStatsNoticeAsync(
                    postgres, resolved.ServerName, start, end, null, null, emptyAnswer: true, logger, cancellationToken, WatchVerdict.Both(deadlockWatch, blockingWatch));
                /* #8146: this read spans the blocked-process reports and the deadlocks, so the ring-buffer loss of either collector counts. */
                var emptyLoss = await ReadBlockingStatsLossAsync(postgres, resolved.ServerId, start, end, cancellationToken);
                /* #12948: "unavailable" only when neither half had a good run. One watched half is still an answer. */
                var nothingLooked = NothingLooked(blockingWatch) && NothingLooked(deadlockWatch);
                var emptyHints = JsonSerializer.SerializeToNode(emptyNotice.AsHints(), McpHelpers.JsonOptions) as JsonObject ?? new JsonObject();
                emptyHints["windows"] = JsonSerializer.SerializeToNode(BlockingStatsWindows(blockingWatch, deadlockWatch), McpHelpers.JsonOptions);
                var span = $"recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}";
                var emptyTail = nothingLooked
                    ? " This is NOT a clean bill of health. Blocked-process reports need the XE session running, or the DMV blocking snapshot collector enabled; check those before concluding this server does not block."
                    : emptyNotice.WindowTruncated && emptyLoss is { } cutLoss ? " Also, " + RingBufferLossAnswer.Claim(cutLoss) + "." : "";
                /* #13036: a half that was watched keeps its zero beside the half that was not. */
                var oneHalf = McpHelpers.OneHalfWatched(
                    $"No blocking{(databases.IsAll ? "" : DarlingMcpBlockingTools.ForChosenDatabases(databases))} {span}", blockingWatch, $"No deadlocks {span}", deadlockWatch);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, end,
                    McpHelpers.Status(
                        nothingLooked ? "unavailable" : "empty",
                        oneHalf is not null ? oneHalf + emptyTail : emptyNotice.QuietUnlessCut(
                            /* #5244: with a database filter only the blocking half was limited to it (the deadlock
                               series covers every database), so the sentence says exactly that instead of "no blocking". */
                            factual: databases.IsAll
                                ? $"No blocking or deadlocks {span}"
                                : $"No blocking{DarlingMcpBlockingTools.ForChosenDatabases(databases)} "
                                  + $"(and no deadlocks, which are not limited by database) {span}",
                            /* #8146: a lossy window keeps the runs but not the all-clear; the lost events were never read. */
                            coveredClaim: emptyLoss is not { } claimed
                                ? ". The blocking collectors have run successfully for this server, so there was no blocking or deadlock in this window."
                                : ". The blocking collectors have run successfully for this server, but " + RingBufferLossAnswer.Claim(claimed) + ".",
                            tail: emptyTail),
                        RingBufferLossAnswer.WithLoss(emptyHints, emptyLoss)), cancellationToken, start);
            }

            /* #4966: one notice for two separate series; see BlockingStatsNoticeAsync. */
            var notice = await BlockingStatsNoticeAsync(
                postgres, resolved.ServerName, start, end,
                blocking.Count == 0 ? null : blocking.Min(b => b.Time), deadlocks.Count == 0 ? null : deadlocks.Min(d => d.Time),
                emptyAnswer: false, logger, cancellationToken);
            /* #12948: a series without rows is a zero only where its own collector was watched. */
            var windows = BlockingStatsWindows(
                await WatchVerdictAsync(postgres, resolved.ServerName, start, end, blocking.Count > 0, logger, cancellationToken, "blocked_process_report", "dmv_blocking_snapshot"),
                await WatchVerdictAsync(postgres, resolved.ServerName, start, end, deadlocks.Count > 0, logger, cancellationToken, "deadlocks"),
                /* #13805: the snapshots watch the blocking series only when they answered it, because the reports leave them out. */
                blocking.Count == 0 ? null : await DarlingWatchedRunReader.TryReadAsync(
                    postgres, resolved.ServerId, start, end, logger, cancellationToken,
                    blocking.Exists(b => b.Source?.EndsWith("DMV snapshot", StringComparison.Ordinal) == true) ? ["blocked_process_report", "dmv_blocking_snapshot"] : ["blocked_process_report"]),
                deadlocks.Count == 0 ? null : await DarlingWatchedRunReader.TryReadAsync(postgres, resolved.ServerId, start, end, logger, cancellationToken, "deadlocks"));

            var separate = await DarlingMcpBlockingTools.SeparatelyMonitoredForAsync(postgres, registryState, resolved.ServerId, cancellationToken);
            var source = BlockingWaits.Combine(blocking.Select(b => b.Source));
            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back = hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5244: which databases the blocking series is limited to (the deadlock series never is): the name for one,
                   "the chosen databases" for two or more, null for all. After the three notice keys, which stay right behind
                   hours_back. */
                database_name = databases.Describe(),
                /* #5244: which collector the blocking series came from (null when it has no rows): the blocked-process reports, or the
                   DMV snapshot for the minutes those have no rows for, or both (#13667, #14539). */
                source,
                count_note = source == BlockingWaits.MixedSource
                    ? BlockingWaits.MixedCountNote(await DarlingBlockingTrendReader.IsPerDatabaseServerAsync(postgres, resolved.ServerId, cancellationToken))
                    : null,
                /* Not limited to the chosen databases: the deadlock series never is. */
                separately_monitored_note = separate is null ? null : AzureMasterScope.SeparatelyMonitoredListNote,
                deadlock_scope_note = DeadlockScopeNote.ForAnswer(!databases.IsAll, deadlocks.Count),
                windows,
                /*
                    Severity, not counts. get_blocking_trend already answers how OFTEN; ten one-second
                    blocks and one ten-minute block share a count and are different problems.
                */
                blocking_duration = blocking.Select(b => new
                {
                    time = McpHelpers.FormatUtcInstant(b.Time),
                    event_count = b.EventCount,
                    total_duration_ms = b.TotalDurationMs,
                    max_duration_ms = b.MaxDurationMs,
                    avg_duration_ms = Math.Round(b.AvgDurationMs, 0),
                }),
                deadlock_severity = deadlocks.Select(d => new
                {
                    time = McpHelpers.FormatUtcInstant(d.Time),
                    victim_count = d.VictimCount,
                    /* Every process's wait, not just the victims' -- the Dashboard analyzer's semantics. */
                    total_wait_ms = d.TotalWaitMs,
                    max_wait_ms = d.MaxWaitMs,
                    avg_wait_ms = Math.Round(d.AvgWaitMs, 0),
                }),
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). The window's ring-buffer loss is a top-level key when there was any. */
            return RingBufferLossAnswer.Attach(
                notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json,
                await ReadBlockingStatsLossAsync(postgres, resolved.ServerId, start, end, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_blocking_stats", ex);
        }
    }

    /// <summary>#8146: the ring-buffer loss over the window of the two collectors get_blocking_stats reads, summed.</summary>
    private static async Task<RingBufferLossNote.LossWindow?> ReadBlockingStatsLossAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken) =>
        RingBufferLossAnswer.Combine(
            await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, serverId, BlockedProcessReportCollector.Instance.Name, start, end, cancellationToken),
            await DarlingSystemHealthReader.GetLossRunsInWindowAsync(postgres, serverId, DeadlocksCollector.Instance.Name, start, end, cancellationToken));

    /// <summary>
    /// The window-floor notice of get_blocking_stats (#4966). It names the LATER of the two series' floors. The blocking floor is the earlier
    /// of the XE blocked process reports' and the DMV snapshots' coverage. Both series window on event time while the probes read
    /// <c>collection_time</c>, so each floor also takes the earlier of itself and its oldest bucket
    /// (<paramref name="oldestBlocking"/>, <paramref name="oldestDeadlock"/>).
    /// </summary>
    private static Task<McpWindowNotice> BlockingStatsNoticeAsync(
        NpgsqlDataSource postgres, string serverName, DateTime start, DateTime end, DateTime? oldestBlocking, DateTime? oldestDeadlock,
        bool emptyAnswer, ILogger? logger, CancellationToken cancellationToken, WatchVerdict? watched = null) =>
        DarlingMcpWindowNotice.ReadAsync(
            async () =>
            {
                var blocking = DarlingMcpWindowNotice.Earlier(
                    await DarlingMcpWindowNotice.Probe(postgres, BlockingStatsBlockingSources, serverName, start, end, cancellationToken), oldestBlocking);
                var deadlock = DarlingMcpWindowNotice.Earlier(
                    await DarlingMcpWindowNotice.Probe(postgres, "deadlocks", serverName, start, end, cancellationToken), oldestDeadlock);
                return DarlingMcpWindowNotice.Later(blocking, deadlock);
            },
            start, end, "blocked_process_reports, dmv_blocking_snapshots and deadlocks", emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken,
            watched: watched is { } verdict ? () => Task.FromResult(verdict) : null);

    /// <summary>What the watched-range rule says of a series any one of <paramref name="collectors"/> can fill (#12948).</summary>
    private static async Task<WatchVerdict> WatchVerdictAsync(
        NpgsqlDataSource postgres, string serverName, DateTime start, DateTime end, bool overRows, ILogger? logger, CancellationToken cancellationToken,
        params string[] collectors)
    {
        WatchVerdict? best = null;
        foreach (var collector in collectors)
        {
            var verdict = await CollectorWatchReader.JudgeAsync(
                postgres, null, serverName, collector, start, end, overRows: overRows,
                onFailure: ex => logger?.LogWarning(ex, "The watched range of {Collector} could not be read.", collector),
                cancellationToken: cancellationToken);
            best = best is null ? verdict : WatchVerdict.Either(best, verdict);
        }

        return best ?? WatchVerdict.Unknown;
    }

    private static bool NothingLooked(WatchVerdict verdict) => verdict.State is "not_watched" or "every_run_failed";

    /// <summary>The state of each half of get_blocking_stats, so a zero of one that did not run is not read as a zero (#12948).</summary>
    private static object BlockingStatsWindows(
        WatchVerdict blocking, WatchVerdict deadlocks,
        List<DarlingBlockingTrendReader.CoveredRange>? blockingWatched = null, List<DarlingBlockingTrendReader.CoveredRange>? deadlocksWatched = null) => new
    {
        blocking = new { state = blocking.State, note = blocking.Sentence, watched_ranges = RangesJson(blockingWatched) },
        deadlocks = new { state = deadlocks.State, note = deadlocks.Sentence, watched_ranges = RangesJson(deadlocksWatched) },
    };

    private static IEnumerable<object>? RangesJson(List<DarlingBlockingTrendReader.CoveredRange>? ranges) =>
        ranges is null ? null : DarlingMcpBlockingTools.CoveredJson(ranges);
}
