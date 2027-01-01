// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Time-series reads for PostgreSQL (#2663). Every subject is OPTIONAL and every read says which subject it chose, so an automatic pick is not mistaken
/// for an answer about the event, query, I/O path or database the caller had in mind.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgTrendTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_wait_trend"), Description("Gets a time series for ONE PostgreSQL wait event, in time buckets: how much the server waited on it per second in each bucket. bucket_minutes sets the width; omitted, it is sized to the window, so a default 24-hour call answers 15-minute points. Served on every PostgreSQL target from the wait instrument that target collects, and instrument says which. On Amazon Aurora PostgreSQL that is engine_cumulative: the per-collection deltas of the engine's own cumulative wait counters (the pg_wait_stats collector), MEASURED wait time, with backend_count always null because the counters do not carry it. Elsewhere it is the sampled arm, extension_sampled or service_sampled: estimates from a sampling profiler (samples x profile period), not measured durations, so treat the SHAPE as the finding rather than the absolute number. Use get_pg_wait_stats (Aurora) or get_pg_wait_sampling (other targets) first to find which events dominate, then this to see whether one is growing. Summed across the queries that waited, because this answers a question about the SERVER - per-query attribution for a single window is what those two reads already give. On the sampled arm backend_count is null on a point with no samples, and where it is given it counts the distinct backends the profiler has recorded for the event: since the profile last started on the pg_wait_sampling extension (a running total that only rises until a reset, not the backends that waited in that interval), and in the last window on the service's own sampler. An interval where pg_wait_sampling's profile was reset - by pg_wait_sampling_reset_profile() or a server restart - is flagged, and reports everything since the reset rather than a misleadingly quiet interval; on engine_cumulative the collector re-baselines at a reset, so no point spans one." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgWaitTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The exact wait event name, e.g. DataFileRead, WALWrite. Omit to follow whichever event dominates the window.")] string? wait_event = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgWaitTrend(postgres, server_name, wait_event, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.PgWaitTrendMcpAutoPoints, TrendBuckets.PgWaitTrendMaxPoints), logger, cancellationToken);

    /// <summary>
    /// get_pg_wait_trend under an explicit <paramref name="budget"/> (#8319): the MCP tool passes its own, the web <c>/api/read</c> mirror
    /// <see cref="TrendBudget.Chart"/>. One series, so the width is settled before any read runs. Window figures are counted from the buckets' own
    /// interval and reset counts.
    /// </summary>
    internal static async Task<string> GetPgWaitTrend(
        NpgsqlDataSource postgres, string? server_name, string? wait_event, int hours_back, string? as_of, int? bucket_minutes,
        TrendBudget budget, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);

            /* #8074: the arm this target's wait history is on. Aurora's wait history is the engine's cumulative counters in pg_wait_stats
               (the server-level source), so the sampler rows (by statement, #12055) are not read for the trend there. The empty paths ask
               about the arm's own collector, so an Aurora target with no rows is an honest empty rather than a permanent gap
               pointing at a window read. */
            var arm = await DarlingPgTrendReader.GetWaitTrendArmAsync(postgres, resolved.ServerId, cancellationToken);
            var engineCounters = arm == DarlingPgTrendReader.PgWaitTrendArm.EngineCumulative;

            /* The capability question goes to the arm's own collector, each named as a literal so the wiring census can read it. */
            async Task<string?> NotCollectedAsync() => engineCounters
                ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_stats", cancellationToken)
                : await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_sampling", cancellationToken);

            /* The window-floor probe (#7010) windows on the rows the arm read: the web's listed source for this read is the sampler's
               table, and on the engine arm that would report an Aurora target as holding no collection, or never as truncated. */
            Task<McpWindowNotice> WindowNoticeAsync(bool emptyAnswer) => engineCounters
                ? DarlingMcpWindowNotice.ReadForCollectorTableAsync(postgres, WebDataStartNote.EngineCounterTableByRead["get_pg_wait_trend"], resolved.ServerName, start, windowEnd, emptyAnswer, logger, cancellationToken)
                : DarlingMcpWindowNotice.ReadForToolAsync(postgres, "get_pg_wait_trend", resolved.ServerName, start, windowEnd, emptyAnswer, logger, cancellationToken);

            /* With no event named, follow the one that actually dominates this server rather than a name
               somebody guessed. Which one was chosen is reported, so the answer is never about a different
               event than the reader thinks. */
            var chosen = string.IsNullOrWhiteSpace(wait_event)
                ? await DarlingPgTrendReader.GetDominantWaitEventAsync(postgres, resolved.ServerId, start, windowEnd, arm, cancellationToken)
                : wait_event.Trim();

            if (string.IsNullOrWhiteSpace(chosen))
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await NotCollectedAsync()
                    ?? EmptyStatus((await WindowNoticeAsync(emptyAnswer: true)).AsHints(),
                        "empty",
                        engineCounters
                            ? $"No wait event accrued time on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} on the engine's "
                              + "cumulative wait counters, so there is nothing to follow: nothing waited, or the window holds only "
                              + "each event's first collection (the collector measures an interval from the second one on). "
                              + "get_pg_wait_stats lists the events this server does record."
                            : $"No wait event gained samples on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}"
                              + ", so there is nothing to follow: none was sampled, or the window holds a "
                              + "single collection (a trend needs at least two to difference)."
                              + DarlingMcpPgWaitSamplingTools.DescribeInstrumentForEmpty(
                                  await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken))
                              + " get_pg_extensions reports whether the pg_wait_sampling extension is loaded."), cancellationToken, start);
            }

            var points = await DarlingPgTrendReader.GetWaitTrendBucketsAsync(
                postgres, resolved.ServerId, chosen, start, windowEnd, bucketMinutes, arm, cancellationToken);

            if (points.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await NotCollectedAsync()
                    ?? EmptyStatus((await WindowNoticeAsync(emptyAnswer: true)).AsHints(),
                        "empty",
                        engineCounters
                            ? $"No wait time for wait event '{chosen}' on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} on "
                              + "the engine's cumulative wait counters. The collector stores no row for an event that completed no wait, so an "
                              + "event that was quiet for the whole window is empty here, and so is a window in which no collection "
                              + "had a measured interval. get_pg_wait_stats lists the events this server does record."
                            : $"No samples for wait event '{chosen}' on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. "
                              + "A trend needs at least TWO snapshots to difference, so a "
                              + "window holding one collection is legitimately empty here even when the event is "
                              + "being sampled. get_pg_wait_sampling lists the events this server does record."
                              + DarlingMcpPgWaitSamplingTools.DescribeSwitch(
                                  await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken))), cancellationToken, start);
            }

            /* Counted from the buckets' own reset counts (#8319): the figure is intervals, as it always was. */
            var resets = points.Sum(p => p.CounterResets);

            /* #7876, #13454: the instrument that wrote the window's newest rows, on the data path as well as the empty one, the token
               get_pg_wait_sampling echoes. The points start after the last switch inside the window (#13412).
               #8074: on the engine_cumulative arm the arm itself is the instrument (the sampler's token on Aurora, #12055, describes the
               by-statement read and not this trend). */
            var samplerState = engineCounters
                ? null
                : await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            var instrument = engineCounters ? PgWaitInstrument.EngineCumulative : DarlingMcpPgWaitSamplingTools.InstrumentToken(samplerState);

            /* #7010: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote). A window of
               90 minutes or less starts no probe; a failed probe costs the notice, never the series. */
            var notice = await WindowNoticeAsync(emptyAnswer: false);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                wait_event = chosen,
                /* Said plainly when it was not asked for, so a caller never reads this as an answer about
                   the event they had in mind. */
                wait_event_source = string.IsNullOrWhiteSpace(wait_event)
                    ? engineCounters
                        ? "chosen automatically: the event with the most wait time in this window on the engine's cumulative "
                          + "counters. The generic Extension wait is skipped because background workers sleep in it. Name an "
                          + "event explicitly to follow it."
                        : "chosen automatically: the most-sampled event in this window that is an actual WAIT. "
                          + "The CPU class - pg_wait_sampling's 'Running', meaning the backend was not waiting - "
                          + "is excluded from the choice because it dominates any healthy server's profile and "
                          + "would answer the opposite of the question. The generic Extension wait is skipped too, because "
                          + "background workers sleep in it. Name either explicitly to follow it."
                    : "as requested",
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "wait_trend",
                instrument,
                instrument_changed_at = samplerState?.ChangedAtUtc,
                point_count = points.Count,
                /* The rated intervals the points summarize (#8319): one per collection, what point_count counted before bucketing. */
                interval_count = points.Sum(p => p.Intervals),
                counter_reset_count = resets,
                note = engineCounters
                    ? "estimated_wait_ms_per_second keeps the sampled arm's key but is MEASURED here: the wait time the engine's "
                      + "cumulative wait counters (the pg_wait_stats collector) accrued for the event "
                      + "in the point's collections, over the seconds those collections measured, so the value is a duration rather than an estimate "
                      + "from samples. A collection in which the event completed no wait counts its seconds and adds nothing, so a point "
                      + "can be 0. sample_count is the number of waits that completed in those intervals, not profiler samples. "
                      + "backend_count is null on every point, because the native counters do not carry it. counter_reset is false "
                      + "on every point: the collector re-baselines at a counter reset or a restart and writes no interval for that "
                      + "collection, so that collection is not a point and no point spans a reset. A collection with no measured "
                      + "interval (the event's first sighting, or the one after a reset or a gap) is left out: it is no "
                      + "point, and its seconds do not count. Per SECOND because collection intervals are not uniform: a restart or a slow cycle stretches one, "
                      + "and a per-interval total would render that as a spike. The instrument key is engine_cumulative because "
                      + "the registry says this target is Aurora PostgreSQL, the fact that gates the collector."
                    : "estimated_wait_ms_per_second is samples x the profiler's period, summed over the point's intervals, over the time the "
                      + "profiler was watching in them - each interval's length on the pg_wait_sampling extension, and on "
                      + "the service_sampled instrument the seconds each collection actually sampled (30 of every "
                      + "300), the same denominator analyze_server uses. An estimate from a sampling profiler, not "
                      + "a measured duration, so the shape over time is the finding rather than the absolute value. "
                      + "The instrument key is the instrument that wrote the rows behind these points. Per SECOND because "
                      + "collection intervals are not uniform: a restart or a slow cycle stretches one, and a "
                      + "per-interval total would render that as a spike. backend_count is null on a point with no samples, "
                      + "because no backend waited on the event in that interval. On a point with samples it is the number of "
                      + "distinct backends the profiler has recorded for this event: since the profile last started on the "
                      + "pg_wait_sampling extension, a running total that only rises until a reset and is NOT how many waited in "
                      + "the interval, and in the last window on the service's own sampler. On a point holding several intervals it is "
                      + "the highest such figure among those with samples."
                      + (resets > 0
                          ? $"  {CountText.Plural(resets, "interval")} {(resets == 1 ? "spans" : "span")} a profile RESET - pg_wait_sampling_reset_profile() "
                            + $"or a server restart - and {(resets == 1 ? "reports" : "report")} everything since the reset rather than a "
                            + "quiet interval, which is what clamping the difference at zero would have shown."
                          : string.Empty)
                      + DarlingMcpPgWaitSamplingTools.DescribeSwitch(samplerState),
                points = points.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                    sample_count = p.SampleCount,
                    /* Null, never 0, when the reader had no positive interval to rate over (#3653): the
                       statement's own guard keeps that unreachable today, and the key is nullable so the
                       day it is not, the point says unknowable rather than idle. */
                    estimated_wait_ms_per_second = p.EstimatedWaitMsPerSecond is { } wait ? Math.Round(wait, 3) : (double?)null,
                    /* #8319: the bucket's busiest single interval, so a one-collection spike survives the bucket. */
                    peak_estimated_wait_ms_per_second = p.PeakEstimatedWaitMsPerSecond is { } peak ? Math.Round(peak, 3) : (double?)null,
                    /* #7428: null on a point with no samples, never a count from an interval where nothing waited. */
                    backend_count = p.BackendCount,
                    counter_reset = p.CounterReset,
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_wait_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_wait_load_trend"), Description("Gets server-wide PostgreSQL wait load by wait class (IO, LWLock, Lock and the rest) in time buckets, for any PostgreSQL target. For top events use get_pg_wait_stats (Aurora only) or get_pg_wait_sampling (by query). Wait ms per second per class, and each class's busiest single collection. bucket_minutes sets the width; omitted, it is sized to the window. instrument: measured on Amazon Aurora (the engine's wait counters) or sampled on other targets (samples x period, so read the shape). counter_reset flags a bucket spanning a profile reset. Empty: nothing waited in the window. <<GUIDE>> Gets the server's wait load split by wait class, bucketed to as_of, where get_pg_wait_trend follows ONE event. Each point is a bucket: its start in collection_time, the collections it holds (intervals), and classes, one entry per class that waited in it, with event_count (waits completed on Aurora, samples gained on the sampled arm), wait_ms_per_second (the class's wait time over the seconds the bucket's collections covered, so the classes of one point share a denominator and add up) and peak_wait_ms_per_second (its busiest single collection, so a spike survives a wide bucket). total_wait_ms_per_second is the classes added up. A bucket where nothing waited has an empty classes list and is still a point. The sampled arm leaves out CPU (the backend was not waiting) and the generic Extension wait that background workers sleep in, and so does Aurora's. A profile reset or restart on the sampled arm takes the new value whole (never a negative) and sets counter_reset on the bucket, counter_resets counting the collections that spanned one. On Aurora the collector re-baselines at a reset and writes no interval for it, so counter_reset is always false there. A series first seen after the window's first collection is credited from zero by the same rule get_pg_wait_sampling uses. Buckets are aligned to a fixed origin, so two trend reads with the same bucket_minutes and as_of share edges. Served on every PostgreSQL target from the wait instrument it collects. A server with no wait collector answers not_collected, naming the engine." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgWaitLoadTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgWaitLoadTrend(postgres, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.PgWaitLoadMcpAutoPoints, TrendBuckets.PgWaitLoadMaxPoints), McpResponseBudget.DefaultBytes, logger, cancellationToken);

    /// <summary>
    /// get_pg_wait_load_trend under an explicit <paramref name="budget"/> (#12276): the MCP tool passes its own, the web viewer's
    /// <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>. Server-wide, so it takes no subject and the series count is one.
    /// </summary>
    internal static async Task<string> GetPgWaitLoadTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes,
        TrendBudget budget, int? responseByteBudget, ILogger? logger, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);

            /* The arm is the registry's engine kind, as get_pg_wait_trend reads it: Aurora's counters are the server-level source and the
               sampler's by-statement rows (#12055) are never added to them. Each arm's empty paths ask its own collector. */
            var arm = await DarlingPgTrendReader.GetWaitTrendArmAsync(postgres, resolved.ServerId, cancellationToken);
            var engineCounters = arm == DarlingPgTrendReader.PgWaitTrendArm.EngineCumulative;

            var buckets = await DarlingPgTrendReader.GetWaitLoadBucketsAsync(
                postgres, resolved.ServerId, start, windowEnd, bucketMinutes, arm, cancellationToken);

            Task<McpWindowNotice> WindowNoticeAsync(bool emptyAnswer) => engineCounters
                ? DarlingMcpWindowNotice.ReadForCollectorTableAsync(postgres, WebDataStartNote.EngineCounterTableByRead["get_pg_wait_load_trend"], resolved.ServerName, start, windowEnd, emptyAnswer, logger, cancellationToken)
                : DarlingMcpWindowNotice.ReadForToolAsync(postgres, "get_pg_wait_load_trend", resolved.ServerName, start, windowEnd, emptyAnswer, logger, cancellationToken);

            if (buckets.Count == 0)
            {
                var notCollected = engineCounters
                    ? await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_stats", cancellationToken)
                    : await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_sampling", cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, notCollected
                    ?? EmptyStatus((await WindowNoticeAsync(emptyAnswer: true)).AsHints(),
                        "empty",
                        $"No collection with a measured interval on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} "
                        + (engineCounters
                            ? "on the engine's cumulative wait counters (the pg_wait_stats collector). A bucket needs a collection after the "
                              + "first, so a window holding one is legitimately empty. get_pg_wait_stats lists the events this server does record."
                            : "of the wait sampler (the pg_wait_sampling collector). A bucket needs a capture after the window's first, so a "
                              + "window holding one is legitimately empty. get_pg_wait_sampling lists the events this server does record."
                              + DarlingMcpPgWaitSamplingTools.DescribeSwitch(
                                  await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken)))), cancellationToken, start);
            }

            /* The sampler token of the window's newest rows (extension_sampled or service_sampled), echoed beside the estimated word so the
               two arms of the sampled instrument stay tellable. Not asked on the engine arm, whose figures are measured. */
            var samplerState = engineCounters
                ? null
                : await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            var sampler = engineCounters ? null : DarlingMcpPgWaitSamplingTools.InstrumentToken(samplerState);

            var notice = await WindowNoticeAsync(emptyAnswer: false);

            var reply = DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "ok",
                instrument = engineCounters ? "measured" : "estimated",
                sampler,
                instrument_changed_at = samplerState?.ChangedAtUtc,
                point_count = buckets.Count,
                interval_count = buckets.Sum(b => b.Intervals),
                counter_reset_count = buckets.Sum(b => b.CounterResets),
                note = engineCounters
                    ? "measured: the wait time Aurora's cumulative wait counters (the pg_wait_stats collector) accrued, per class, over the seconds "
                      + "the bucket's collections measured. event_count is waits that completed. counter_reset is false on every bucket: the "
                      + "collector re-baselines at a counter reset and writes no interval for that collection. The generic Extension wait is left out."
                    : "estimated: samples x the profiler's period per class, over the seconds the profiler watched in the bucket's captures, "
                      + "from a sampling profiler and not a measured duration, so the shape over time is the finding. event_count is samples "
                      + "gained. CPU (the backend was not waiting) and the generic Extension wait are left out. A capture that spans a profile "
                      + "reset reports everything since the reset and sets counter_reset on its bucket."
                      + DarlingMcpPgWaitSamplingTools.DescribeSwitch(samplerState),
                points = buckets.Select(b => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(b.BucketStartUtc),
                    intervals = b.Intervals,
                    counter_reset = b.CounterResets > 0,
                    counter_resets = b.CounterResets,
                    /* The classes' load added up over the bucket's one denominator: the one series the web chart draws. */
                    total_wait_ms_per_second = b.TotalWaitMsPerSecond is { } total ? Math.Round(total, 3) : (double?)null,
                    classes = b.Classes.Select(c => new
                    {
                        wait_class = c.WaitClass,
                        event_count = c.Events,
                        wait_ms_per_second = c.WaitMsPerSecond is { } rate ? Math.Round(rate, 3) : (double?)null,
                        peak_wait_ms_per_second = c.PeakWaitMsPerSecond is { } peak ? Math.Round(peak, 3) : (double?)null,
                    }),
                }),
            }, McpHelpers.JsonOptions), notice);

            /* #12829: a series past the budget, the window notice included, keeps its newest whole buckets, and the counts describe them. */
            if (responseByteBudget is int byteBudget)
            {
                reply = McpResponseBudget.CapArrayInReply(
                    reply, "points", "newest points kept, oldest first", "points",
                    kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, 1, buckets[buckets.Count - kept].BucketStartUtc),
                    "budget_truncated", "budget_note", byteBudget, keepNewest: true,
                    onKept: (node, kept) =>
                    {
                        node["point_count"] = kept;
                        node["interval_count"] = buckets.TakeLast(kept).Sum(b => b.Intervals);
                        node["counter_reset_count"] = buckets.TakeLast(kept).Sum(b => b.CounterResets);
                    });
            }

            return reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_wait_load_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_query_duration_trend"), Description("Gets a time series for ONE PostgreSQL statement by queryid, in time buckets: what a single execution cost, how many times it ran, and its call rate. This is the regression read - a query whose mean execution time steps up and stays up has changed plan or lost an index, and the step is visible here where a single-window average hides it. Use get_pg_top_queries first to get a queryid. mean_exec_ms is null rather than zero where the statement did not run, because a mean over no calls is absent rather than fast." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgQueryDurationTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The queryid from get_pg_top_queries; PostgreSQL query ids can be negative. Omit to follow the statement that spent the most time in the window.")] string? queryid = null,
        [Description("Hours of history. Default 24.")] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgQueryDurationTrend(postgres, server_name, queryid, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.PgQueryDurationMaxPoints), logger, cancellationToken);

    /// <summary>
    /// get_pg_query_duration_trend under an explicit <paramref name="budget"/> (#3960): the MCP tool passes its own, the web <c>/api/read</c> mirror
    /// <see cref="TrendBudget.Chart"/>. Window figures are counted from the buckets' own interval counts and end intervals.
    /// </summary>
    internal static async Task<string> GetPgQueryDurationTrend(
        NpgsqlDataSource postgres, string? server_name, string? queryid, int hours_back, string? as_of, int? bucket_minutes,
        TrendBudget budget, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        long parsedQueryId;
        var requested = !string.IsNullOrWhiteSpace(queryid);

        /* Taken as TEXT and parsed here: a PostgreSQL query id is a signed 64-bit hash that routinely
           exceeds what a JSON number survives intact, and a client that rounds one silently asks about a
           statement that does not exist. */
        if (requested && !long.TryParse(queryid!.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out parsedQueryId))
        {
            return McpHelpers.Refusal(
                "queryid",
                $"queryid '{queryid}' is not a 64-bit integer. PostgreSQL query ids are signed and often "
                + "negative; pass the value from get_pg_top_queries exactly as it appears.");
        }

        try
        {
            var start = windowEnd.AddHours(-hours_back);

            if (!requested)
            {
                var top = await DarlingPgTrendReader.GetTopQueryIdAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);

                if (top is null)
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_statement_stats", cancellationToken)
                        ?? NothingToFollow(await DarlingMcpWindowNotice.ReadForToolAsync(
                                postgres, "get_pg_query_duration_trend", resolved.ServerName, start, windowEnd, emptyAnswer: true, logger, cancellationToken),
                            $"No statement recorded execution time on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, "
                            + "so there is nothing to follow."), cancellationToken, start);
                }

                parsedQueryId = top.Value;
            }
            else
            {
                parsedQueryId = long.Parse(queryid!.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture);
            }

            var points = await DarlingPgTrendReader.GetQueryDurationBucketsAsync(
                postgres, resolved.ServerId, parsedQueryId, start, windowEnd, bucketMinutes, cancellationToken);

            if (points.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_statement_stats", cancellationToken)
                    ?? NothingToFollow(await DarlingMcpWindowNotice.ReadForToolAsync(
                            postgres, "get_pg_query_duration_trend", resolved.ServerName, start, windowEnd, emptyAnswer: true, logger, cancellationToken),
                        $"No samples for queryid {parsedQueryId} on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. "
                        + "pg_stat_statements evicts statements under memory "
                        + "pressure, so a queryid that was there yesterday can be gone rather than idle - "
                        + "get_pg_top_queries shows what the server currently tracks."), cancellationToken, start);
            }

            var ran = points.Where(p => p.Calls > 0).ToList();

            /* #7010: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote). A window of
               90 minutes or less starts no probe; a failed probe costs the notice, never the series. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_query_duration_trend", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                queryid = parsedQueryId.ToString(CultureInfo.InvariantCulture),
                queryid_source = requested
                    ? "as requested"
                    : "chosen automatically: the statement with the most execution time in this window",
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "query_duration_trend",
                point_count = points.Count,
                /* The rated intervals the points summarize — what point_count counted before #3960 — and how many
                   of them ran the statement, counted from each bucket's own tallies. */
                interval_count = points.Sum(p => p.Intervals),
                intervals_with_calls = points.Sum(p => p.IntervalsWithCalls),
                /* The two ends of the series that actually ran, so a step is visible without reading every
                   point - and null when nothing ran, rather than a shape invented from no executions. Still the
                   first and last INTERVAL's mean: each bucket carries its own end intervals (#3960). */
                first_mean_exec_ms = ran.Count > 0 && ran[0].FirstMeanExecMs is { } first ? Math.Round(first, 3) : (double?)null,
                last_mean_exec_ms = ran.Count > 0 && ran[^1].LastMeanExecMs is { } last ? Math.Round(last, 3) : (double?)null,
                note = "mean_exec_ms is the point's total execution time over its calls - what ONE "
                     + "execution cost then - and peak_mean_exec_ms the costliest single interval inside it. Both "
                     + "are null where nothing ran, because a mean over no executions is absent rather than zero. "
                     + "first_mean_exec_ms and last_mean_exec_ms are not the first and last point. Each is the mean "
                     + "of ONE collection interval, the first and the last that ran the statement in the window, so a "
                     + "single interval sets each and it can sit far from its point's mean_exec_ms. The points' "
                     + "mean_exec_ms is the steadier comparison for a step. "
                     + "A step that persists is a plan or index change; a spike that recovers is usually "
                     + "contention, which get_pg_wait_trend and get_pg_blocking speak to.",
                points = points.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                    calls = p.Calls,
                    total_exec_ms = Math.Round(p.TotalExecMs, 3),
                    mean_exec_ms = p.Calls > 0 ? Math.Round(p.MeanExecMs, 3) : (double?)null,
                    peak_mean_exec_ms = p.PeakMeanExecMs is { } peak ? Math.Round(peak, 3) : (double?)null,
                    calls_per_second = Math.Round(p.CallsPerSecond, 4),
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_query_duration_trend", ex);
        }
    }

    /// <summary>What the trend's latencies rest on. A change and an unknown stretch are named with their times, and only when there is one.</summary>
    internal static string IoTrendTimingNote(DarlingPgIoTiming.Summary timing)
    {
        static string Time(DateTime utc) => McpHelpers.FormatUtcInstant(utc);
        const string wal = " WAL I/O follows track_wal_io_timing instead, and operations without a recorded time are never in a latency.";
        var unknown = timing.UnknownSentence(Time);
        if (!timing.Known)
        {
            return unknown + " avg_read_ms and avg_write_ms come only from the intervals with a recorded time, and are NULL in the others. "
                + (timing.ReadFailed ? "Ask again to get it." : "get_collection_health shows whether pg_server_config runs.") + wal;
        }

        var there = unknown is null ? "" : " " + unknown + " There they come only from the intervals with a recorded time.";
        if (timing.ChangeSentence(Time) is { } change)
        {
            return change + " avg_read_ms and avg_write_ms come only from the intervals with the setting on, and are NULL where it was off or "
                + "where the change falls between two settings snapshots." + there + wal;
        }

        return (timing.On
            ? "avg_read_ms and avg_write_ms are measured per-operation latencies: this server has "
              + "track_io_timing on."
            : "avg_read_ms and avg_write_ms are NULL for data files because this server does not "
              + "measure their I/O time. track_io_timing is off by DEFAULT in PostgreSQL, so this is the "
              + "ordinary configuration rather than a fault - but it means the volume figures below "
              + "are the only evidence of data file I/O here, and they cannot say whether the "
              + "storage is slow. Turning it on costs a clock read per operation; measure that on "
              + "the platform before enabling it fleet-wide.") + there + wal;
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_io_trend"), Description("Gets a time series for ONE PostgreSQL (backend_type, context) pair from pg_stat_io: read/write/extend rates per second, cache-hit ratio, per-op latency, bucketed to as_of. Requires PostgreSQL 16+. avg_read_ms/avg_write_ms are null, never 0.000, when track_io_timing is off. Write fields are null, not 0, on Amazon Aurora (no write counters). Byte rates: measured (18+), estimated (earlier), or null. Empty: no pair was active, or the window holds one snapshot (a trend needs two to difference). A point spanning a stats reset reports everything since the reset, not a quiet interval. <<GUIDE>> Gets a time series for ONE PostgreSQL (backend_type, context) pair from pg_stat_io, in time buckets: read, write and extend rates per second, the buffer-cache hit ratio for each point, and per-operation latency where the server measures it. hours_back reaches 720 (30 days). Use get_pg_io_stats first to see which combinations are busy, then this to see whether one is growing or slowing. The subject is a PAIR because a hit ratio summed across contexts is meaningless - bulkread is a sequential scan deliberately bypassing the buffer pool with a ring buffer, so averaging its misses with the normal context's understates both and they have opposite remedies. Object types are summed together, which cannot distort the ratio because WAL rows report no buffer hits. Reports whether the server tracks I/O TIMING at all: track_io_timing is OFF by default in PostgreSQL, and its zero read_time would otherwise divide out to a latency of 0.000 ms that reads as an impossibly fast disk rather than an unmeasured one. Each point follows the setting at its own time, from the settings history: io_timing_changes lists each change in the window (switched_on, the two settings snapshots it happened between, and other_node: true when another node took over in that time, so the setting can differ between the nodes, null when that is not known), io_timing_unknown_before and io_timing_unknown_after bound the part with no settings snapshot, and a latency is null in every interval that was not wholly timed. Where the setting is not known, a recorded time above zero counts. WAL I/O follows track_wal_io_timing instead. Operations without a recorded time stay out of the latency, so untimed WAL writes do not lower it. Also reports whether byte volumes are MEASURED (PostgreSQL 18's read_bytes/write_bytes) or ESTIMATED as operations x block size (pre-18) - the two are different quantities and 18 moves several blocks per operation, so the older estimate undercounts there. Write counters are null rather than zero on Amazon Aurora, where backends do not write data files and the engine reports the write side as NULL on some majors and as 0 on others; write_counters_tracked carries the answer, so a zero never reads as idle there. A point holding an interval that spans a pg_stat_reset_shared('io') or a restart is flagged and reports everything since the reset, rather than the quiet interval that clamping the difference at zero would show. A counter that fell while stats_reset stood still came back from a saved copy (AlloyDB does this at a restart): it counts nothing for that interval and still sets counter_reset. Requires PostgreSQL 16 or later; valid on a standby. On backend_type: Naming this alone follows the busiest CONTEXT for that backend; omit both to follow whichever pair moved the most I/O." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgIoTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Which backend did the I/O, e.g. 'client backend', 'autovacuum worker', 'checkpointer'.")] string? backend_type = null,
        [Description("Why the I/O happened: normal, bulkread, bulkwrite, vacuum, index, walreplay. Naming this alone follows the busiest BACKEND in that context; omit both to follow whichever pair moved the most I/O.")] string? context = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgIoTrend(postgres, server_name, backend_type, context, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.PgIoMcpAutoPoints, TrendBuckets.PgIoMaxPoints), logger, cancellationToken);

    /// <summary>
    /// get_pg_io_trend under an explicit <paramref name="budget"/> (#3897): the MCP tool passes its own, the web <c>/api/read</c> mirror
    /// <see cref="TrendBudget.Chart"/>. One series, so the width is settled before any read runs. Window figures are counted from the buckets' own sums,
    /// peaks and interval counts.
    /// </summary>
    internal static async Task<string> GetPgIoTrend(
        NpgsqlDataSource postgres, string? server_name, string? backend_type, string? context, int hours_back,
        string? as_of, int? bucket_minutes, TrendBudget budget, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 7.4 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_pg_io_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);

            var askedBackend = string.IsNullOrWhiteSpace(backend_type) ? null : backend_type.Trim();
            var askedContext = string.IsNullOrWhiteSpace(context) ? null : context.Trim();
            var requested = askedBackend is not null && askedContext is not null;
            string chosenBackend;
            string chosenContext;

            if (requested)
            {
                chosenBackend = askedBackend!;
                chosenContext = askedContext!;
            }
            else
            {
                /* HALF a subject is a real request, not an error and not an excuse to ignore the half that
                   was given: "the busiest context for the autovacuum worker" is a question somebody asks.
                   Whichever half was named CONSTRAINS the choice, and subject_source says which half was
                   chosen for them - the alternative was accepting a backend type and quietly answering
                   about a different one. */
                /* #3961: the LAG form sorts every pg_io_stats row in the window before it can rank them,
                   which is slow over a week. A TimescaleDB store answers from each series' endpoints
                   instead; a plain-PostgreSQL store has no first()/last() and
                   keeps the row-by-row form. */
                var fromEndpoints = await DarlingPgTrendReader.IsTimescaleDbStoreAsync(postgres, cancellationToken);
                var dominant = await DarlingPgTrendReader.GetDominantIoSubjectAsync(
                    postgres, resolved.ServerId, start, windowEnd, askedBackend, askedContext, fromEndpoints, cancellationToken);

                if (dominant is null)
                {
                    /* #12948: the idle claim holds only over a range that was watched to its end. */
                    var idleNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                        postgres, "get_pg_io_trend", resolved.ServerName, start, windowEnd, emptyAnswer: true, logger, cancellationToken);
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_io_stats", cancellationToken)
                        ?? await DarlingMcpPgIoTools.VersionGapStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken)
                        ?? EmptyStatus(idleNotice.AsHints(),
                            "empty",
                            (askedBackend ?? askedContext) is null
                                ? idleNotice.QuietUnlessCut(
                                    factual: $"No backend type recorded any I/O or buffer activity on "
                                  + $"{resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so there is "
                                  + "nothing to follow",
                                    coveredClaim: ". Buffer HITS count here, not only physical reads and "
                                  + "writes, so this is a genuinely idle window rather than a fully cached "
                                  + "one.",
                                    tail: " pg_stat_io also needs PostgreSQL 16 or later - on an older major "
                                  + "the collector never runs, which get_collection_health reports.")
                                : idleNotice.QuietUnlessCut(
                                    factual: $"Nothing matching {(askedBackend is not null ? $"backend type '{askedBackend}'" : $"context '{askedContext}'")} "
                                  + $"recorded any I/O or buffer activity on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                                    coveredClaim: ".",
                                    tail: " get_pg_io_stats lists the combinations "
                                  + "this server reports; omit both parameters to follow whichever pair is "
                                  + "busiest.")), cancellationToken, start);
                }

                chosenBackend = dominant.Value.BackendType;
                chosenContext = dominant.Value.Context;
            }

            /* Asked of the server's OWN configuration rather than inferred from the zeros: the counters cannot tell an instant disk from
               one nobody timed. The reader leaves a latency null where the setting was off or changed, and where nothing recorded a time (#13450). */
            var ioTiming = await DarlingPgIoTiming.ReadOrUnreadAsync(postgres, resolved.ServerId, start, windowEnd,
                ex => logger?.LogWarning(ex, "The track_io_timing history could not be read in full, so {Tool} answers without the missing part.", "get_pg_io_trend"), cancellationToken);
            var points = await DarlingPgTrendReader.GetIoTrendAsync(
                postgres, resolved.ServerId, chosenBackend, chosenContext, start, windowEnd, bucketMinutes, ioTiming, cancellationToken);

            if (points.Count == 0)
            {
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_io_stats", cancellationToken)
                    ?? await DarlingMcpPgIoTools.VersionGapStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken)
                    ?? EmptyStatus(await EmptyHintsAsync(postgres, "get_pg_io_trend", resolved.ServerName, start, windowEnd, logger, cancellationToken),
                        "empty",
                        $"No I/O samples for '{chosenBackend}' in the '{chosenContext}' context on "
                        + $"{resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. A trend needs at least "
                        + "TWO snapshots to difference, so a window holding one collection is legitimately "
                        + "empty here even while the combination is being collected. get_pg_io_stats lists "
                        + "the combinations this server actually reports."), cancellationToken, start);
            }

            var timing = ioTiming.Over(points[0].CoveredFromUtc ?? start, points[^1].CoveredToUtc ?? windowEnd);

            var writesTracked = points.Any(p => p.WriteCountersTracked);
            var bytesMeasured = points.Any(p => p.BytesMeasured || p.WriteBytesMeasured);
            var bytesEstimable = points.Any(p => p.BytesEstimable);
            var bytesEstimated = !bytesMeasured && bytesEstimable;
            /* Each volume by its own column: a checkpointer has write bytes and no read bytes (#13527). */
            var readBytesKnown = bytesEstimable || points.Any(p => p.BytesMeasured);
            var writeBytesKnown = writesTracked && (bytesEstimable || points.Any(p => p.WriteBytesMeasured));
            /* Counted from the buckets' own reset counts (#3897): a bucket can hold several reset intervals, and
               the figure is intervals, as it always was. */
            var resets = points.Sum(p => p.CounterResets);

            /* #7010: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote). A window of
               90 minutes or less starts no probe; a failed probe costs the notice, never the series. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_io_trend", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                backend_type = chosenBackend,
                context = chosenContext,
                /* Said plainly when it was not asked for, so a caller never reads this as an answer about
                   the combination they had in mind - and said per HALF, because half a subject can be
                   named and the other half then chosen inside it. */
                subject_source = requested
                    ? "as requested"
                    : (askedBackend is not null
                        ? "backend_type as requested; context chosen automatically within it: "
                        : askedContext is not null
                            ? "context as requested; backend_type chosen automatically within it: "
                            : "chosen automatically: ")
                      + "the pair that moved the most read, write and extend operations in this window. "
                      + "Ranked on OPERATIONS rather than on read time - which is what the single-window "
                      + "read ranks by - because track_io_timing is off by default, and over a store full "
                      + "of zeros that ranking degenerates into picking a name alphabetically. Name both "
                      + "parameters to pin the pair exactly.",
                context_meaning = DarlingPgIoReader.ContextMeaning(chosenContext),
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "io_trend",
                point_count = points.Count,
                /* The differenced intervals the points summarize — what point_count counted before #3897. */
                interval_count = points.Sum(p => p.Intervals),
                counter_reset_count = resets,
                total_reads = points.Sum(p => p.Reads),
                total_writes = writesTracked ? points.Sum(p => p.Writes) : (long?)null,
                total_extends = points.Sum(p => p.Extends),
                total_hits = points.Sum(p => p.Hits),
                total_read_bytes = readBytesKnown ? points.Sum(p => p.ReadBytes) : (decimal?)null,
                total_write_bytes = writeBytesKnown
                    ? points.Sum(p => p.WriteBytes)
                    : (decimal?)null,
                /* Max over the RATED intervals — each bucket's own peak, so a bucket's pooled rate cannot hide its
                   busiest interval (#3897); null only if no interval could be rated, which the reader's guard makes
                   unreachable today (#3653). */
                peak_reads_per_second = points.Max(p => p.PeakReadsPerSecond) is { } peakReads ? Math.Round(peakReads, 3) : (double?)null,
                /* Named at the top rather than only per point: a caller has to know which of these are
                   measured before it draws any conclusion from a number below. */
                write_counters_tracked = writesTracked,
                io_timing_tracked = timing.EverOn || points.Any(p => p.DataFilesTimed),
                io_timing_source = timing.Known
                    ? "the target's own track_io_timing, as collected into pg_server_config"
                    : (timing.ReadFailed
                          ? "inferred from the data - the settings history could not be read, so io_timing_tracked "
                          : "inferred from the data - no settings snapshot of this server covers the window, so io_timing_tracked ")
                      + "says only whether any data file I/O time was recorded in it",
                io_timing_read_failed = timing.ReadFailed,
                io_timing_changes = DarlingMcpPgIoTools.TimingChanges(timing),
                io_timing_unknown_before = McpHelpers.FormatUtcInstant(timing.UnknownBeforeUtc),
                io_timing_unknown_after = McpHelpers.FormatUtcInstant(timing.UnknownAfterUtc),
                bytes_source = bytesMeasured
                    ? "measured"
                    : (bytesEstimated ? "estimated_from_block_size" : "unavailable"),
                note = "Every figure is built from the difference between CONSECUTIVE snapshots; a point sums "
                     + "the intervals in its bucket and normalises per SECOND by the seconds they covered "
                     + "(interval_seconds) - collection cadence is not uniform, and a per-interval total would "
                     + "render a slow sweep as a spike in the data rather than in the server. "
                     + "cache_hit_pct is scoped to this pair, which is the only scope where it means "
                     + "anything."
                     + (writesTracked
                         ? string.Empty
                         : "  This server tracks NO write counters - the signature of Amazon Aurora, where "
                           + "backends do not write data files and the storage layer does. The write fields "
                           + "are null rather than zero, because absent here means unmeasured.")
                     + (resets > 0
                         ? $"  {CountText.Plural(resets, "interval")} {(resets == 1 ? "spans" : "span")} a statistics RESET - pg_stat_reset_shared('io') or "
                           + $"a restart - and {(resets == 1 ? "reports" : "report")} everything since the reset rather than the quiet "
                           + "interval that clamping the difference at zero would have shown. A counter that fell while "
                           + "stats_reset stood still came back from a saved copy and adds nothing there."
                         : string.Empty),
                timing_note = IoTrendTimingNote(timing),
                bytes_note = bytesMeasured
                    ? "Byte rates are MEASURED, from PostgreSQL 18's read_bytes / write_bytes. They are not "
                      + "comparable with the figures a pre-18 server reports, which are operations x block "
                      + "size: 18 reads several blocks per operation, so the older estimate undercounts."
                    : (bytesEstimated
                        ? "Byte rates are ESTIMATED as operations x op_bytes, which is exact below "
                          + "PostgreSQL 18 because one operation moves one block. 18 removed op_bytes and "
                          + "measures the bytes directly instead."
                        : "This server reports no byte figures at all - neither op_bytes nor the measured "
                          + "columns PostgreSQL 18 replaced it with - so the byte rates are null. The "
                          + "operation counts and the hit ratio are unaffected."),
                points = points.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                    interval_seconds = Math.Round(p.IntervalSeconds, 1),
                    /* Each rate is null when the reader could not rate the interval (#3653; the reader's SQL
                       says why that is unreachable today), and the write-side ones are null too when the
                       server tracks no writes - two different absences, both spelled null, neither 0. */
                    reads_per_second = p.ReadsPerSecond is { } reads ? Math.Round(reads, 3) : (double?)null,
                    writes_per_second = p.WriteCountersTracked && p.WritesPerSecond is { } writes ? Math.Round(writes, 3) : (double?)null,
                    extends_per_second = p.ExtendsPerSecond is { } extends ? Math.Round(extends, 3) : (double?)null,
                    /* The rate beside the ratio, because they answer different questions: cache_hit_pct
                       says what share the pool absorbed, hits_per_second says how much work there was to
                       absorb. A pair can hold 100% while doing almost nothing. */
                    hits_per_second = p.HitsPerSecond is { } hits ? Math.Round(hits, 3) : (double?)null,
                    /* Ring-buffer REUSE is a different thing and is not folded in here: a bulk operation
                       recycling its own buffers is not pressure on the pool, and conflating the two is the
                       standard misreading of pg_stat_io.

                       Null, not 0, when there is no interval to rate over (#3653; #3540 rule 1, readers
                       NULL-not-0 on unknowable) - the C# twin of the reader's SQL rate arms, which end at
                       END for the same reason, and spelled the way the sibling per-second keys in this
                       payload spell an unmeasured value (writes_per_second, write_bytes_per_second: a
                       flag-gated nullable). The null arm is unreachable today - the reader derives
                       IntervalSeconds from the DISTINCT collection times of the series and drops the
                       window's first snapshot, so every point's interval is positive - and a 0 here would
                       have been a measured idle second the day that changed, not an absent one. */
                    evictions_per_second = p.IntervalSeconds > 0
                        ? Math.Round(p.Evictions / p.IntervalSeconds, 3)
                        : (double?)null,
                    cache_hit_pct = p.CacheHitPct is { } hit ? Math.Round(hit, 2) : (double?)null,
                    /* From the timed intervals of the point only, and null without one (IoTrendSql). */
                    avg_read_ms = p.AvgReadMs is { } read ? Math.Round(read, 3) : (double?)null,
                    avg_write_ms = p.WriteCountersTracked && p.AvgWriteMs is { } write
                        ? Math.Round(write, 3)
                        : (double?)null,
                    /* #3897: the bucket's busiest and slowest single intervals, so a one-minute burst or stall
                       survives the bucket. The latency peak is nulled on the same rule as avg_read_ms. */
                    peak_reads_per_second = p.PeakReadsPerSecond is { } peak ? Math.Round(peak, 3) : (double?)null,
                    peak_read_ms = p.PeakReadMs is { } peakRead ? Math.Round(peakRead, 3) : (double?)null,
                    read_bytes_per_second = readBytesKnown && p.ReadBytesPerSecond is { } readBytes
                        ? Math.Round(readBytes, 1)
                        : (double?)null,
                    write_bytes_per_second = writeBytesKnown && p.WriteCountersTracked && p.WriteBytesPerSecond is { } writeBytes
                        ? Math.Round(writeBytes, 1)
                        : (double?)null,
                    counter_reset = p.CounterReset,
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_io_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_database_trend"), Description("Gets a time series for ONE PostgreSQL database from pg_stat_database: temp-file spills, cache-hit ratio, deadlocks and rollback share, bucketed to as_of. Differenced per interval - the raw counters are cumulative. cache_hit_pct/rollback_pct are null, not 0, on an empty interval. deadlocks is a COUNT per point, not a rate. include_sessions=true adds session fields to each point (null if unsampled). A point spanning a stats reset reports everything since, never a quiet interval. Empty: wrong name, only one snapshot so far, or none in the window - the message says which. <<GUIDE>> Gets a time series for ONE PostgreSQL database from pg_stat_database, in time buckets: temp-file spills, the buffer-cache hit ratio (with each bucket's worst interval), deadlocks and the rollback share. hours_back reaches 720 (30 days). This is where the cache hit ratio becomes usable at all - pg_stat_database's counters are cumulative since the last reset, so the ratio computed from them raw is a lifetime average that barely moves, and a database that fell off a cliff an hour ago still reports 99% because of the weeks behind it. Differenced per interval, the cliff is visible. Temp files are the same story: 'this database spilled 40 GB this week' does not say whether it was one bad afternoon or a steady leak, and the two have different fixes. Deadlocks are reported as a COUNT per point rather than a rate, because they are discrete server-recorded events. With include_sessions=true each point also carries session_time_ms, active_time_ms and idle_in_transaction_time_ms (milliseconds the point's intervals added), idle_in_transaction_pct (idle-in-transaction time over session time, the share that holds back vacuum) and the sessions started and ended abandoned, by a fatal error or killed, and the answer holds fewer, wider points. The collector keeps these counters on one capture in 15 minutes, so a point gets a figure only from an interval between two such captures (the first in the window has none), and they are null, never 0, where none was measured: rows stored before the V367 upgrade and any server below PostgreSQL 14, which has no such columns. The window totals (total_session_time_ms, total_sessions and the rest) print on every read. A counter that goes down across a reset counts the new value whole, the rule every figure here follows. A counter that fell while stats_reset stood still came back from a saved copy (AlloyDB does this at a restart): it counts nothing for that interval and still sets counter_reset. Omit database to follow the biggest temp-file spiller. PostgreSQL's shared-relations row - the cluster-wide catalog, which has a NULL database name - is followable by passing '(shared relations)' but is never chosen automatically. A point holding an interval that spans a pg_stat_reset or a crash restart is flagged and reports everything since the reset, rather than the quiet interval that clamping the difference at zero would show. Works on every PostgreSQL major and on a standby, where sorts spill exactly the way they do on a writer." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgDatabaseTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("The database to follow. Pass '(shared relations)' for PostgreSQL's cluster-wide catalog row. Omit to follow the biggest temp-file spiller in the window.")] string? database = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("Add the session and connection-drop fields to each point. Default false: points as before.")] bool include_sessions = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        /* #12053: the eight session fields take a point from about 270 to about 600 bytes, so a read that asks for them gets the
           narrower budget, and the default read keeps the resolution it always had. */
        GetPgDatabaseTrend(postgres, server_name, database, hours_back, as_of, bucket_minutes,
            include_sessions
                ? TrendBudget.Mcp(TrendBuckets.PgDatabaseSessionsMcpAutoPoints, TrendBuckets.PgDatabaseSessionsMaxPoints)
                : TrendBudget.Mcp(TrendBuckets.PgDatabaseMcpAutoPoints, TrendBuckets.PgDatabaseMaxPoints),
            include_sessions, logger, cancellationToken);

    /// <summary>
    /// get_pg_database_trend under an explicit <paramref name="budget"/> (#3897): the MCP tool passes its own, the web <c>/api/read</c> mirror
    /// <see cref="TrendBudget.Chart"/>. Window figures are counted from the buckets' own sums, worst intervals and interval counts.
    /// </summary>
    internal static async Task<string> GetPgDatabaseTrend(
        NpgsqlDataSource postgres, string? server_name, string? database, int hours_back, string? as_of,
        int? bucket_minutes, TrendBudget budget, bool includeSessions = false, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 2.3 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_pg_database_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);
            var requested = !string.IsNullOrWhiteSpace(database);
            string? chosen;

            if (requested)
            {
                var trimmed = database!.Trim();

                /* The label the single-window read prints for PostgreSQL's NULL datname row is accepted back
                   as input. Without this the shared-relations series would be visible in one read and
                   unaskable in the other, which is the kind of gap that makes a reader assume the data is
                   missing rather than the parameter is. */
                chosen = string.Equals(trimmed, DarlingPgDatabaseReader.SharedRelationsLabel, StringComparison.OrdinalIgnoreCase)
                    ? null
                    : trimmed;
            }
            else
            {
                chosen = await DarlingPgTrendReader.GetTopDatabaseAsync(
                    postgres, resolved.ServerId, start, windowEnd, cancellationToken);

                if (chosen is null)
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, await DarlingEngineCapability.NotCollectedStatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_database_stats", cancellationToken)
                        ?? NothingToFollow(await DarlingMcpWindowNotice.ReadForToolAsync(
                                postgres, "get_pg_database_trend", resolved.ServerName, start, windowEnd, emptyAnswer: true, logger, cancellationToken),
                            $"No database recorded block accesses or temp files on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, "
                            + "so there is nothing to follow."), cancellationToken, start);
                }
            }

            var points = await DarlingPgTrendReader.GetDatabaseTrendAsync(
                postgres, resolved.ServerId, chosen, start, windowEnd, bucketMinutes, cancellationToken);

            var label = chosen ?? DarlingPgDatabaseReader.SharedRelationsLabel;

            if (points.Count == 0)
            {
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_database_stats", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                /* The denominator, from the SAME relation the trend walks: pg_stat_database is a periodic
                   surface, so any stored sample proves somebody looked, and TWO are needed before a
                   cumulative counter can be differenced at all. A server whose first cycle has just run is
                   in exactly that state, and telling its operator the database was quiet would be a
                   confident wrong answer for as long as it takes the second cycle to land. */
                var (samplesInWindow, everCollected) = await DarlingPgDatabaseReader.GetCoverageAsync(
                    postgres, resolved.ServerId, start, windowEnd, cancellationToken);

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, NothingToFollow(await DarlingMcpWindowNotice.ReadForToolAsync(
                        postgres, "get_pg_database_trend", resolved.ServerName, start, windowEnd, emptyAnswer: true, logger, cancellationToken),
                    $"No differenced intervals for database '{label}' on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. "
                    + (samplesInWindow >= 2
                        ? "The collector has samples in this window, so this database is either not one of "
                          + "the ones it reports or its name is spelled differently - get_pg_database_stats "
                          + "lists what the server actually reports."
                        : samplesInWindow == 1
                            ? "Only ONE snapshot exists in this window and a cumulative counter needs two "
                              + "before it can be differenced, so this is too early rather than quiet - the "
                              + "next collection cycle fills it."
                            : everCollected
                                ? "No snapshot at all landed in this window, though this server has been "
                                  + "collected before. get_collection_health says whether the sweep is "
                                  + "running."
                                : "This server has never had pg_database_stats collected.")), cancellationToken, start);
            }

            var totalTempFiles = points.Sum(p => p.TempFiles);
            var totalTempBytes = points.Sum(p => p.TempBytes);
            var totalHits = points.Sum(p => p.BlksHit);
            var totalReads = points.Sum(p => p.BlksRead);
            var totalAccesses = totalHits + totalReads;
            var totalCommits = points.Sum(p => p.XactCommit);
            var totalRollbacks = points.Sum(p => p.XactRollback);
            /* Counted from the buckets' own interval counts, worst intervals and reset counts (#3897), so each
               figure below is about INTERVALS, as it always was, not about the buckets that hold them. */
            var spilledIntervals = points.Sum(p => p.IntervalsWithTempFiles);
            var rated = points.Where(p => p.WorstCacheHitPct.HasValue).ToList();
            var worst = rated.OrderBy(p => p.WorstCacheHitPct!.Value).FirstOrDefault();
            var resets = points.Sum(p => p.CounterResets);
            /* #12053: null when no point measured the column (a pre-V367 row or a server below 14), never the zero a
               plain Sum over nullable values would give. */
            static long? SumLong(System.Collections.Generic.IEnumerable<long?> values) => values.Any(v => v.HasValue) ? values.Sum(v => v ?? 0) : null;
            static double? SumDouble(System.Collections.Generic.IEnumerable<double?> values) => values.Any(v => v.HasValue) ? values.Sum(v => v ?? 0) : null;
            var sessionTimeMs = SumDouble(points.Select(p => p.SessionTimeMs));
            var idleTimeMs = SumDouble(points.Select(p => p.IdleInTransactionTimeMs));

            double? windowHitPct = totalAccesses > 0
                ? Math.Round((double)totalHits / totalAccesses * 100, 2)
                : null;

            /* #7010: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote). A window of
               90 minutes or less starts no probe; a failed probe costs the notice, never the series. */
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_database_trend", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                database = label,
                is_shared_relations = chosen is null,
                database_source = requested
                    ? "as requested"
                    : "chosen automatically: the biggest temp-file spiller in this window, or the busiest by "
                      + "block access when nothing spilled. PostgreSQL's shared-relations row is never "
                      + "chosen automatically - it is the cluster-wide catalog and never the database in "
                      + "trouble - but it is followable by passing '(shared relations)'.",
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "database_trend",
                point_count = points.Count,
                /* The differenced intervals the points summarize — what point_count counted before #3897. */
                interval_count = points.Sum(p => p.Intervals),
                counter_reset_count = resets,
                intervals_with_temp_files = spilledIntervals,
                total_temp_files = totalTempFiles,
                total_temp_bytes = totalTempBytes,
                total_deadlocks = points.Sum(p => p.Deadlocks),
                /* #12053: the window's session time and connection drops, summed from the points. Null when nothing in the
                   window measured them. idle_in_transaction_pct_window is idle over session time for the window. */
                total_session_time_ms = sessionTimeMs is { } st ? Math.Round(st, 0) : (double?)null,
                total_active_time_ms = SumDouble(points.Select(p => p.ActiveTimeMs)) is { } at ? Math.Round(at, 0) : (double?)null,
                total_idle_in_transaction_time_ms = idleTimeMs is { } it ? Math.Round(it, 0) : (double?)null,
                idle_in_transaction_pct_window = sessionTimeMs is > 0 && idleTimeMs is { } idle
                    ? Math.Round(idle / sessionTimeMs.Value * 100, 2)
                    : (double?)null,
                total_sessions = SumLong(points.Select(p => p.Sessions)),
                total_sessions_abandoned = SumLong(points.Select(p => p.SessionsAbandoned)),
                total_sessions_fatal = SumLong(points.Select(p => p.SessionsFatal)),
                total_sessions_killed = SumLong(points.Select(p => p.SessionsKilled)),
                /* The RANGE, not just the average. The average over the window is what the single-window
                   read already gives; the reason to difference per interval is that a database can average
                   99% and still have spent twenty minutes at 40%, and only the floor says so. */
                cache_hit_pct_window = windowHitPct,
                worst_interval_cache_hit_pct = worst is not null
                    ? Math.Round(worst.WorstCacheHitPct!.Value, 2)
                    : (double?)null,
                worst_interval_at = McpHelpers.FormatUtcInstant(worst?.WorstCacheHitAt),
                /* Max over the RATED intervals — each bucket's own peak (#3897); null only if no interval could be
                   rated (#3653, unreachable today). */
                peak_temp_bytes_per_second = points.Max(p => p.PeakTempBytesPerSecond) is { } peakTemp ? Math.Round(peakTemp, 1) : (double?)null,
                /* The same prose the single-window read serves, from the same method: the scale of a spill
                   decides whether work_mem is the answer or a plan is, and two copies of that judgement is
                   how it stops being one judgement. */
                spill_finding = DarlingMcpPgDatabaseTools.SpillFinding(totalTempFiles, totalTempBytes),
                cache_finding = DarlingMcpPgDatabaseTools.CacheHitFinding(windowHitPct),
                xact_commit = totalCommits,
                xact_rollback = totalRollbacks,
                rollback_finding = DarlingMcpPgDatabaseTools.RollbackFinding(totalCommits, totalRollbacks),
                note = "Every figure is built from the difference between CONSECUTIVE snapshots; a point sums "
                     + "the intervals in its bucket and, where it is a rate, normalises per SECOND by the seconds "
                     + "they covered. cache_hit_pct and rollback_pct are "
                     + "NULL rather than zero for a point with no block accesses or no completed "
                     + "transactions, because a ratio over nothing is absent rather than bad; "
                     + "worst_cache_hit_pct is the point's worst single interval. deadlocks is a "
                     + "COUNT for the point, not a rate: they are discrete events, and per-second would "
                     + "render every real one as four leading zeros. The window's session totals "
                     + "(total_session_time_ms, total_sessions and the rest) are NULL when fewer than two "
                     + "samples carrying them fall in the window - the collector keeps them on one capture in "
                     + "15 minutes - or the server is below PostgreSQL 14. Pass include_sessions=true for "
                     + "them per point."
                     + (resets > 0
                         ? $"  {CountText.Plural(resets, "interval")} {(resets == 1 ? "spans" : "span")} a statistics RESET - pg_stat_reset(), or a crash "
                           + $"restart discarding the statistics - and {(resets == 1 ? "reports" : "report")} everything since the reset "
                           + "rather than the quiet interval that clamping at zero would have shown. A counter that fell "
                           + "while stats_reset stood still came back from a saved copy and adds nothing there."
                         : string.Empty),
                /* #12053: the session fields ride on a point only when include_sessions is true, so a default read is
                   byte-identical to what it was before they existed. The window totals above print either way. */
                points = includeSessions
                    ? points.Select(p => (object)new
                    {
                        collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                        /* Null when the reader had no positive interval to rate over (#3653), as the ratios
                           beside it have always been null over nothing. */
                        transactions_per_second = p.TransactionsPerSecond is { } tps ? Math.Round(tps, 3) : (double?)null,
                        rollback_pct = p.RollbackPct is { } rb ? Math.Round(rb, 2) : (double?)null,
                        cache_hit_pct = p.CacheHitPct is { } hit ? Math.Round(hit, 2) : (double?)null,
                        temp_files = p.TempFiles,
                        temp_bytes = p.TempBytes,
                        temp_bytes_per_second = p.TempBytesPerSecond is { } tempBytes ? Math.Round(tempBytes, 1) : (double?)null,
                        deadlocks = p.Deadlocks,
                        counter_reset = p.CounterReset,
                        /* #3897: the bucket's worst single interval and biggest single-interval spill, so the cliff
                           survives the bucket's pooled ratio. */
                        worst_cache_hit_pct = p.WorstCacheHitPct is { } worstHit ? Math.Round(worstHit, 2) : (double?)null,
                        peak_temp_bytes_per_second = p.PeakTempBytesPerSecond is { } peakSpill ? Math.Round(peakSpill, 1) : (double?)null,
                        /* #12053: null where no interval of the point measured the column, never zero. */
                        session_time_ms = p.SessionTimeMs is { } sessionMs ? Math.Round(sessionMs, 0) : (double?)null,
                        active_time_ms = p.ActiveTimeMs is { } activeMs ? Math.Round(activeMs, 0) : (double?)null,
                        idle_in_transaction_time_ms = p.IdleInTransactionTimeMs is { } idleMs ? Math.Round(idleMs, 0) : (double?)null,
                        idle_in_transaction_pct = p.IdleInTransactionPct is { } idlePct ? Math.Round(idlePct, 2) : (double?)null,
                        sessions = p.Sessions,
                        sessions_abandoned = p.SessionsAbandoned,
                        sessions_fatal = p.SessionsFatal,
                        sessions_killed = p.SessionsKilled,
                    })
                    : points.Select(p => (object)new
                    {
                        collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                        /* Null when the reader had no positive interval to rate over (#3653), as the ratios
                           beside it have always been null over nothing. */
                        transactions_per_second = p.TransactionsPerSecond is { } tps ? Math.Round(tps, 3) : (double?)null,
                        rollback_pct = p.RollbackPct is { } rb ? Math.Round(rb, 2) : (double?)null,
                        cache_hit_pct = p.CacheHitPct is { } hit ? Math.Round(hit, 2) : (double?)null,
                        temp_files = p.TempFiles,
                        temp_bytes = p.TempBytes,
                        temp_bytes_per_second = p.TempBytesPerSecond is { } tempBytes ? Math.Round(tempBytes, 1) : (double?)null,
                        deadlocks = p.Deadlocks,
                        counter_reset = p.CounterReset,
                        /* #3897: the bucket's worst single interval and biggest single-interval spill, so the cliff
                           survives the bucket's pooled ratio. */
                        worst_cache_hit_pct = p.WorstCacheHitPct is { } worstHit ? Math.Round(worstHit, 2) : (double?)null,
                        peak_temp_bytes_per_second = p.PeakTempBytesPerSecond is { } peakSpill ? Math.Round(peakSpill, 1) : (double?)null,
                    }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_database_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_server_trend"), Description("Gets a server-wide time series for a PostgreSQL server from pg_stat_database, in time buckets: transactions per second (commits plus rollbacks) and temp-file bytes per second, summed over every database. Differenced per interval - the raw counters are cumulative. A bucket whose interval spans a stats reset or a crash restart sets counter_reset and counts the new value whole, never a negative. status ok, empty (collector ran, nothing to difference), unavailable (collector did not run in the window) or not_collected (the engine has no source). <<GUIDE>> Gets the whole server's load as one series: transactions_per_second (commits plus rollbacks) and temp_bytes_per_second, each database differenced on its own series and then summed, so a database that appears or resets inside the window cannot move the total backwards. hours_back reaches 720 (30 days). bucket_minutes and as_of cut buckets on the same edges as get_pg_database_trend, get_pg_checkpoint_trend and the other bucketed trends, so two reads with the same bucket_minutes and as_of line up point for point. Each bucket carries xact_commit, xact_rollback and temp_bytes (the counts the rates come from) and intervals. counter_reset is true on a bucket holding an interval where a database's counters went down or its stats_reset moved; the new value is counted whole, the rule get_pg_database_trend follows, except that a counter that fell while stats_reset stood still (AlloyDB at a restart) counts nothing. A database created inside the window enters the total at its second sample. For one database use get_pg_database_trend. Works on every PostgreSQL major and on a standby." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgServerTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgServerTrend(postgres, server_name, hours_back, as_of, bucket_minutes,
            TrendBudget.Mcp(TrendBuckets.PgDatabaseMcpAutoPoints, TrendBuckets.PgDatabaseMaxPoints), logger, cancellationToken);

    /// <summary>get_pg_server_trend under an explicit <paramref name="budget"/> (#12276): the MCP tool passes its own, the web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>.</summary>
    internal static async Task<string> GetPgServerTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_pg_server_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);
            var points = await DarlingPgTrendReader.GetServerTrendAsync(postgres, resolved.ServerId, start, windowEnd, bucketMinutes, cancellationToken);

            if (points.Count == 0)
            {
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_database_stats", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                var (samples, everCollected) = await DarlingPgDatabaseReader.GetCoverageAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, EmptyStatus(
                    await EmptyHintsAsync(postgres, "get_pg_server_trend", resolved.ServerName, start, windowEnd, logger, cancellationToken),
                    TrendCoverageStatus(samples),
                    TrendCoverageMessage("pg_database_stats", resolved.DisplayName, hours_back, samples, everCollected)), cancellationToken, start);
            }

            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_server_trend", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "ok",
                point_count = points.Count,
                interval_count = points.Sum(p => p.Intervals),
                counter_reset_count = points.Count(p => p.CounterReset),
                note = "Each database's counters are differenced on their own series and the differences summed per snapshot; a bucket's rates are its summed counts over the "
                     + "seconds its intervals covered. counter_reset marks a bucket holding an interval where a database's counters went down or its stats_reset moved: "
                     + "the new value is counted whole, never a negative, or not at all when stats_reset stood still. A database created inside the window enters the total at its second sample.",
                points = points.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                    transactions_per_second = p.TransactionsPerSecond is { } tps ? Math.Round(tps, 3) : (double?)null,
                    temp_bytes_per_second = p.TempBytesPerSecond is { } tbs ? Math.Round(tbs, 1) : (double?)null,
                    xact_commit = p.XactCommit,
                    xact_rollback = p.XactRollback,
                    temp_bytes = p.TempBytes,
                    intervals = p.Intervals,
                    counter_reset = p.CounterReset,
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_server_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_checkpoint_trend"), Description("Gets a time series of PostgreSQL checkpoints from pg_write_stats, in time buckets: timed checkpoints, requested checkpoints (WAL volume forced one, not on Aurora) and checkpoint write time in milliseconds. Differenced per interval - the raw counters are cumulative. restart is true on a bucket holding a postmaster restart, whose requested and write_ms are null. counter_reset marks a stats reset, counted whole, never a negative. status ok, empty, unavailable (collector did not run in the window) or not_collected (the engine has no source). <<GUIDE>> Gets checkpoint activity over time. checkpoints_timed fired on checkpoint_timeout, checkpoints_requested because WAL volume demanded one (from PostgreSQL 17 both stay 0 on a standby, where restartpoints counts the restart points it completed, and below 17 restartpoints is null and a standby's restart points are in the checkpoint counts): a rising requested count against timed is the max_wal_size-too-small signal (a restart bucket states none), and write_ms is the time those checkpoints spent writing buffers. hours_back reaches 720 (30 days). bucket_minutes and as_of cut buckets on the same edges as get_pg_server_trend and the other bucketed trends, so two reads with the same bucket_minutes and as_of line up point for point. restart is true on a bucket holding a postmaster restart: a clean restart adds one shutdown checkpoint to the requested count and its own write time, with nothing to separate it from the workload's, so a restart bucket has no requested or write_ms figure (null, never 0, never evidence of WAL pressure) and checkpoints_timed stays. counter_reset is true where the checkpointer's counters went down or its stats_reset moved; the new value is counted whole, except that a counter that fell while stats_reset stood still (AlloyDB at a restart) counts nothing. A figure is null, never 0, when the PostgreSQL major does not supply the column. get_pg_write_stats gives the window total and the restart list. Works on every PostgreSQL major." + McpHelpers.UtcCollectionTimeDescription)]
    public static Task<string> GetPgCheckpointTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetPgCheckpointTrend(postgres, server_name, hours_back, as_of, bucket_minutes,
            TrendBudget.Mcp(TrendBuckets.PgDatabaseMcpAutoPoints, TrendBuckets.PgDatabaseMaxPoints), logger, cancellationToken);

    /// <summary>get_pg_checkpoint_trend under an explicit <paramref name="budget"/> (#12276).</summary>
    internal static async Task<string> GetPgCheckpointTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_pg_checkpoint_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var start = windowEnd.AddHours(-hours_back);
            var points = await DarlingPgWriteStatsReader.GetPgCheckpointTrendAsync(postgres, resolved.ServerId, start, windowEnd, bucketMinutes, cancellationToken);

            if (points.Count == 0)
            {
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_write_stats", cancellationToken);
                if (gated != null)
                {
                    return gated;
                }

                var (samples, everCollected) = await DarlingPgWriteStatsReader.GetCoverageAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, EmptyStatus(
                    await EmptyHintsAsync(postgres, "get_pg_checkpoint_trend", resolved.ServerName, start, windowEnd, logger, cancellationToken),
                    TrendCoverageStatus(samples),
                    TrendCoverageMessage("pg_write_stats", resolved.DisplayName, hours_back, samples, everCollected)), cancellationToken, start);
            }

            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_checkpoint_trend", resolved.ServerName, start, windowEnd, emptyAnswer: false, logger, cancellationToken);
            var (_, engineKind) = await DarlingEngineCapability.PostgresTargetFactsAsync(postgres, resolved.ServerId, cancellationToken);

            return DarlingMcpWindowNotice.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = TrendBuckets.AggregateNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                status = "ok",
                point_count = points.Count,
                interval_count = points.Sum(p => p.Intervals),
                counter_reset_count = points.Count(p => p.CounterReset),
                restart_count = points.Count(p => p.Restart),
                note = "Each figure is the difference between CONSECUTIVE samples, summed over the bucket. restart is true on a bucket holding a postmaster restart: the shutdown "
                     + "checkpoint is counted as requested and adds its own write time, so that bucket's checkpoints_requested and write_ms are null (unknown, not zero). counter_reset marks a stats reset, "
                     + "counted whole, never a negative, or not at all when stats_reset stood still. A figure is null where the PostgreSQL major does not supply the column. "
                     + "A standby makes restart points and not checkpoints: restartpoints counts the completed ones.",
                /* #13734: the conclusion get_pg_write_stats carries, over this reply's own figures. Null on every other engine. */
                checkpoint_note = MonitoredEngineKind.IsAurora(engineKind) ? PgWriteStatsText.AuroraCheckpointTrendNote : null,
                points = points.Select(p => new
                {
                    collection_time = McpHelpers.FormatUtcInstant(p.CollectionTimeUtc),
                    checkpoints_timed = p.CheckpointsTimed,
                    checkpoints_requested = p.CheckpointsRequested,
                    restartpoints = p.Restartpoints,
                    write_ms = p.WriteMs is { } w ? Math.Round(w, 1) : (double?)null,
                    intervals = p.Intervals,
                    counter_reset = p.CounterReset,
                    restart = p.Restart,
                }),
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_checkpoint_trend", ex);
        }
    }

    /// <summary>The status word for a trend read that differenced nothing (#12276): <c>empty</c> when the collector ran (a sample sits in the window, so a quiet window is a true negative or too early for a second), <c>unavailable</c> when none did.</summary>
    private static string TrendCoverageStatus(int samplesInWindow) => samplesInWindow >= 1 ? "empty" : "unavailable";

    private static string TrendCoverageMessage(string collector, string displayName, int hoursBack, int samplesInWindow, bool everCollected) =>
        samplesInWindow >= 2
            ? $"{collector} has samples for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} but nothing could be differenced from them."
            : samplesInWindow == 1
                ? $"Only ONE {collector} snapshot exists for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, and a cumulative counter needs two before it can be differenced: this is too early rather than quiet, the next collection cycle fills it."
                : everCollected
                    ? $"No {collector} snapshot landed for {displayName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}, though this server has been collected before. get_collection_health says whether the sweep is running."
                    : $"{collector} has never been collected for {displayName}.";

    /// <summary>
    /// The hints an EMPTY trend answer carries (#7010): the window floor probed on the web's own source for the read, so an empty answer over a
    /// window that starts before the store's data says so instead of reading as a quiet server. A failed probe answers no hints.
    /// </summary>
    private static async Task<object?> EmptyHintsAsync(
        NpgsqlDataSource postgres, string tool, string serverName, DateTime start, DateTime windowEnd, ILogger? logger, CancellationToken cancellationToken) =>
        (await DarlingMcpWindowNotice.ReadForToolAsync(postgres, tool, serverName, start, windowEnd, emptyAnswer: true, logger, cancellationToken)).AsHints();

    /// <summary>A status envelope carrying the window-floor <paramref name="hints"/> (omitted when null).</summary>
    private static string EmptyStatus(object? hints, string status, string message) => McpHelpers.Status(status, message, hints);

    /// <summary>
    /// #13036: the empty answer of a trend with nothing to follow. A range of which nothing was watched or held gets the watched-range sentence
    /// alone, and a partly watched one gets it after <paramref name="message"/>.
    /// </summary>
    private static string NothingToFollow(McpWindowNotice notice, string message) =>
        EmptyStatus(notice.AsHints(), "empty", notice.AfterText(message));
}
