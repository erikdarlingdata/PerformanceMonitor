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
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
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
/// The windowed-trend read MCP tools over Darling's Postgres store, siblings of <see cref="DarlingMcpDataTools"/>. Each
/// mirrors Lite's <c>Mcp*Tools</c> trend tool field for field, so a response-shape change must land in both.
/// <para>Reads go through <see cref="DarlingTrendReader"/>, windowed on naive-UTC <c>collection_time</c>. The unkeyed trends
/// tell a quiet window ("empty") from a server never sampled ("unavailable") (#2485).</para>
/// <para>The reads over rolled tables route by retention tier (#2353, #3541, #2736) because raw rows drop at
/// <see cref="TimescaleSupport.RawRetentionSpan"/>. They publish <c>source</c>, <c>effective_start</c>,
/// <c>effective_hours_back</c>, <c>window_truncated</c> and <c>bucket</c>, on the empty path too.</para>
/// <para>The window floor is spelled <c>window_truncated</c>, not <c>truncated</c> (#3653): the latter is <c>limit</c> biting,
/// this is the store's reach. Tools publishing it carry <see cref="McpHelpers.WindowTruncatedDescription"/>, and
/// <c>McpPayloadContractCensusTests</c> holds the key.</para>
/// <para>Every trend ends with <c>discontinuities[]</c> (#3653, #3694, #3705), baseline re-sets in the same window
/// (<see cref="BaselineDiscontinuities.PayloadKey"/>), since a step may be the instrument re-baselining.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpTrendTools
{
    /// <summary>
    /// The clock the duration-trend tools hand to the tier decision (#5638), captured ONCE per call: with no <paramref name="asOf"/> the
    /// window's end IS the clock, and with one it is a wall-clock reading, never the anchor. The rule is
    /// <see cref="DurationTrendRouting.TierClock"/> (#5725), shared with the viewer.
    /// </summary>
    internal static DateTime TierClock(string? asOf, DateTime windowEndUtc, Func<DateTime>? wallClock = null) =>
        DurationTrendRouting.TierClock(string.IsNullOrWhiteSpace(asOf), windowEndUtc, wallClock);

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_memory_trend"), Description("Gets memory usage over time in time buckets: total server, target, buffer pool and plan cache memory, with granted memory from the memory-grant series joined per bucket. total_granted_mb is null where that series has no snapshot (granted_note says why); use get_memory_grants for grant detail. A reply over the 32,768-byte response budget keeps the newest whole points: budget_truncated is true with a budget_note saying how many of how many points fit and the time of the first point returned (set as_of to that time to read the points before it, or pass a wider bucket_minutes when the note offers one)." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetMemoryTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetMemoryTrend(
            postgres, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.MemoryMaxPoints), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>get_memory_trend under an explicit <paramref name="budget"/> (#3960): the MCP tool passes its own, the
    /// web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>. The memory samples and the memory-grant
    /// snapshots are bucketed at the same width and joined on the bucket (<see cref="TrendPayloads.MemoryTrend"/>).
    /// #11243: this form keeps every point, as the web viewer's mirror reads it.</summary>
    internal static Task<string> GetMemoryTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default) =>
        GetMemoryTrend(postgres, server_name, hours_back, as_of, bucket_minutes, budget, null, cancellationToken);

    /// <summary>#11243: The form above under an explicit <paramref name="responseByteBudget"/>. The MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/> and keeps the newest points that fit it.</summary>
    internal static async Task<string> GetMemoryTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 0.86 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_memory_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var now = windowEnd;
            var points = await DarlingTrendReader.GetMemoryBucketsAsync(postgres, resolved.ServerId, now.AddHours(-hours_back), now, bucketMinutes, cancellationToken);
            if (points.Count == 0)
            {
                /*
                    "No memory trend data available" was true of two opposite states and told the caller
                    neither. A server that collected fine and was simply quiet in THIS window wants the
                    window widened; a server the collector has never touched wants somebody to go look at
                    collection, and widening will never fill it. Probed only here, on the path that already
                    found nothing, against the SAME source the trend read.
                */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_stats", cancellationToken);
                if (gated != null)
                {
                    return AzureMasterFiguresReply.Attach(gated, masterNote);
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "memory_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (precondition != null)
                {
                    return AzureMasterFiguresReply.Attach(precondition, masterNote);
                }

                var emptyNotice = await TrendNoticeAsync(postgres, "memory_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, cancellationToken);
                /* #7167: one memory_stats row lands per cycle, so no rows means collection stopped, not quiet. A window the notice says was cut does not claim
                   to be quiet, and a server that is offline answers unavailable, as the get_pg_* reads do. */
                var memoryAnswer = await DarlingTrendReader.HasAnyMemoryStatAsync(postgres, resolved.ServerId, cancellationToken)
                    ? McpHelpers.Status(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"No memory samples recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". This server HAS collected memory stats before, so this window is genuinely quiet rather than broken: widen hours_back to find the most recent samples."),
                        emptyNotice.AsHints())
                    : McpHelpers.Status(
                        "unavailable",
                        $"No memory stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: the memory_stats collector has stored nothing at all for this server. Check that collection is running and that the server is enabled; get_memory_stats will be equally empty until it does.", emptyNotice.AsHints());
                return AzureMasterFiguresReply.Attach(await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, memoryAnswer, cancellationToken, now.AddHours(-hours_back)), masterNote);
            }

            /* Joined from the memory-grant series (#3548), SUM(granted_memory_mb) across pools per snapshot — the
               series the viewer's Memory Overview overlay charts — bucketed at the SAME width and joined on the
               bucket (#3960), where it used to be the nearest snapshot within 30 seconds of each memory sample. A
               bucket no grant snapshot fell into publishes null, never a fabricated 0 (#3529); a genuine 0.0 still
               appears where snapshots exist with nothing granted. Lite's tool builds the same payload. */
            var grants = await DarlingTrendReader.GetGrantBucketsAsync(postgres, resolved.ServerId, now.AddHours(-hours_back), now, bucketMinutes, cancellationToken);
            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, now.AddHours(-hours_back), now, cancellationToken);

            /* #7010: the window-floor notice, appended to the shared payload (Lite builds it too). */
            var notice = await TrendNoticeAsync(postgres, "memory_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: false, cancellationToken);
            var trendReply = DarlingMcpWindowNotice.Attach(
                TrendPayloads.MemoryTrend(
                    resolved.DisplayName, hours_back, points, grants, bucketMinutes, bucket_minutes is not null,
                    budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities)),
                notice);

            /* #11243: a week of memory points ran past the 32,768-byte response budget with no word of it. The MCP tool keeps the newest whole
               points that fit and says so (budget_truncated, budget_note with how many of how many fit, the first point returned, the bucket
               width that fits the window and the as_of that reads the points before it), as get_query_trend does. The bucket is not widened here:
               the note offers a wider bucket_minutes and the caller passes it. The web mirror passes no budget and keeps every point its chart
               draws. Lite's twin. */
            return AzureMasterFiguresReply.Attach(responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArrayInReply(
                    trendReply, "trend", "newest points kept, oldest first", "points",
                    kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, 1, points[points.Count - kept].BucketStart),
                    "budget_truncated", "budget_note", AzureMasterFiguresReply.BudgetLess(masterNote, byteBudget), keepNewest: true)
                : trendReply, masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_memory_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_perfmon_trend"), Description("Gets one performance counter over time in buckets, ending at as_of. counter_kind says the unit: gauge - value is the bucket average, delta_value and sample_interval_seconds null (no delta for a level); rate - per-second is delta_value divided by sample_interval_seconds, never delta_value alone or when the interval is 0; other - delta_value is a non-rate change; null - classify by name (ends in /sec = rate). No points never returns empty: not_collected covers a gated engine, Page Life Expectancy, or an unknown counter name; unavailable: no counter at all collected in the window. <<GUIDE>> Gets one performance counter over time in time buckets. hours_back reaches 720 (30 days). Use get_perfmon_stats first to see available counter names. artifacts_set_aside counts an isolated single-sample Wait Statistics spike excluded from the sums before bucketing (notes explains it); it is not a missing-data count. counter_kind (from the stored cntr_type) says what a point's number is: 'gauge', value is the bucket's average reading and peak_value its highest, delta_value and sample_interval_seconds are null because a level has no delta; 'rate', the per-second figure is delta_value divided by sample_interval_seconds, never delta_value alone, and never where sample_interval_seconds is 0 (no delta was knowable), and each point carries it as per_second (null where the interval is 0); 'other', delta_value is the change of an average/fraction numerator, not a rate and not a level; null, the rows predate the stored type or the instances mix types, so classify by name (a name ending in /sec is a rate)." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetPerfmonTrend(
        NpgsqlDataSource postgres,
        [Description("The exact counter name, e.g. 'Batch Requests/sec'. get_perfmon_stats lists the names.")] string counter_name,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetPerfmonTrend(postgres, counter_name, server_name, hours_back, as_of, bucket_minutes, TrendBudget.Mcp(TrendBuckets.PerfmonMaxPoints), cancellationToken);

    /// <summary>get_perfmon_trend under an explicit <paramref name="budget"/> (#3960): the MCP tool passes its own,
    /// the web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>.</summary>
    internal static async Task<string> GetPerfmonTrend(
        NpgsqlDataSource postgres, string counter_name, string? server_name, int hours_back, string? as_of, int? bucket_minutes,
        TrendBudget budget, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5574: reaches the raw table's 30-day retention (720 h); 1.3 s cold at 30 days on a large store once the compressed perfmon_stats
           data was re-grouped by counter (it read 11.2 s while the compression grouped by server only, so the read decoded every counter's
           name). The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_perfmon_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var now = windowEnd;
            var start = now.AddHours(-hours_back);
            var bucketsResult = await DarlingTrendReader.GetPerfmonBucketsAsync(postgres, resolved.ServerId, counter_name, start, now, bucketMinutes, cancellationToken);
            var points = bucketsResult.Points;
            if (points.Count == 0)
            {
                /* The engine question comes BEFORE the distinct-counter probe, not after it. Both are on
                   the miss path, so either order keeps the property that matters — but a permanently gated
                   engine takes this branch on every call, forever, and neither the probe nor the PLE branch
                   below could tell it anything. Asking first makes that case one query instead of two. */
                var gated = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "perfmon_stats", cancellationToken);
                if (gated != null)
                {
                    return AzureMasterFiguresReply.Attach(gated, masterNote);
                }

                /* No points can mean three different things to a caller. Distinguish them so an LLM
                   doesn't read a bad counter name as "this metric looks fine" — Lite's get_perfmon_trend
                   miss vocabulary. */
                var collected = await DarlingTrendReader.GetDistinctPerfmonCountersAsync(postgres, resolved.ServerId, start, now, cancellationToken);

                /* Page Life Expectancy is the counter people reach for by habit; it is intentionally
                   not collected, so an empty trend would otherwise be misread as "PLE looks fine." */
                if (IsPageLifeExpectancy(counter_name))
                    return AzureMasterFiguresReply.Attach(McpHelpers.Status(
                        "not_collected",
                        $"No trend data for counter '{counter_name}'. Page Life Expectancy is a legacy metric and is intentionally not collected. " +
                        "Use get_memory_stats for buffer pool / memory pressure instead.",
                        new { collected_counters = collected }), masterNote);

                /* #10204: the collector's newest run recorded a named skip: that is the answer, asked AFTER the engine gate and the PLE answer above
                   (a permanent answer is never replaced by a fixable-sounding one) and only for a counter the skip could be hiding: nothing was
                   collected in the window, or this counter was. An unknown counter over a window that holds other counters keeps its own answer
                   below. Lite's twin. */
                if ((collected.Count == 0 || collected.Contains(counter_name))
                    && await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "perfmon_stats", (start, windowEnd), cancellationToken) is { } precondition)
                {
                    return AzureMasterFiguresReply.Attach(precondition, masterNote);
                }

                /* Nothing collected at all for this server in the window: the collector likely hasn't
                   produced perfmon data yet (delta counters need two cycles). Not retrievable now. */
                if (collected.Count == 0)
                {
                    var emptyNotice = await TrendNoticeAsync(postgres, "perfmon_stats", resolved.ServerName, start, now, emptyAnswer: true, cancellationToken);
                    return AzureMasterFiguresReply.Attach(await DarlingServerOfflineNote.OrAddedAfterRangeAsync(postgres, resolved.ServerId, start, now, McpHelpers.Status(
                        "unavailable",
                        $"No trend data for counter '{counter_name}'. No perfmon counters have been collected for this server {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} yet " +
                        "(the collector may not have run, or delta counters need a second collection cycle).",
                        emptyNotice.AsHints()), cancellationToken), masterNote);
                }

                /* Other counters exist but not this one: the name is almost certainly wrong. Hand back
                   the collected names so the caller can correct it. */
                return AzureMasterFiguresReply.Attach(McpHelpers.Status(
                    "not_collected",
                    $"No trend data for counter '{counter_name}'. It may not be a counter this server collects: see hints.collected_counters for the {collected.Count} that are.",
                    new { collected_counters = collected }), masterNote);
            }

            /* sample_interval_seconds is the delta's denominator, and the only way a caller can tell a
               fabricated zero from an idle interval: 0 means no delta was knowable (first sighting,
               counter reset, or a gap past the policy), so delta_value = 0 with an interval of 0 must
               NOT be read as "no activity". Derive rates as delta_value / sample_interval_seconds
               rather than assuming a fixed cadence — fleet gaps run p50 299 s, p99 830 s, so dividing
               by the configured 60 s is wrong by whatever the jitter was (#2233, #2234). A bucket sums its
               deltas and the seconds they accrued over (#3960), so that division still holds per point.

               counter_kind is the series' stored type read three ways (V132, #3653 A7): the type of any
               point that has one, because a counter's type does not change and the read reports a type
               only where the point's instance rows agree; null when no point has one. A gauge's points
               publish null delta_value and null sample_interval_seconds — the collector writes neither for a
               level — and value is the bucket's average reading. Lite's McpPerfmonTools builds the same
               payload (TrendPayloads.PerfmonTrend). */
            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, start, now, cancellationToken);

            /* #7010: the window-floor notice, appended to the shared payload (Lite builds it too). */
            var notice = await TrendNoticeAsync(postgres, "perfmon_stats", resolved.ServerName, start, now, emptyAnswer: false, cancellationToken);
            return AzureMasterFiguresReply.Attach(DarlingMcpWindowNotice.Attach(
                TrendPayloads.PerfmonTrend(
                    resolved.DisplayName, counter_name, hours_back, points, bucketMinutes, bucket_minutes is not null,
                    budget.AutoPoints, BaselineDiscontinuities.ToPayload(discontinuities), bucketsResult.ArtifactsSetAside),
                notice), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_perfmon_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_file_io_trend"), Description("Gets file I/O read and write latency over time per database, data and log files pooled, heaviest I/O stall first; past the top five the rest fold into one (other) line. database_name charts one database per file. Useful for spotting degradation in storage performance." + McpHelpers.UtcStampsDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetFileIoTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RawTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("One database, charted per file. Omit for every database.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetFileIoTrend(postgres, server_name, hours_back, as_of, bucket_minutes, DatabaseFilter.One(database_name), TrendBudget.Mcp(TrendBuckets.FileIoMcpAutoPoints, TrendBuckets.FileIoMaxPoints), cancellationToken);

    /// <summary>
    /// get_file_io_trend under an explicit <paramref name="budget"/> (#3897): the tool passes its own and the web mirror
    /// <see cref="TrendBudget.Chart"/>.
    /// <para>Two reads sharing one CTE: the first ranks active series and its length picks the bucket width, the second buckets
    /// only those lines.</para>
    /// <para><paramref name="databases"/> (#5244) limits both. One database draws per file, more draw per database. Top five plus
    /// "(other)" applies after the filter. Names are matched exactly, spaces included.</para>
    /// </summary>
    internal static async Task<string> GetFileIoTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes,
        DatabaseFilter databases, TrendBudget budget, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: reaches the raw table's 30-day retention (720 h); 6.3 s at 30 days on a large store. The ceiling is the WebReadReach row. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_file_io_trend"), out var windowEnd);
        if (validation != null) return validation;

        /* An unusable width is a fault in the request whatever the window holds, so it is refused before anything
           is read; the cap waits for the ranking, because it depends on how many lines there are to draw. */
        var widthError = TrendBuckets.ValidateWidth(bucket_minutes);
        if (widthError != null) return widthError;

        /* The one-database case is the per-file chart; the same single name is what the empty answer names. */
        var scope = databases.Names.Count == 1 ? databases.Names[0] : null;
        var echo = databases.Describe();

        try
        {
            var now = windowEnd;
            var start = now.AddHours(-hours_back);
            var series = await DarlingTrendReader.GetFileIoSeriesAsync(postgres, resolved.ServerId, start, now, databases, cancellationToken);
            if (series.Count == 0)
            {
                /* Same two states as the memory trend, same probe discipline. The quiet-window sentence
                   carries one extra clause the others do not need: the ranking counts only series that read
                   or wrote, so a genuinely idle file set is empty here even on a server whose file_io_stats
                   collector ran every cycle. */
                var gated = McpHelpers.WithDatabase(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", cancellationToken), echo);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = McpHelpers.WithDatabase(await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "file_io_stats", (start, windowEnd), cancellationToken), echo);
                if (precondition != null)
                {
                    return precondition;
                }

                var everCollected = await DarlingTrendReader.HasAnyFileIoStatAsync(postgres, resolved.ServerId, cancellationToken);
                var emptyNotice = await TrendNoticeAsync(postgres, "file_io_stats", resolved.ServerName, start, now, emptyAnswer: true, cancellationToken);

                /* A scoped read that found nothing is first a question about the NAME: a misspelt database
                   and an idle one land here alike, and only the collected names tell them apart. With a list the
                   sentence says "the chosen databases" and no verdict about any one of them: the read looked at
                   the set, and the quiet-window sentence below is about the whole server, which it never read. */
                if (!databases.IsAll && everCollected)
                {
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.StatusForDatabase(
                        "empty",
                        /* #12948: a range that was not watched to its end says so here too. */
                        (scope is not null
                            ? TrendPayloads.FileIoScopeEmptyMessage(resolved.DisplayName, scope, hours_back)
                            : FileIoChosenDatabasesEmptyMessage(resolved.DisplayName, hours_back))
                        + (emptyNotice.WatchSentence is { } scopedWatch ? " " + scopedWatch : string.Empty),
                        echo,
                        emptyNotice.AsHints()), cancellationToken, start);
                }

                /* #7167: as get_memory_trend: a cut window does not claim to be quiet, and an offline server answers unavailable. */
                var fileIoAnswer = everCollected
                    ? McpHelpers.StatusForDatabase(
                        "empty",
                        emptyNotice.QuietUnlessCut(
                            factual: $"No file I/O samples recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                            coveredClaim: ". This server HAS collected file I/O stats before, so this window is genuinely quiet rather than broken: widen hours_back, or read it as no measurable read or write activity on any file in this window."),
                        echo, emptyNotice.AsHints())
                    : McpHelpers.StatusForDatabase(
                        "unavailable",
                        $"No file I/O stats have EVER been recorded for {resolved.DisplayName}. This is not an empty window: the file_io_stats collector has stored nothing at all for this server. Check that collection is running and that the server is enabled; get_file_io_stats will be equally empty until it does.", echo, emptyNotice.AsHints());
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, fileIoAnswer, cancellationToken, start);
            }

            var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, TrendPayloads.LinesFor(series.Count), budget, out var bucketMinutes);
            if (bucketError != null) return bucketError;

            var points = await DarlingTrendReader.GetFileIoTrendAsync(
                postgres, resolved.ServerId, start, now, databases, TrendPayloads.ChartedFor(series.Count), bucketMinutes, cancellationToken);
            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, start, now, cancellationToken);

            /* #7010: the window-floor notice, appended to the shared payload (Lite builds it too). */
            var notice = await TrendNoticeAsync(postgres, "file_io_stats", resolved.ServerName, start, now, emptyAnswer: false, cancellationToken);
            return DarlingMcpWindowNotice.Attach(
                TrendPayloads.FileIoTrend(
                    resolved.DisplayName, hours_back, scope, series, points, bucketMinutes, bucket_minutes is not null,
                    budget.AutoFor(TrendPayloads.LinesFor(series.Count)), BaselineDiscontinuities.ToPayload(discontinuities), databaseEcho: echo),
                notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_file_io_trend", ex);
        }
    }

    /// <summary>
    /// The empty answer for a file I/O trend limited to two or more databases that saw no I/O in the window (#5244): about the
    /// set, not about any one name. The single-name sentence is <see cref="TrendPayloads.FileIoScopeEmptyMessage"/>.
    /// </summary>
    internal static string FileIoChosenDatabasesEmptyMessage(string serverName, int hoursBack) =>
        $"No read or write activity was recorded for {DatabaseFilter.ManyDatabasesDescription} on {serverName} {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. "
        + "Each name must match a collected database exactly (get_file_io_stats lists them); omit database_name for every database.";

    /// <summary>#11325: the sentence beside host_object on get_query_trend. Lite's twin says the same first two sentences and names the reads Lite has.</summary>
    internal static string HostObjectNote(string hostObjectName) =>
        $"This query_hash belongs to {hostObjectName}. "
        + "Dynamic SQL with per-value literals splits one statement across many hashes, so this trend shows only this hash's share. "
        + "get_top_queries_by_cpu with group_by 'host_object' ranks the host object's hashes together.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_trend"), Description("Gets a time-series of performance metrics for a specific query identified by its query_hash. Use this after identifying a problematic query from get_top_queries_by_cpu or get_query_store_top to see how it has changed over time. Points are time buckets (bucket, bucket_minutes, aggregate_note) sized to the window unless bucket_minutes names a width: each point sums the collections it holds across the query's plans and handles, collection_count says how many, and avg_cpu_ms and avg_elapsed_ms are weighted by executions. min_dop and max_dop are each plan's cached extremes across the plans that ran in the bucket (a bucket where nothing ran leaves both blank), plan_count says how many plans, and query_plan_hash is null when that is more than one or no hash was captured. Past the raw tier's four days the hourly rollup answers, in buckets of whole hours (bucket_minutes a multiple of 60): executions, CPU and elapsed are summed across handles, and the other fields are null, collection_count included. The answer is held to the 32,768-byte response budget: when points were left off the start (the oldest, so the newest are kept and the points stay oldest first), budget_truncated is true and budget_note says how many fit, which bucket_minutes reads the whole window, and the as_of that reads the points before the first one returned. When the query_hash belongs to a host object (a procedure or function) in the window, host_object names it, and host_object_note says dynamic SQL can split one statement across many hashes and that get_top_queries_by_cpu with group_by 'host_object' ranks them together; the keys are absent for an ad-hoc hash." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetQueryTrend(
        NpgsqlDataSource postgres,
        [Description("The query_hash value from get_top_queries_by_cpu or get_query_store_top.")] string query_hash,
        [Description("The database name the query belongs to.")] string database_name,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RollupTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        CancellationToken cancellationToken = default) =>
        GetQueryTrend(
            postgres, query_hash, database_name, server_name, hours_back, as_of, bucket_minutes,
            TrendBudget.Mcp(TrendBuckets.QueryTrendMcpAutoPoints, TrendBuckets.QueryTrendMaxPoints), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// get_query_trend under an explicit <paramref name="budget"/> and <paramref name="responseByteBudget"/> (#8812): the MCP tool passes the
    /// narrower auto target sized to the 32 KB budget, and answers cut to it carry <c>budget_truncated</c> and <c>budget_note</c>. The web
    /// mirror passes the shared 200-point target and no byte budget.
    /// </summary>
    internal static async Task<string> GetQueryTrend(
        NpgsqlDataSource postgres, string query_hash, string database_name, string? server_name, int hours_back, string? as_of,
        int? bucket_minutes, TrendBudget budget, int? responseByteBudget, CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_query_trend"), out var windowEnd);
        if (validation != null) return validation;

        /* #8063: the width is sized the way Lite's twin (#7907) and the duration siblings size theirs: the ladder's pick for the
           auto target when the caller leaves it, the caller's own width when it fits the read's cap, a refusal naming the
           width that fits when it does not. */
        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var now = windowEnd;
            var startUtc = now.AddHours(-hours_back);

            /* #3541 A2: the store's measured shape rides along so the tier decision degrades to what exists
               and to what has materialized (see DarlingTrendReader.ResolveTier) — the age-only #2353 rule
               answered 42P01 on a plain-PostgreSQL store for any window past four days, and read an empty
               rollup while raw still held the rows on a never-backfilled one. Cached per data source and
               shared with the composer, so this is not a probe per call. */
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
            var tierCoverage = coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);

            /* #8063: the tier is decided here, before the read, because the width depends on it: the hourly rollup's points
               are whole hours, so a width it cannot serve is refused rather than quietly answered at another, and an automatic
               width is never finer than the rollup's hour (TrendBuckets.OnHourlyTier), the rule the duration siblings apply.
               The read resolves the same tier from the same clock, so the two cannot disagree. */
            var tierClock = TierClock(as_of, now);
            if (DarlingTrendReader.ResolveTier(startUtc, tierClock, rollups.QueryGrainHourly, tierCoverage) == RetentionTier.Hourly)
            {
                var hourlyError = TrendBuckets.RequireWholeHours(bucket_minutes, RawRetentionDays);
                if (hourlyError != null) return hourlyError;

                bucketMinutes = TrendBuckets.OnHourlyTier(bucket_minutes, bucketMinutes);
            }

            var servedHourly = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, startUtc);
            var history = await DarlingTrendReader.GetQueryHistoryAsync(
                postgres, resolved.ServerId, database_name, query_hash, startUtc, now,
                nowUtc: tierClock,
                hourlyAvailable: rollups.QueryGrainHourly,
                coverage: tierCoverage,
                /* #3653 A6: the hourly FROM-clause item for THIS window (RollupCoverage.StitchedRelationSql) —
                   the legacy alone with no successor (byte-identical to "collect.<legacy> AS f", the SAME
                   text HourlyRelationFor plus the bare-name alias produced), or a stitch splicing in the
                   successor past its floor. The tier above is still decided over the legacy pair, the deeper
                   of the two. #10226: where the interval hourly alone serves the window and the io hourly reaches it, the name
                   is the io hourly (RollupCoverage.IoServedHourlyFor), the relation the sibling trend reads walk, and the
                   ceiling is that relation's own. */
                hourlyRelation: coverage.StitchedRelationSql(servedHourly, "f", startUtc, RollupCoverage.StitchTier.Hourly),
                bucketMinutes: bucketMinutes,
                /* #8801: the rollup's measured end. The hours from it to the window's end are summed from the raw rows. */
                hourlyCeilingUtc: coverage.HourlyEndCeiling(servedHourly, startUtc),
                cancellationToken: cancellationToken);
            var rows = history.Points;
            if (rows.Count == 0)
            {
                /* #2353: say what was READ, never what happened. This message used to assert "no history in the
                   last N hours" over a span the read never covered — for a query whose history had aged out of
                   the raw tier that is a false statement, not an incomplete one, and an agent acts on it by
                   concluding the query did not run. */
                var gatedQuery = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken);
                if (gatedQuery != null)
                {
                    return gatedQuery;
                }

                /* #7010: an empty answer over a window the store does not reach back to is not a true negative. Only the raw tier is probed:
                   the hourly rollup's own reach decides a window it served. */
                var emptyNotice = history.Source == "raw"
                    ? await TrendNoticeAsync(postgres, "query_stats", resolved.ServerName, now.AddHours(-hours_back), now, emptyAnswer: true, cancellationToken)
                    : McpWindowNotice.Unavailable;
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, McpHelpers.Status(
                        "empty",
                        $"No history found for query_hash '{query_hash}' in database '{database_name}' in the " +
                        $"{history.Source} tier {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. This means nothing was recorded " +
                        "for that query_hash in that window in the tier searched: confirm the hash and database " +
                        "with get_top_queries_by_cpu before concluding the query did not run.",
                        emptyNotice.AsHints()), cancellationToken, now.AddHours(-hours_back));
            }

            /* The hourly rollup keeps executions, CPU and elapsed and nothing else. Those columns arrive as
               NULL and the mapper floors them to 0, so they are emitted as null HERE rather than as zero: on an
               aggregate row a zero would read as "none observed", which is a measurement we did not make. */
            var aggregated = history.Source != "raw";

            var roundAverages = responseByteBudget is not null;
            var result = rows.Select(r => new
            {
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                execution_count = r.DeltaExecutions,
                cpu_ms = TrendPayloads.RoundRate(r.DeltaCpuUs / 1000.0, 2),
                elapsed_ms = TrendPayloads.RoundRate(r.DeltaElapsedUs / 1000.0, 2),
                avg_cpu_ms = AverageMs(r.DeltaExecutions > 0 ? r.DeltaCpuUs / 1000.0 / r.DeltaExecutions : 0, roundAverages),
                avg_elapsed_ms = AverageMs(r.DeltaExecutions > 0 ? r.DeltaElapsedUs / 1000.0 / r.DeltaExecutions : 0, roundAverages),
                logical_reads = aggregated ? (long?)null : r.DeltaLogicalReads,
                logical_writes = aggregated ? (long?)null : r.DeltaLogicalWrites,
                physical_reads = aggregated ? (long?)null : r.DeltaPhysicalReads,
                rows = aggregated ? (long?)null : r.DeltaRows,
                spills = aggregated ? (long?)null : r.DeltaSpills,
                min_dop = aggregated ? (int?)null : r.MinDop,
                max_dop = aggregated ? (int?)null : r.MaxDop,
                query_plan_hash = aggregated ? null : r.QueryPlanHash,
                plan_count = aggregated ? (int?)null : r.PlanCount,
                /* #8063: how many collections the bucket holds; the rollup does not count them, so null on the hourly tier. */
                collection_count = aggregated ? (int?)null : r.CollectionCount
            });
            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, startUtc, now, cancellationToken);

            var payload = JsonSerializer.SerializeToNode(new
            {
                server = resolved.DisplayName,
                database_name,
                query_hash,
                hours_back,
                /* #2353: what was actually served, alongside what was asked for. hours_back on its own was a
                   request echoed back as if it were a description of the data. */
                source = history.Source,
                effective_start = McpHelpers.FormatUtcInstant(history.EffectiveStartUtc),
                effective_hours_back = Math.Round((now - history.EffectiveStartUtc).TotalHours, 1),
                /* #3653 item 17: the WINDOW floor, under its own key. `truncated` on this surface is the page
                   cut (limit bit); this is the tier's reach falling short of the requested start, and the two
                   want opposite remedies — see the class remarks and McpHelpers.WindowTruncatedDescription. */
                window_truncated = history.Truncated,
                /* #7416 item 21: true only when the requested start is older than the tier that answered keeps. */
                start_older_than_tier = history.StartOlderThanTier,
                tier_keeps_days = history.TierKeepsDays,
                /* #3897, #8063: the grain as a word and the width in minutes beside it, as every bucketed trend publishes them;
                   the raw tier's points are buckets of the resolved width, the hourly tier's whole hours. Lite's twin writes
                   the same keys through WriteDisclosure. */
                bucket = TrendBuckets.Word(bucketMinutes),
                bucket_minutes = bucketMinutes,
                aggregate_note = aggregated
                    ? QueryTrendHourlyNote(bucketMinutes, bucket_minutes is not null)
                    : TrendBuckets.QueryTrendNote(bucketMinutes, bucket_minutes is not null, budget.AutoPoints),
                data_points = rows.Count,
                trend = result,
                discontinuities = BaselineDiscontinuities.ToPayload(discontinuities)
            }, McpHelpers.JsonOptions)!.AsObject();

            /* #11325: a hash that dynamic SQL splits across many hashes shows only its own small share here. When it belongs to a host
               object the group_by=host_object rollup joins, say so and where to read the whole. The read is the rollup's own
               (DarlingTrendReader.HostObjectSql) over the same window, an index read with no try/catch: an error there is an
               error, not an answer without the keys. A hash with no host object, or a window raw no longer holds, adds nothing. */
            var hostObject = await DarlingTrendReader.GetHostObjectAsync(postgres, resolved.ServerId, database_name, query_hash, startUtc, now, cancellationToken);
            if (hostObject is not null)
            {
                payload["host_object"] = hostObject;
                payload["host_object_note"] = HostObjectNote(hostObject);
            }

            /* #8812: an answer over the response budget keeps the NEWEST points that fit it, still oldest first, and says so
               (budget_truncated, budget_note, with the first point returned, the bucket width that fits the window and the as_of that
               reads the points before it). window_truncated stays the tier's reach. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArray(
                    payload, "trend", "newest points kept, oldest first", "points",
                    kept => TrendBuckets.BudgetCutRemedy(hours_back, kept, aggregated ? 60 : 1, rows[rows.Count - kept].CollectionTime), byteBudget,
                    "budget_truncated", "budget_note", (node, kept) => node["data_points"] = kept, keepNewest: true)
                : payload.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_duration_trend"), Description("Gets elapsed_ms_per_second and executions_per_second across ALL queries, points ending at as_of. Not CPU. One query_hash: get_query_trend. A collection whose interval was unknowable is excluded, not counted as 0: unrated_collections counts it, and a point left with nothing else carries null rates (unrated_points), never zero. No points: unavailable means query_stats was never collected here; empty means it was (the message says quiet window or rollup coverage gap). window_truncated is the store's retention floor, not a page cut: effective_start says where the answer begins. <<GUIDE>> Gets a time-series of average query duration over time. hours_back reaches 2160 (90 days), served from the hourly rollup past the raw tier's four days. The hours the rollup has not built yet come from the raw rows (newest_hours_read false: they can be missing). Useful for spotting overall performance degradation or improvement trends across all queries. Points are time buckets (bucket, aggregate_note); rates are over each collection's STORED sample interval, and a collection whose interval was unknowable - a restart or counter reset, or the window's first collection when none was stored - is left out rather than counted as 0 (unrated_collections counts them; a point with nothing else carries null rates, unrated_points). The hourly rollup route divides by the bucket width and has no unrated point. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit, the time of the first point returned, and the bucket_minutes that fits the window or an earlier as_of; the bucket is never widened on its own." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetQueryDurationTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RollupTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetQueryDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, DatabaseFilter.One(database_name), TrendBudget.Mcp(TrendBuckets.DurationMaxPoints), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>get_query_duration_trend under an explicit <paramref name="budget"/> (#3897): the MCP tool passes
    /// its own, the web viewer's <c>/api/read</c> mirror <see cref="TrendBudget.Chart"/>.</summary>
    internal static Task<string> GetQueryDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default) =>
        GetQueryDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, DatabaseFilter.All, budget, cancellationToken);

    /// <summary>
    /// get_query_duration_trend over a SET of databases (#5244). The predicate is on both tiers the route reads (raw <c>query_stats</c>
    /// and the hourly rollup). An empty answer says which databases it looked at.
    /// </summary>
    internal static Task<string> GetQueryDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, DatabaseFilter databases,
        TrendBudget budget, CancellationToken cancellationToken = default) =>
        GetQueryDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, databases, budget, null, cancellationToken);

    /// <summary>
    /// #11243: The form above under an explicit <paramref name="responseByteBudget"/>. The MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>
    /// and keeps the newest points that fit it. The web viewer's <c>/api/read</c> mirror passes null and keeps every point its chart draws.
    /// </summary>
    internal static async Task<string> GetQueryDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, DatabaseFilter databases,
        TrendBudget budget, int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: a bucketed trend that routes through the hourly rollup opts in to the 90-day reach WebReadReach declares; every other read keeps 168. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_query_duration_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var now = windowEnd;
            var startUtc = now.AddHours(-hours_back);

            /*
                #3541 A2: route by the tier that can actually serve the window. This read went to raw
                query_stats only, whose rows a TimescaleDB store drops at four days, while hours_back
                accepts 168 — so a 7-day request came back as 4 days under a label saying 7, and when
                nothing survived the empty branch called the window "genuinely quiet" and advised widening
                it, which cannot help with rows that were dropped. Same ladder as get_query_trend
                (DarlingTrendReader.ResolveTier), measured by the reader against the WALL CLOCK because
                retention drops by age, never by where a point sits inside the requested window — the
                as_of anchor decides the window, not how old its rows are.
            */
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
            var route = DarlingTrendReader.ResolveQueryDurationTrendRoute(startUtc, rollups, coverage, nowUtc: TierClock(as_of, now), windowEndUtc: now);

            /* #3897: the hourly rollup's points are whole hours, so a width it cannot serve is refused rather than
               quietly answered at another, and an automatic width is never finer than the rollup's hour. */
            if (route.Tier == RetentionTier.Hourly)
            {
                var hourlyError = TrendBuckets.RequireWholeHours(bucket_minutes, RawRetentionDays);
                if (hourlyError != null) return hourlyError;

                bucketMinutes = TrendBuckets.OnHourlyTier(bucket_minutes, bucketMinutes);
            }

            var result = await DarlingTrendReader.GetQueryDurationTrendAsync(postgres, resolved.ServerId, startUtc, now, route, bucketMinutes, databases, cancellationToken);

            if (result.Points.Count == 0)
            {
                var gated = McpHelpers.WithDatabase(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", cancellationToken), databases.Describe());
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named skip: that is the answer, asked before the window notice and the healthy-empty
                   message. Lite's twin does the same. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken) is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, databases.Describe())!;
                }

                /* The raw probe reads the BASE query_stats table because the raw trend does — v_query_stats
                   is the payload-resolving view on a V38+ store, and probing a different relation from the
                   one the read walks is how an existence probe ends up reporting the wrong branch. On the
                   hourly route the rollup is probed too, because a server whose raw rows have all aged out
                   is not a server nothing was ever stored for. */
                return await EmptyRoutedTrendAsync(
                    DarlingTrendReader.HasAnyQueryStatAsync(postgres, resolved.ServerId, cancellationToken),
                    postgres, resolved.ServerId, resolved.DisplayName, resolved.ServerName, hours_back, startUtc, now, route, "query", "query_stats",
                    "Check that collection is running and that the server is enabled; get_top_queries_by_cpu will be equally empty until it does.",
                    new BucketChoice(bucketMinutes, bucket_minutes is not null, budget.AutoPoints), databases, cancellationToken);
            }

            /* The two siblings below serialize through the SAME helper, so the three Performance-Trends
               reads cannot advertise three different field sets for one shape. */
            var trendReply = SerializeTrend(resolved.DisplayName, hours_back, result.Points,
                DescribeRoute(result, now, new BucketChoice(bucketMinutes, bucket_minutes is not null, budget.AutoPoints)),
                await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, startUtc, now, cancellationToken), databases);

            return CapDurationTrend(trendReply, result.Points, hours_back, route.Tier == RetentionTier.Hourly ? 60 : 1, responseByteBudget);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_duration_trend", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_procedure_duration_trend"), Description("Gets a time-series of stored-procedure elapsed_ms_per_second and executions_per_second, summed across every procedure and charged to the whole call rather than smeared across its statements the way query_stats attributes work. Points end at as_of. unrated_points, unrated_collections, the empty/unavailable split and window_truncated (a retention floor, not a page cut) all follow get_query_duration_trend exactly. <<GUIDE>> Gets a time-series of stored-procedure elapsed time per second and executions per second over time, summed across every procedure. hours_back reaches 2160 (90 days), served from the hourly rollup past the raw tier's four days. The hours the rollup has not built yet come from the raw rows (newest_hours_read false: they can be missing). The sibling of get_query_duration_trend, and NOT a duplicate of it: query_stats attributes a procedure's work to the individual statements inside it, so a procedure that got slower is smeared across however many statements it runs. This charges the whole call to the procedure. Read the two together to tell an ad-hoc SQL regression from a procedure regression. Points, rates and unrated collections (unrated_points, unrated_collections) follow get_query_duration_trend exactly. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit, the time of the first point returned, and the bucket_minutes that fits the window or an earlier as_of; the bucket is never widened on its own." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetProcedureDurationTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RollupTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null,
        [Description("One procedure, by the full_name get_top_procedures_by_cpu returns (e.g. dbo.usp_ProcessOrder). Case-sensitive. Needs database_name. Adds avg_cpu_ms per point. Omit for all procedures.")] string? procedure_name = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetProcedureDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, DatabaseFilter.One(database_name), TrendBudget.Mcp(TrendBuckets.DurationMaxPoints), procedure_name, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>get_procedure_duration_trend under an explicit <paramref name="budget"/> (#3897) — the query
    /// trend's twin, over the procedure pair.</summary>
    internal static Task<string> GetProcedureDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, TrendBudget budget,
        CancellationToken cancellationToken = default) =>
        GetProcedureDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, DatabaseFilter.All, budget, cancellationToken);

    /// <summary>get_procedure_duration_trend over a SET of databases (#5244): the query trend's twin, over the procedure pair.</summary>
    internal static Task<string> GetProcedureDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, DatabaseFilter databases,
        TrendBudget budget, CancellationToken cancellationToken = default) =>
        GetProcedureDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, databases, budget, null, cancellationToken);

    /// <summary>
    /// get_procedure_duration_trend for ONE procedure (#6303): <paramref name="procedureName"/> is the schema-qualified name the Top
    /// Procedures grid shows (<c>full_name</c>), read inside the chosen database. With a name the payload also echoes <c>procedure_name</c>.
    /// A name without exactly one database is refused, because two databases can each hold such a procedure and the series would sum them.
    /// </summary>
    internal static Task<string> GetProcedureDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, DatabaseFilter databases,
        TrendBudget budget, string? procedureName, CancellationToken cancellationToken = default) =>
        GetProcedureDurationTrend(postgres, server_name, hours_back, as_of, bucket_minutes, databases, budget, procedureName, null, cancellationToken);

    /// <summary>
    /// #11243: The form above under an explicit <paramref name="responseByteBudget"/>. The MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/>
    /// and keeps the newest points that fit it. The web viewer's <c>/api/read</c> mirror passes null and keeps every point its chart draws.
    /// </summary>
    internal static async Task<string> GetProcedureDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, int? bucket_minutes, DatabaseFilter databases,
        TrendBudget budget, string? procedureName, int? responseByteBudget, CancellationToken cancellationToken)
    {
        procedureName = string.IsNullOrWhiteSpace(procedureName) ? null : procedureName;
        if (procedureName is not null && databases.Names.Count != 1)
        {
            return McpHelpers.Refusal("procedure_name", "procedure_name needs database_name set to exactly one database: the same procedure name can exist in several, and the series would add them together.");
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: a bucketed trend that routes through the hourly rollup opts in to the 90-day reach WebReadReach declares; every other read keeps 168. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_procedure_duration_trend"), out var windowEnd);
        if (validation != null) return validation;

        var bucketError = TrendBuckets.Resolve(hours_back, bucket_minutes, 1, budget, out var bucketMinutes);
        if (bucketError != null) return bucketError;

        try
        {
            var now = windowEnd;
            var startUtc = now.AddHours(-hours_back);

            /* #3541 A2 — the same routing as get_query_duration_trend, over the procedure pair, and #3897 the same
               width rule on the hourly tier. */
            var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
            var route = DarlingTrendReader.ResolveProcedureDurationTrendRoute(startUtc, rollups, coverage, nowUtc: TierClock(as_of, now), windowEndUtc: now);
            if (route.Tier == RetentionTier.Hourly)
            {
                var hourlyError = TrendBuckets.RequireWholeHours(bucket_minutes, RawRetentionDays);
                if (hourlyError != null) return hourlyError;

                bucketMinutes = TrendBuckets.OnHourlyTier(bucket_minutes, bucketMinutes);
            }

            var result = procedureName is null
                ? await DarlingTrendReader.GetProcedureDurationTrendAsync(postgres, resolved.ServerId, startUtc, now, route, bucketMinutes, databases, cancellationToken)
                : await DarlingTrendReader.GetProcedureDurationTrendAsync(postgres, resolved.ServerId, startUtc, now, route, bucketMinutes, databases, procedureName, cancellationToken);

            if (result.Points.Count == 0)
            {
                var gated = McpHelpers.WithDatabase(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", cancellationToken), databases.Describe());
                if (gated != null)
                {
                    return WithProcedureEcho(gated, procedureName);
                }

                /* #10212: the collector's newest run recorded a named skip: that is the answer, asked before the window notice and the healthy-empty
                   message. Lite's twin does the same. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "procedure_stats", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken) is { } precondition)
                {
                    return WithProcedureEcho(McpHelpers.WithDatabase(precondition, databases.Describe())!, procedureName);
                }

                return WithProcedureEcho(await EmptyRoutedTrendAsync(
                    DarlingTrendReader.HasAnyProcedureStatAsync(postgres, resolved.ServerId, cancellationToken),
                    postgres, resolved.ServerId, resolved.DisplayName, resolved.ServerName, hours_back, startUtc, now, route, "stored-procedure", "procedure_stats",
                    "Check that collection is running and that the server is enabled. A server that genuinely runs no stored procedures also lands here, and that is a real answer rather than a fault.",
                    new BucketChoice(bucketMinutes, bucket_minutes is not null, budget.AutoPoints), databases, cancellationToken), procedureName);
            }

            var floorMinutes = route.Tier == RetentionTier.Hourly ? 60 : 1;
            var routeDisclosure = DescribeRoute(result, now, new BucketChoice(bucketMinutes, bucket_minutes is not null, budget.AutoPoints));
            var discontinuities = await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, startUtc, now, cancellationToken);
            if (procedureName is null)
            {
                return CapDurationTrend(
                    SerializeTrend(resolved.DisplayName, hours_back, result.Points, routeDisclosure, discontinuities, databases),
                    result.Points, hours_back, floorMinutes, responseByteBudget);
            }

            /* #6303: one procedure also carries avg_cpu_ms per point (the Viewer's procedure history draws it); the all-procedures
               payload is unchanged. #11545: the average rides on the typed point, matched by the bucket's instant before the reply is
               written, so no printed time form can part a point from its average. The budget cut comes last (#11243), so avg_cpu_ms
               and the procedure_name echo count against it. */
            var points = WithAvgCpu(result.Points, await DarlingTrendReader.GetProcedureAvgCpuAsync(
                postgres, resolved.ServerId, startUtc, now, route, bucketMinutes, databases, procedureName, cancellationToken));
            return CapDurationTrend(
                WithProcedureEcho(
                    SerializeTrend(resolved.DisplayName, hours_back, points, routeDisclosure, discontinuities, databases, withAvgCpu: true, roundAverages: responseByteBudget is not null), procedureName),
                points, hours_back, floorMinutes, responseByteBudget);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_procedure_duration_trend", ex);
        }
    }

    /// <summary>
    /// #11243: holds a duration trend's answer to <paramref name="responseByteBudget"/> (the MCP tool passes 32,768, the web mirror null).
    /// The NEWEST whole points that fit are kept, oldest first, and the reply says so (budget_truncated, budget_note with the first point
    /// returned, the bucket width that fits and the as_of that reads the points before it), as get_query_trend does. The bucket is never widened.
    /// </summary>
    private static string CapDurationTrend(
        string reply, List<DarlingTrendReader.QueryDurationTrendPoint> points, int hoursBack, int floorMinutes, int? responseByteBudget) =>
        responseByteBudget is int byteBudget
            ? McpResponseBudget.CapArrayInReply(
                reply, "trend", "newest points kept, oldest first", "points",
                kept => TrendBuckets.BudgetCutRemedy(hoursBack, kept, floorMinutes, points[points.Count - kept].CollectionTime),
                "budget_truncated", "budget_note", byteBudget, keepNewest: true)
            : reply;

    /// <summary>#6303, #11545: sets <see cref="DarlingTrendReader.QueryDurationTrendPoint.AvgCpuMs"/> (the bucket's worker time over its executions)
    /// on each point of a one-procedure trend, by the point's instant (<c>CollectionTime</c>, the bucket start), never by the text a time prints as.
    /// A point whose bucket executed nothing is not in <paramref name="avgCpuMsByBucket"/> and keeps null, never 0.</summary>
    internal static List<DarlingTrendReader.QueryDurationTrendPoint> WithAvgCpu(
        List<DarlingTrendReader.QueryDurationTrendPoint> points, IReadOnlyDictionary<DateTime, double> avgCpuMsByBucket) =>
        points.Select(p => avgCpuMsByBucket.TryGetValue(p.CollectionTime, out var avg) ? p with { AvgCpuMs = avg } : p).ToList();

    /// <summary>#6303: a one-procedure trend point's <c>avg_cpu_ms</c>, written after the point's own keys
    /// (<see cref="AverageMs"/>, #9103). Null when the bucket executed nothing.</summary>
    internal static JsonObject WithAvgCpuMs(object point, double? avgCpuMs, bool round = true)
    {
        var node = JsonSerializer.SerializeToNode(point, McpHelpers.JsonOptions)!.AsObject();
        node["avg_cpu_ms"] = avgCpuMs is double avg ? AverageMs(avg, round) : null;
        return node;
    }

    /// <summary>An average in milliseconds, at two places for MCP and at two digits below 0.1. The web draws the full value, so a query of a few microseconds is not 0 (#13646).</summary>
    private static double AverageMs(double averageMs, bool round) => round ? TrendPayloads.RoundRate(averageMs, 2) : averageMs;

    /// <summary>#6303: puts <c>procedure_name</c> beside <c>database_name</c> in a procedure trend's answer, data or empty, so a reader sees
    /// which procedure it was limited to. No name leaves the payload byte-for-byte as it was.</summary>
    private static string WithProcedureEcho(string json, string? procedureName)
    {
        if (procedureName is null || System.Text.Json.Nodes.JsonNode.Parse(json) is not System.Text.Json.Nodes.JsonObject payload)
        {
            return json;
        }

        payload.Insert(payload.ContainsKey("database_name") ? payload.IndexOf("database_name") + 1 : payload.Count, "procedure_name", procedureName);
        return payload.ToJsonString(McpHelpers.JsonOptions);
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_duration_trend"), Description("Gets a time-series of Query Store duration and executions per second, summed across every query, each interval counted once, at the hour it ran. not_collected: engine cannot run Query Store. unavailable: never sampled here. empty: quiet on Lite always; on Darling, empty can also be a rollup coverage gap (window predates the corrected rollup, run --backfill-rollups). Only a point that stored no interval end and has no earlier point to rate against has null rates, never 0 (unrated_points, unrated_note says why). window_truncated marks the retention floor, not a page cut. <<GUIDE>> Gets a time-series of Query Store duration per second and executions per second over time, summed across every query. hours_back reaches 2160 (90 days). source names what answered: interval totals (every point is one interval, counted once) where the store holds them for the whole window, else raw or rollup+raw, where a point before routing.raw_from is an hour of the hourly rollup and an interval collected in two hours counts in both. Where get_query_duration_trend reads the plan cache and loses everything an eviction or a restart takes with it, this reads Query Store, which persists per interval - so it is the series that survives a failover and the one to reach for when a regression is older than the cache. An interval that overlaps the start of the window is returned whole, so the first point's time can be before the window and its execution_count includes work from before it. A rollup point (an hourly bucket the corrected rollup has materialized) is rated over its bucket width, so every rollup point is rated, the window's first bucket included; a raw point (a Query Store interval placed at its start, or a legacy row at its collection time) is rated over its own stored interval, its end minus its start. Each point carries interval_end, that end (the latest end when databases sharing the start have different interval lengths, null when it stored none; a rollup point leaves interval_end and peak_elapsed_ms_per_second out). A raw point with no stored end (a row collected before the end was recorded, and every legacy row) falls back to the gap since the PREVIOUS point, so only such a point, when it is first in the window and has no previous one to difference against, carries null rates: unknowable, never reported as 0 (unrated_points counts them, unrated_note says why). The newest raw point is usually a Query Store interval not collected to its end: it is still open, or it has ended and no successful Query Store collection has read it since. Each database is rated over its own time and the point is the sum of those rates: a database not read to the end over the time its totals cover (up to the latest of its newest stored row, the last collection that read its running interval, and 30 minutes before its last successful read, or, when it ended in a range the collector skipped and has not filled in yet, up to the later of its newest stored row and 30 minutes before the last successful read ahead of that range), any other over its whole interval. Such a point carries partial: true and covered_seconds, the shortest covered time of its databases; an interval read after its end carries neither, unless it holds a part of a range the collector skipped and has not filled in yet, for any database this call reads, also one with no work in the point: then it is partial with its whole length covered, because work that last ran in that range can be missing from the total. A point with a database that covers under 60 seconds has null rates and counts in unrated_points. The reply is held to the 32,768-byte response budget: when the points do not fit, the NEWEST whole points are kept, oldest first, and budget_truncated is true with a budget_note saying how many of how many points fit and the time of the first point returned (set as_of to that time to read the points before it); the bucket is never widened." + McpHelpers.UtcStampsDescription + McpHelpers.WindowTruncatedDescription + BaselineDiscontinuities.DescriptionSentence)]
    public static Task<string> GetQueryStoreDurationTrend(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24.")] [HoursBackLimit(WebReadReach.RollupTrendHours)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreDurationTrend(postgres, server_name, hours_back, as_of, DatabaseFilter.One(database_name), McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// get_query_store_duration_trend over a SET of databases (#5244). The predicate is on the rollup arm and both raw arms (or both
    /// raw-only arms), so an empty answer names the databases. #11223: this form keeps every point, as the web mirror reads it.
    /// </summary>
    internal static Task<string> GetQueryStoreDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases,
        CancellationToken cancellationToken = default) =>
        GetQueryStoreDurationTrend(postgres, server_name, hours_back, as_of, databases, null, cancellationToken);

    /// <summary>
    /// #11223: The form above under an explicit
    /// <paramref name="responseByteBudget"/>. The MCP tool passes <see cref="McpResponseBudget.DefaultBytes"/> and keeps the newest points that fit it.
    /// </summary>
    internal static async Task<string> GetQueryStoreDurationTrend(
        NpgsqlDataSource postgres, string? server_name, int hours_back, string? as_of, DatabaseFilter databases,
        int? responseByteBudget, CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: a bucketed trend that routes through the hourly rollup opts in to the 90-day reach WebReadReach declares; every other read keeps 168. */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, WebReadReach.MaxHoursFor("get_query_store_duration_trend"), out var windowEnd);
        if (validation != null) return validation;

        try
        {
            var now = windowEnd;
            var startUtc = now.AddHours(-hours_back);

            /*
                #2736: route through the corrected rollup where the store has one. The raw read ranks the
                whole Query Store slab per call, which exceeds the mcp role's statement_timeout at ANY
                window width on a large store — so the materialized window portion is served from
                query_store_stats_corrected_hourly and only the unmaterialized tail is ranked raw. The
                payload discloses the routing (grain and boundary) rather than presenting the two regions
                as one estimator. The same route is what keeps this sibling honest about DEPTH (#3541 A2):
                raw query_store_stats is dropped at four days only once its rollups cover it (the #1680
                arming gate), so wherever raw is short the rollup is the tier holding the history, and a
                raw-only route means raw is complete.

                #4611: the bounds come from the coverage this call already caches (ComposeStoreAvailability),
                not a fresh min/max(bucket) read — the probe below only runs when that coverage carries no
                ceiling for this view.
            */
            /* #13117: the hourly interval totals count each interval once, so they answer first. The range is then whole: no seam and no unserved head. */
            var exact = await DarlingTrendReader.TryGetQueryStoreIntervalTotalsTrendAsync(postgres, resolved.ServerId, startUtc, now, databases, cancellationToken);
            var route = QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly;
            /* An empty range asks the rollup too: it can be the only place that still holds the server's history (#13018). */
            if (exact is null || exact.Count == 0)
            {
                var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
                route = await QueryStoreTrendRouting.ResolveAsync(coverage, postgres, cancellationToken);
            }

            var usesRollup = exact is null && route.UseRollup;
            var points = exact ?? await DarlingTrendReader.GetQueryStoreDurationTrendAsync(
                postgres, resolved.ServerId, startUtc, now, route, databases, cancellationToken);
            /* #10320: a window reaching below the floor of a rollup the service is refilling from raw says so instead of naming the verb. */
            var rebuilding = usesRollup && QueryStoreTrendRouting.UnservedBefore(route, startUtc) is not null
                && await TimescaleSupport.RebuiltRollupRefillPendingAsync(postgres, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, cancellationToken);
            var disclosure = exact is null
                ? DescribeQueryStoreRoute(route, points, startUtc, now, rebuilding)
                : DescribeIntervalTotals(startUtc, now);

            if (points.Count == 0)
            {
                /* #7010: an empty answer judged its coverage from the rollup's floor, or from nothing on the raw route, so a window before the
                   data read covered. The shared probe answers for the raw route (the rollup's own floor decides a window it served). */
                if (!route.UseRollup && exact is null)
                {
                    disclosure = await WithStoreCoverageAsync(disclosure, postgres, resolved.ServerName, "query_store_stats", startUtc, now, cancellationToken);
                }

                /*
                    The one empty answer here that is NOT about the collector: Query Store can be off on
                    every database on the instance. A server with no Query Store data is not a server with
                    no slow queries, so the message names that cause first.
                */
                var gated = McpHelpers.WithDatabase(await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", cancellationToken), databases.Describe());
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named skip: that is the answer, asked before the window messages below.
                   Lite's twin does the same. */
                if (await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "query_store", (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken) is { } precondition)
                {
                    return McpHelpers.WithDatabase(precondition, databases.Describe())!;
                }

                /*
                    A window that ends before the rollup has materialized anything is a coverage gap, not a
                    quiet server: the work may well be in raw rows this read deliberately no longer ranks
                    (that rank IS the #2736 timeout), or in history only a backfill can materialize. Saying
                    "widen hours_back" here would send the caller in the wrong direction.
                */
                if (usesRollup && route.RollupFloorUtc is DateTime floor && now <= floor)
                {
                    /* #10320: while the service refills the rollup from raw, the remedy is the refill's note, the same one the routing block carries. */
                    var remedy = rebuilding
                        ? TimescaleSupport.RebuiltRollupRefillNote(floor)
                        : "To fill it in, an operator runs " + OperatorVerbForm.CommandHere("--backfill-rollups") + ".";
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyStatus(
                        "unavailable",
                        $"The requested window ends before {floor:o}, the oldest hour the corrected Query Store rollup has materialized, so the whole window is UNSERVED rather than quiet. " + remedy,
                        disclosure, databases), cancellationToken, startUtc);
                }

                /* #13018: the hourly rollup outlives the raw rows, so a server found only there has history. The rollup route proves the view exists. */
                var everSampled = await DarlingTrendReader.HasAnyQueryStoreHistoryAsync(postgres, resolved.ServerId, cancellationToken)
                    || (route.UseRollup && await DarlingTrendReader.HasAnySampleAsync(
                        postgres, $"SELECT 1 FROM {TimescaleSupport.QueryStoreStatsCorrectedHourlyView} WHERE server_id = $1 LIMIT 1", resolved.ServerId, cancellationToken));
                if (!everSampled)
                {
                    /* #6181: a server just added stores nothing until its first Query Store interval closes. When the
                       product's own latest evidence says Query Store is on and the collector's last run succeeded, say
                       that rather than "may be OFF". Unknown or off state keeps the text below. */
                    var firstInterval = await DarlingRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, databases, cancellationToken);
                    if (firstInterval != null)
                    {
                        return await DarlingServerOfflineNote.OrAddedAfterRangeAsync(
                            postgres, resolved.ServerId, startUtc, now, EmptyStatus("unavailable", firstInterval, disclosure, databases), cancellationToken);
                    }

                    /* #10212: query_store can finish a run with nothing to store, so a newest run that succeeded and no sample ever stored is a true
                       negative: empty, as get_query_store_top answers it. Lite's twin. */
                    var healthyEmpty = await DarlingRuntimePrecondition.HealthyEmptyAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "query_store", "Query Store intervals", (startUtc, now), cancellationToken);
                    if (healthyEmpty != null)
                    {
                        return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now,
                            EmptyStatus("empty", healthyEmpty.Message, disclosure, databases, healthyEmpty.WindowState), cancellationToken, startUtc);
                    }

                    return await DarlingServerOfflineNote.OrAddedAfterRangeAsync(postgres, resolved.ServerId, startUtc, now, EmptyStatus(
                        "unavailable",
                        NeverSampledMessage(resolved.DisplayName, "Query Store",
                            "Query Store may be OFF on this server's databases, that, not an absence of slow queries, is the usual cause. Check QUERY_STORE = ON per database, then that collection is running for this server."),
                        disclosure, databases), cancellationToken);
                }

                /*
                    Sampled, nothing in the window — but a window whose HEAD sits below the rollup's floor is
                    only quiet in the part the rollup has reached. The unserved head is named so "widen" is
                    read for what it can do (find the most recent samples) and not for what it cannot (reach
                    history nothing has materialized).
                */
                if (usesRollup && route.RollupFloorUtc is DateTime head && head > startUtc)
                {
                    var servedWatch = await DarlingMcpWindowNotice.JudgeQueryStoreAsync(postgres, resolved.ServerId, head, now, heldElsewhere: true, cancellationToken);
                    return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyStatus(
                        "empty",
                        $"No Query Store samples were recorded for {ScopedServer(resolved.DisplayName, databases)} between {head:o} (the oldest hour the corrected rollup has materialized), and the end of the window. {QuietStretch(servedWatch)}; the part of the window before {head:o} is unserved rather than quiet (the rollup has not materialized it and this read no longer ranks the raw slab for it): run --backfill-rollups to materialize it. Widening hours_back finds newer samples only; it cannot reach the unserved head.",
                        WithWatch(disclosure, servedWatch), databases, WatchedState(servedWatch)), cancellationToken, startUtc);
                }

                var watch = await DarlingMcpWindowNotice.JudgeQueryStoreAsync(postgres, resolved.ServerId, startUtc, now, heldElsewhere: exact is not null || route is { UseRollup: true, RollupFloorUtc: not null }, cancellationToken);
                /* #13018: a range nobody watched, or whose rows are gone, says where this server's history is. The rollup's floor is the store's, not this server's.
                   The history is asked of the whole server, so the sentence names no database. */
                var quiet = watch.Kind is WatchKind.NotWatched or WatchKind.NotHeld or WatchKind.EveryRunFailed
                    && await RetentionCause.OutsideHistoryAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, startUtc, now, tierFloor: null, fromRaw: exact is null && !route.UseRollup, watch, cancellationToken) is { } outside
                        ? outside
                        : QuietWindowMessage(ScopedServer(resolved.DisplayName, databases), hours_back, "Query Store", watch);
                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, now, EmptyStatus("empty", quiet, WithWatch(disclosure, watch), databases, WatchedState(watch)), cancellationToken, startUtc);
            }

            var trendReply = SerializeTrend(resolved.DisplayName, hours_back, points, disclosure,
                await DarlingTrendReader.GetBaselineDiscontinuitiesAsync(postgres, resolved.ServerId, startUtc, now, cancellationToken), databases, queryStoreIntervals: true,
                rollupBeforeUtc: usesRollup ? route.RawStartUtc : null, withPartialNote: responseByteBudget is null);

            /* #11223: a week of hourly points ran past the 32,768-byte response budget with no word of it. The MCP tool keeps the NEWEST points that
               fit, whole points only, and says so (budget_truncated, budget_note with how many of how many fit and the first point returned),
               as get_query_trend does. The bucket is not widened: this read takes no bucket_minutes. The web mirror passes no budget and keeps
               every point its chart draws. */
            return responseByteBudget is int byteBudget
                ? McpResponseBudget.CapArrayInReply(
                    trendReply, "trend", "newest points kept, oldest first", "points",
                    kept => TrendBuckets.BudgetCutRemedyWithoutBucket(points[points.Count - kept].CollectionTime),
                    "budget_truncated", "budget_note", byteBudget, keepNewest: true)
                : trendReply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_duration_trend", ex);
        }
    }

    /// <summary>
    /// What a tiered trend says about itself (#2353, #3541): <c>source</c>, <c>effective_start</c>,
    /// <c>effective_hours_back</c>, <c>window_truncated</c> (#3653), <c>bucket</c> and <c>aggregate_note</c> (null on raw).
    /// <c>Routing</c> is the Query Store rollup detail (#2736).
    /// </summary>
    internal sealed record TrendDisclosure(
        string Source, DateTime EffectiveStartUtc, DateTime WindowEndUtc, bool Truncated, string Bucket,
        string? AggregateNote, Dictionary<string, object>? Routing = null, int? BucketMinutes = null,
        bool StartOlderThanTier = false, int? TierKeepsDays = null, bool? NewestHoursRead = null)
    {
        /// <summary>The disclosure keys in the order they are written, so the data envelope and the empty
        /// envelope carry the same block in the same shape.</summary>
        public void WriteTo(Dictionary<string, object?> envelope)
        {
            envelope["source"] = Source;
            /* Written in the store's own frame (naive UTC, Kind=Unspecified) so it prints exactly like the
               points' `time` beside it. The requested start arrives Kind=Utc from ValidateWindow and would
               otherwise carry a trailing Z the points do not, which reads as two frames in one payload. */
            envelope["effective_start"] = McpHelpers.FormatEffectiveStart(EffectiveStartUtc);
            envelope["effective_hours_back"] = Math.Round((WindowEndUtc - EffectiveStartUtc).TotalHours, 1);
            /* The window floor under its own key (#3653 item 17). This was `truncated` until #3653, the same
               spelling every paged tool uses for its limit biting, and a client that had learned that meaning
               here read "raise the limit" off a fact no limit changes. Lite's WriteDisclosure writes the same
               key at the same position; McpPayloadContractCensusTests fails a bare `truncated` beside
               `effective_hours_back` on either SKU. The C# member stays `Truncated` — the wire key renamed. */
            envelope["window_truncated"] = Truncated;
            /* #7416 item 21: the one reason a late head can be named. True only when the requested start is older than the
               tier that answered keeps (tier_keeps_days); a late first point alone proves nothing aged out. Lite's
               WriteDisclosure writes the same two keys at the same position. */
            envelope["start_older_than_tier"] = StartOlderThanTier;
            envelope["tier_keeps_days"] = TierKeepsDays;
            envelope["bucket"] = Bucket;
            /* #3897: the width in minutes beside its word, null on a series that is not time-bucketed (the Query
               Store trend's per-interval points). Lite's WriteDisclosure writes it at the same position. */
            envelope["bucket_minutes"] = BucketMinutes;
            envelope["aggregate_note"] = AggregateNote;
            /* #13401: only an hourly answer owes it. False: the rollup's end is unknown, so the newest hours can be missing. */
            if (NewestHoursRead is bool newestHoursRead)
            {
                envelope["newest_hours_read"] = newestHoursRead;
            }

            if (Routing is not null)
            {
                envelope["routing"] = Routing;
            }
        }
    }

    /// <summary>
    /// The shared window-floor notice (#7010) for a trend read over a raw collector table, probed on the table's collector runs and rows
    /// (<see cref="DarlingMcpWindowNotice.ReadAsync"/>), on a data answer and on an empty one (<paramref name="emptyAnswer"/>).
    /// A failed probe leaves the answer as it was.
    /// </summary>
    private static Task<McpWindowNotice> TrendNoticeAsync(
        NpgsqlDataSource postgres, string table, string serverName, DateTime startUtc, DateTime windowEndUtc, bool emptyAnswer,
        CancellationToken cancellationToken) =>
        DarlingMcpWindowNotice.ReadAsync(
            () => DarlingMcpWindowNotice.Probe(postgres, table, serverName, startUtc, windowEndUtc, cancellationToken),
            startUtc, windowEndUtc, table, emptyAnswer: emptyAnswer, cancellationToken: cancellationToken,
            watched: DarlingMcpWindowNotice.WatchedByTable(postgres, table, serverName, startUtc, windowEndUtc, null, cancellationToken));

    /// <summary>
    /// <paramref name="disclosure"/> of an EMPTY answer, made to agree with the shared window-floor probe (#7010): when the store does not
    /// reach back to the window's start, the answer is <c>window_truncated</c> with an <c>effective_start</c> where coverage begins (the
    /// window's end when the store held none of it), never earlier than the start already named. A probe that finds the window covered,
    /// or fails, leaves it as it was.
    /// </summary>
    private static async Task<TrendDisclosure> WithStoreCoverageAsync(
        TrendDisclosure disclosure, NpgsqlDataSource postgres, string serverName, string table, DateTime startUtc, DateTime windowEndUtc,
        CancellationToken cancellationToken)
    {
        DateTime? floor = null;
        var notice = await DarlingMcpWindowNotice.ReadAsync(
            async () => floor = await DarlingMcpWindowNotice.Probe(postgres, table, serverName, startUtc, windowEndUtc, cancellationToken),
            startUtc, windowEndUtc, table, emptyAnswer: true, cancellationToken: cancellationToken);
        if (notice.IsUnavailable || !notice.WindowTruncated)
        {
            return disclosure;
        }

        var coverageStart = floor is DateTime f ? RawWindowFloor.EffectiveStart(f, startUtc) : windowEndUtc;
        if (coverageStart > windowEndUtc)
        {
            coverageStart = windowEndUtc;
        }

        return disclosure with { Truncated = true, EffectiveStartUtc = coverageStart > disclosure.EffectiveStartUtc ? coverageStart : disclosure.EffectiveStartUtc };
    }

    /// <summary>The raw tier's retention in whole days, for the sentences that name it.</summary>
    private static int RawRetentionDays => (int)TimescaleSupport.RawRetentionSpan.TotalDays;

    /// <summary>The bucket width a duration trend served (#3897), whether the caller chose it, and the auto target
    /// it was sized for — what the disclosure needs to say what a point is.</summary>
    private readonly record struct BucketChoice(int Minutes, bool Requested, int AutoPoints);

    /// <summary>The prose the hourly tier owes a reader of the query-stats and procedure-stats trends: why the
    /// rollup served, what one point is at the served width (#3897: an hour, or the hours gathered into a wider
    /// bucket), and why there is no per-collection peak on this tier.</summary>
    private static string HourlyAggregateNote(DarlingTrendReader.DurationTrendRoute route, BucketChoice bucket) =>
        $"Served from the hourly rollup ({route.HourlyView}) because the requested window reaches past the raw tier's "
        + $"{TimescaleSupport.RawRetentionSpan.TotalDays:0}-day retention. "
        + (bucket.Minutes == 60
            ? "Each point is one hour's summed work divided by 3,600 seconds"
            : $"Each point gathers the rollup's hours in one {TrendBuckets.Adjective(bucket.Minutes)} bucket, stamped at its start (a point in the window's first bucket at the window's start): their summed work over 3,600 seconds per hour the rollup holds in it")
        + ", so an hour the collector covered only partly reads LOW, never high. "
        + (route.HourlyEndUtc is null
            ? "The newest two or three hours can be missing: the rollup adds an hour one to two hours after it ends. "
            : "The newest hours, which the rollup has not built yet, come from the raw rows, divided by the seconds their collections cover, "
              + "and there the peak is the busiest single collection. ")
        + "peak_elapsed_ms_per_second is the bucket's busiest HOUR in the rollup's part: the rollup keeps hourly sums, not the collections inside them."
        + (bucket.Requested ? " The width is the bucket_minutes you passed." : string.Empty);

    /// <summary>The prose get_query_trend's hourly tier owes its reader (#2353, #8063): why the rollup served, what one point is
    /// at the served width (an hour, or the rollup's hours gathered into a wider bucket), and why the per-collection columns
    /// are null. The raw tier says <see cref="TrendBuckets.QueryTrendNote"/>, the sentence Lite's twin writes.</summary>
    private static string QueryTrendHourlyNote(int bucketMinutes, bool requested) =>
        $"Served from the hourly rollup because the requested window reaches past the raw tier's {RawRetentionDays}-day retention. "
        + "The newest hours, which the rollup has not built yet, are summed from the raw rows into the same points. "
        + (bucketMinutes == 60
            ? "Executions, CPU and elapsed time are summed per hour across every sql_handle of the query_hash, one point per hour; "
            : $"Each point gathers the rollup's hours in one {TrendBuckets.Adjective(bucketMinutes)} bucket, stamped at its start (a point in the window's first bucket at the window's start), with executions, CPU and elapsed time summed across those hours and every sql_handle of the query_hash; ")
        + "logical_reads, logical_writes, physical_reads, rows, spills, min_dop, max_dop, query_plan_hash, plan_count and collection_count are "
        + "null because the rollup does not carry them - null means not measured, not zero."
        + (requested ? " The width is the bucket_minutes you passed." : string.Empty);

    /// <summary>What one point of a routed trio answer is, on the tier that served it (#3897).</summary>
    private static string RoutedAggregateNote(DarlingTrendReader.DurationTrendRoute route, BucketChoice bucket) =>
        route.Tier == RetentionTier.Raw
            ? TrendBuckets.AggregateNote(bucket.Minutes, bucket.Requested, bucket.AutoPoints)
            : HourlyAggregateNote(route, bucket);

    /// <summary>The routed trio's disclosure, from the route and what the read returned.</summary>
    private static TrendDisclosure DescribeRoute(DarlingTrendReader.DurationTrendResult result, DateTime windowEndUtc, BucketChoice bucket) =>
        new(
            result.Route.Source,
            result.EffectiveStartUtc,
            windowEndUtc,
            result.Truncated,
            TrendBuckets.Word(bucket.Minutes),
            RoutedAggregateNote(result.Route, bucket),
            BucketMinutes: bucket.Minutes,
            StartOlderThanTier: result.StartOlderThanTier,
            TierKeepsDays: result.TierKeepsDays,
            NewestHoursRead: result.Route.NewestHoursRead);

    /// <summary>
    /// The routed trio's disclosure for an EMPTY answer, described from the tier's floor since there is no first point. Where the floor is
    /// measured and above the requested start, <c>effective_start</c> is that instant and <c>window_truncated</c> follows
    /// <see cref="DarlingTrendReader.TruncationSlack"/>. Unmeasured, the requested start stands (#2353). A floor beyond the window's END is
    /// clamped to it, so <c>effective_hours_back</c> reads 0 rather than a negative span.
    /// </summary>
    private static TrendDisclosure DescribeEmptyRoute(
        DarlingTrendReader.DurationTrendRoute route, DateTime startUtc, DateTime windowEndUtc, BucketChoice bucket)
    {
        var reach = route.Tier == RetentionTier.Raw ? route.Coverage.RawOldestUtc : route.Coverage.HourlyFloorUtc;
        var (effectiveStart, truncated) = DescribeEmptyCoverage(reach, startUtc, windowEndUtc);
        var tierFloor = DurationTrendRouting.TierFloorUtc(route.Tier, route.RawRetentionApplies, route.ResolvedAtUtc);

        return new TrendDisclosure(
            route.Source, effectiveStart, windowEndUtc, truncated,
            TrendBuckets.Word(bucket.Minutes),
            RoutedAggregateNote(route, bucket),
            BucketMinutes: bucket.Minutes,
            StartOlderThanTier: truncated && tierFloor is DateTime floor && startUtc < floor,
            TierKeepsDays: DurationTrendRouting.TierKeepsDays(route.Tier, route.RawRetentionApplies),
            NewestHoursRead: route.NewestHoursRead);
    }

    /// <summary>
    /// Coverage for an EMPTY answer, from the tier's measured floor. A floor at or before the start (or unmeasured) leaves the requested
    /// start and no truncation (#2353). A floor inside the window is judged by <see cref="DarlingTrendReader.DescribeCoverage"/> as a first
    /// point would be. A floor BEYOND the window's end means the tier held none of it, so <c>effective_start</c> is clamped to the end and
    /// the answer is truncated outright, because the slack is for a late head, not a window that never arrived.
    /// </summary>
    private static (DateTime EffectiveStartUtc, bool Truncated) DescribeEmptyCoverage(
        DateTime? tierFloorUtc, DateTime startUtc, DateTime windowEndUtc)
    {
        if (tierFloorUtc is not DateTime floor || floor <= startUtc)
        {
            return (startUtc, false);
        }

        return floor > windowEndUtc
            ? (windowEndUtc, true)
            : DarlingTrendReader.DescribeCoverage(floor, startUtc);
    }

    /// <summary>
    /// The payload shape the three Performance-Trends siblings share, and Lite's <c>McpQueryTools</c> serializes the same pair.
    /// <para><c>execution_count</c> (#8073) is the numerator of <c>executions_per_second</c>, a double because under one a second
    /// is quiet, not idle. <c>value</c> equals <c>elapsed_ms_per_second</c> (#3541) and stays for existing consumers.</para>
    /// <para>The empty envelope (<see cref="EmptyStatus"/>) carries the same disclosure keys in the same order.</para>
    /// </summary>
    /// <summary>#8575: an open Query Store interval covering fewer than this many seconds is unrated (counted in
    /// <c>unrated_points</c>). The SQL holds the same number.</summary>
    internal const int PartialIntervalMinSeconds = 60;

    /// <summary>#8575: a Query Store point whose interval no good run has read after its end (#13895), with the two keys that say so after its own:
    /// <c>partial</c> is true and <c>covered_seconds</c> is the shortest time a database's totals cover. So does a point whose interval holds a part of a skipped range of any database of the read (#13927).</summary>
    private static JsonObject MarkPartial(object point, double coveredSeconds)
    {
        var node = JsonSerializer.SerializeToNode(point, McpHelpers.JsonOptions)!.AsObject();
        node["partial"] = true;
        node["covered_seconds"] = coveredSeconds;
        return node;
    }

    /// <summary>#11187: a Query Store point's interval end, written after the point's own keys (ISO-8601 "o", null when the point
    /// stored no end or is a rollup bucket), so the span is read from the point rather than guessed from the gap to the next one.
    /// The plan-cache trends' points have no interval end and never get the key. Lite's twin.</summary>
    internal static JsonObject WithIntervalEnd(object point, DateTime? intervalEnd, bool rollupPoint = false)
    {
        var node = JsonSerializer.SerializeToNode(point, McpHelpers.JsonOptions)!.AsObject();
        if (rollupPoint && intervalEnd is null)
        {
            /* #11223: a rollup point carries neither key (see SerializeTrend). */
            if (node["peak_elapsed_ms_per_second"] is null)
            {
                node.Remove("peak_elapsed_ms_per_second");
            }

            return node;
        }

        node["interval_end"] = McpHelpers.FormatUtcInstant(intervalEnd);
        return node;
    }

    internal static string SerializeTrend(
        string serverName, int hours_back, List<DarlingTrendReader.QueryDurationTrendPoint> points,
        TrendDisclosure disclosure, IReadOnlyList<BaselineDiscontinuity> discontinuities, DatabaseFilter databases,
        bool queryStoreIntervals = false, DateTime? rollupBeforeUtc = null, bool withAvgCpu = false, bool roundAverages = true, bool withPartialNote = false)
    {
        var envelope = new Dictionary<string, object?>
        {
            ["server"] = serverName,
            ["hours_back"] = hours_back,
            /* #5244: which databases the series is limited to: the name for one, "the chosen databases" for two or more, null for all. */
            ["database_name"] = databases.Describe(),
        };
        disclosure.WriteTo(envelope);
        /* #3541 A12: a point with no rate is published as null, never as 0, and the envelope says how many
           and why. On the raw route a collection with no denominator is unrated: the window's first
           collection of a stretch that recorded no interval (its LAG has no previous one to difference
           against), and — since the plan-cache trends read the STORED interval (#3540 V128 for procedures,
           #3695 / #3653 for query_stats) — a restart collection whose interval the calculator could not
           measure (stored 0 → NULL). The hourly route divides by the bucket width and produces none, and a
           Query Store rollup bucket is rated over its width too (#3695); a raw Query Store point is rated over
           its own stored interval, its end less its start (#4765), and is LAG-rated only where it stored no
           end. The note below is the trio's shared sentence on BOTH SKUs (Lite's McpQueryTools carries
           it byte-identical, pinned by McpMissMessageParityPinTests) and names BOTH ways a denominator goes
           unknowable — the stored-0 restart (#3695 / #3700) and the first-in-window LAG (#3541 A12) — in one
           sentence, because the three tools serialize through this one helper and a per-tool note would put
           three sentences on one shape. The Query Store trend can only hit the second arm (it stores no sample interval), and only for a
           point that stored no end (#4765); the sentence stays true there: that point is the window's first
           collection where no interval was stored. */
        var unrated = points.Count(p => !p.HasRate);
        var unratedCollections = points.Sum(p => p.UnratedCollections);
        /* #8575: an open Query Store interval captured for under PartialIntervalMinSeconds is one of the unrated points. */
        var unratedOpenIntervals = points.Count(p => p.PartialCoveredSeconds.HasValue && !p.HasRate);
        envelope["unrated_points"] = unrated;
        /* #3897: a bucket leaves an unknowable collection out of its rates, so the collections are counted
           apart from the points — a restart inside a rated bucket is still reported. */
        envelope["unrated_collections"] = unratedCollections;
        envelope["unrated_note"] = unratedCollections == 0
            ? null
            : $"{CountText.Plural(unratedCollections, "collection")} had no knowable rate: a rate is a collection's work divided by the seconds it accrued over, and that denominator is unknowable two ways, the collection's STORED sample interval is 0 (a restart or counter reset: the collector could not difference its two snapshots, so the zeros beside it were never measured), or the collection is rated against the PREVIOUS one and has none inside the window (the window's first collection where no interval was stored, or one landing in the same second as its predecessor). Unknowable is not 0: such a collection is left out of its point's rates rather than counted as zero, and a point that held nothing else carries null rates ({unrated} here)."
              + (unratedOpenIntervals == 0
                  ? ""
                  : $" Of those, {unratedOpenIntervals} {(unratedOpenIntervals == 1 ? "is a Query Store interval" : "are Query Store intervals")} not collected to the end (still open, or no successful collection has read it since the end) with a database under {PartialIntervalMinSeconds} seconds covered: a rate over so few seconds is noise, so the rates are null (covered_seconds says how much the shortest covers).");
        envelope["trend"] = points.Select(p =>
        {
            var point = new
            {
                time = McpHelpers.FormatUtcInstant(p.CollectionTime),
                /* #8572: the rates go through the one rate rounding rule the perfmon trends use (13 decimals of float noise otherwise). */
                value = TrendPayloads.RoundRate(p.Value, 6),
                elapsed_ms_per_second = TrendPayloads.RoundRate(p.Value, 6),
                execution_count = p.ExecutionCount,
                executions_per_second = TrendPayloads.RoundRate(p.ExecutionsPerSecond, 6),
                /* #3897: the bucket's worst single collection (its busiest hour on the hourly tier), so a spike
               survives the bucket; null on a Query Store point, which is not a bucket. */
                peak_elapsed_ms_per_second = TrendPayloads.RoundRate(p.PeakElapsedMsPerSecond, 6),
            };
            /* #11187: the Query Store trend adds interval_end to every point, before the open-interval keys MarkPartial appends.
               #11223: a rollup point (an hour before the raw seam) never has an interval end or a per-collection peak, so it leaves both
               keys out instead of printing two nulls on every row; no reader of the reply (web pages, Viewer, other tools) reads either key
               from a rollup point. A raw point keeps both, since null there means the interval stored no end. */
            var isRollupPoint = rollupBeforeUtc is DateTime seam && p.CollectionTime < seam;
            object shaped = queryStoreIntervals ? WithIntervalEnd(point, p.IntervalEnd, isRollupPoint) : point;
            /* #11545: the one-procedure trend adds avg_cpu_ms last, from the typed point. */
            if (withAvgCpu)
            {
                shaped = WithAvgCpuMs(shaped, p.AvgCpuMs, roundAverages);
            }

            return p.PartialCoveredSeconds is double covered ? MarkPartial(shaped, covered) : shaped;
        });
        /* #3653 A5: trailing, after the points, on the data envelope only — the class remarks. */
        envelope[BaselineDiscontinuities.PayloadKey] = BaselineDiscontinuities.ToPayload(discontinuities);
        /* #13950: the words of the web chart's note. The page puts the number in, because it cuts the points to the picked range. The MCP answer has
           partial on each point and does not get them. */
        var endedBy = QueryStorePartialPoints.EndedBy();
        if (withPartialNote && QueryStorePartialPoints.Count(points.Select(p => (p.CollectionTime, p.IntervalEnd, p.PartialCoveredSeconds)), endedBy) > 0)
        {
            envelope["partial_note"] = new { one = QueryStorePartialPoints.OneText, many = QueryStorePartialPoints.ManyText, ended_by = McpHelpers.FormatUtcInstant(endedBy) };
        }

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>
    /// <see cref="McpHelpers.Status"/> with the trend's disclosure block beside <c>status</c> and <c>message</c>: an empty answer still
    /// says which tier it read and how far it reached, because "nothing here" means different things from a four-day raw tier and a
    /// ninety-day rollup.
    /// </summary>
    private static string EmptyStatus(string status, string message, TrendDisclosure disclosure, DatabaseFilter databases, string? windowState = null)
    {
        var envelope = new Dictionary<string, object?>
        {
            ["status"] = status,
            ["message"] = message,
            /* #5244 review L2: the same echo SerializeTrend writes, so a caller reads which databases the answer was
               limited to whether it got data or none: the name for one, "the chosen databases" for two or more, null for all. */
            ["database_name"] = databases.Describe(),
        };
        disclosure.WriteTo(envelope);
        if (windowState is not null)
        {
            envelope["window_state"] = windowState;
        }

        return JsonSerializer.Serialize(envelope, McpHelpers.JsonOptions);
    }

    /// <summary>#13117: the disclosure of an answer from the hourly interval totals. They cover the whole range, so it has no routing block.</summary>
    private static TrendDisclosure DescribeIntervalTotals(DateTime windowStartUtc, DateTime windowEndUtc) =>
        new(QueryStoreTrendHourlyRead.SourceWord, windowStartUtc, windowEndUtc, Truncated: false, "per-interval",
            "Each point is one Query Store interval at its start, with the interval's newest totals counted once.", BucketMinutes: null);

    /// <summary>
    /// The routing disclosure get_query_store_duration_trend attaches (#2736): which relation served which region, at which grain, and
    /// what was NOT served when the window reaches below the rollup's materialized floor. The block uses the shared vocabulary (#3541):
    /// <c>source</c> is the tier word (<c>rollup+raw</c> or <c>raw</c>), <c>aggregate_note</c> the grain prose, and the seam's instants
    /// are under <c>routing</c>. The raw-only route attaches no <c>routing</c> block.
    /// </summary>
    private static TrendDisclosure DescribeQueryStoreRoute(
        QueryStoreTrendRouting.QueryStoreTrendRoute route, List<DarlingTrendReader.QueryDurationTrendPoint> points,
        DateTime windowStartUtc, DateTime windowEndUtc, bool rebuilding)
    {
        /* Coverage from the first point; for an EMPTY rollup-routed answer whose head sits below the floor,
           from the floor — the instant the tier could first have answered, the same rule DescribeEmptyRoute
           applies to the other two siblings. */
        var (effectiveStart, truncated) = points.Count > 0
            ? DarlingTrendReader.DescribeCoverage(points[0].CollectionTime, windowStartUtc)
            : DescribeEmptyCoverage(route.UseRollup ? route.RollupFloorUtc : null, windowStartUtc, windowEndUtc);

        /* The tier word and the unserved-head rule are the Storage definitions the viewer's chart title also
           reads (#3653) — QueryStoreTrendRouting.SourceWord / UnservedBefore. The desktop chart may read the interval
           table where this tool reads raw (#13062), and each names its own source. */
        if (!route.UseRollup)
        {
            return new TrendDisclosure(QueryStoreTrendRouting.SourceWord(route), effectiveStart, windowEndUtc, truncated, "per-interval", null, BucketMinutes: null);
        }

        var routing = new Dictionary<string, object>
        {
            ["rollup"] = TimescaleSupport.QueryStoreStatsCorrectedHourlyView,
            ["raw_from"] = McpHelpers.FormatUtcInstant(route.RawStartUtc),
        };

        if (QueryStoreTrendRouting.UnservedBefore(route, windowStartUtc) is DateTime floor)
        {
            routing["unserved_before"] = McpHelpers.FormatUtcInstant(floor);
            routing["unserved_note"] = rebuilding
                ? TimescaleSupport.RebuiltRollupRefillNote(floor)
                : "The rollup has not materialized history before unserved_before, and this read no longer " +
                "falls back to ranking the raw slab for it (that rank is what timed out): points " +
                "before that instant are missing, not zero. Run --backfill-rollups to materialize deeper " +
                "history.";
        }

        return new TrendDisclosure(
            QueryStoreTrendRouting.SourceWord(route), effectiveStart, windowEndUtc, truncated,
            "1 hour before routing.raw_from, per-interval from it",
            "Points before routing.raw_from are 1-hour buckets from the corrected Query Store rollup: " +
            "bucketed on the COLLECTION hour, deduped at interval grain, with an interval whose " +
            "snapshots straddle an hour boundary contributing to both adjacent buckets. Points at or " +
            "after routing.raw_from are raw Query Store intervals deduped to their final snapshot and placed " +
            "at interval_start_time_utc.",
            routing);
    }

    /// <summary>
    /// The server's name with the databases an answer covered (#5244), for the empty answers that say a stretch was quiet: with a filter
    /// the read looked at the chosen databases only. Every database leaves the name as it was. The never-sampled answer stays on the
    /// bare name, because its probe is server-wide.
    /// </summary>
    private static string ScopedServer(string serverName, DatabaseFilter databases) =>
        serverName + DarlingMcpBlockingTools.ForChosenDatabases(databases);

    /// <summary>The two-state sentence pair the trio shares with Lite's twins, word for word (#2484, #2485).</summary>
    private static string QuietWindowMessage(string serverName, int hours_back, string what, WatchVerdict watch) =>
        $"No {what} samples were recorded for {serverName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. "
        + (watch.IsAllClear
            ? "This server HAS been sampled before, so this window is genuinely quiet rather than broken: widen hours_back to find the most recent samples."
            : watch.Sentence);

    /// <summary>What an empty stretch of a window says of itself (#12948): quiet only when this server's collector watched it to its end.</summary>
    private static string QuietStretch(WatchVerdict watch) =>
        watch.IsAllClear ? "This server HAS been sampled before, so that stretch is genuinely quiet" : watch.Sentence!.TrimEnd('.');

    private static Task<WatchVerdict> JudgeAsync(
        NpgsqlDataSource postgres, string serverName, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        CollectorWatchReader.JudgeAsync(postgres, null, serverName, collectorName, startUtc, endUtc, cancellationToken: cancellationToken);

    /// <summary>The <c>window_state</c> of an empty answer, null for an all-clear. <see cref="McpHelpers.WatchedStatus"/> reads it to change the status word (#12948).</summary>
    private static string? WatchedState(WatchVerdict watch) => watch.IsAllClear ? null : watch.State;

    /// <summary>The disclosure of an empty answer, made to agree with the watched-range sentence beside it (#12948).</summary>
    private static TrendDisclosure WithWatch(TrendDisclosure disclosure, WatchVerdict watch)
    {
        if (watch.IsAllClear)
        {
            return disclosure;
        }

        var from = watch.FromUtc ?? disclosure.WindowEndUtc;
        return disclosure with { Truncated = true, EffectiveStartUtc = from > disclosure.EffectiveStartUtc ? from : disclosure.EffectiveStartUtc };
    }

    private static string NeverSampledMessage(string serverName, string what, string checkThis) =>
        $"No {what} samples have EVER been recorded for {serverName}. This is not an empty window: nothing at all has been stored for this server, so it is NOT a quiet server. {checkThis}";

    /// <summary>
    /// The empty answer for the two routed Performance-Trends siblings (#2484, #2485, #3541): quiet (widen), never sampled
    /// (check collection), or sampled but the tier does not reach the window start (dropped or not materialized, so widening
    /// cannot help). "Quiet, widen" stays word for word with Lite where the tier reaches the whole window.
    /// </summary>
    private static async Task<string> EmptyRoutedTrendAsync(
        Task<bool> rawProbe, NpgsqlDataSource postgres, int serverId, string serverName, string probeServerName, int hours_back,
        DateTime startUtc, DateTime windowEndUtc, DarlingTrendReader.DurationTrendRoute route,
        string what, string collectorName, string checkThis, BucketChoice bucket, DatabaseFilter databases, CancellationToken cancellationToken = default) =>
        /* #7167: an empty answer from a server the store has had no collection from answers unavailable, as the get_pg_* reads do. */
        await DarlingServerOfflineNote.EmptyAsync(
            postgres, serverId, serverName, windowEndUtc,
            await EmptyRoutedTrendCoreAsync(rawProbe, postgres, serverId, serverName, probeServerName, hours_back, startUtc, windowEndUtc, route, what, collectorName, checkThis, bucket, databases, cancellationToken),
            cancellationToken, startUtc);

    private static async Task<string> EmptyRoutedTrendCoreAsync(
        Task<bool> rawProbe, NpgsqlDataSource postgres, int serverId, string serverName, string probeServerName, int hours_back,
        DateTime startUtc, DateTime windowEndUtc, DarlingTrendReader.DurationTrendRoute route,
        string what, string collectorName, string checkThis, BucketChoice bucket, DatabaseFilter databases, CancellationToken cancellationToken)
    {
        var disclosure = DescribeEmptyRoute(route, startUtc, windowEndUtc, bucket);
        /* #7010: the raw route's empty answer judged its own coverage from the table's oldest row, and an empty table has none, so it said
           covered over a window before the data. The shared probe (the collector's runs, the server's first collection) answers for it. */
        if (route.Tier == RetentionTier.Raw)
        {
            disclosure = await WithStoreCoverageAsync(disclosure, postgres, probeServerName, route.RawTable, startUtc, windowEndUtc, cancellationToken);
        }

        var scoped = ScopedServer(serverName, databases);

        if (!await DarlingTrendReader.HasAnySampleOnRouteAsync(postgres, rawProbe, route, serverId, cancellationToken))
        {
            /* #6453: no row EVER stored is a true negative, not "unavailable", when the collector's newest run completed
               clean: it looked and the server had nothing to report, which collection health calls HEALTHY. */
            var healthyEmpty = await DarlingRuntimePrecondition.HealthyEmptyAsync(
                postgres, serverId, serverName, collectorName, $"{what} samples", (startUtc, windowEndUtc), cancellationToken);
            if (healthyEmpty != null)
            {
                return EmptyStatus("empty", healthyEmpty.Message, disclosure, databases, healthyEmpty.WindowState);
            }

            return EmptyStatus("unavailable", NeverSampledMessage(serverName, what, checkThis), disclosure, databases);
        }

        if (route.Tier == RetentionTier.Hourly)
        {
            /* The floor is the rollup's oldest hour for ANY server, so it says what the store can serve and not what this server had. The
               collector's runs answer for this server (#13018), and they alone: the raw rows of such a range are past retention. */
            var floor = route.Coverage.HourlyFloorUtc;
            WatchVerdict? servedWatch = null;
            string reach;
            if (floor is not DateTime f)
            {
                reach = "The rollup has materialized NOTHING yet, so this is a coverage gap rather than a quiet server: the raw tier no longer serves this span and only --backfill-rollups can materialize it.";
            }
            else if (f >= windowEndUtc)
            {
                reach = $"The rollup has materialized history only from {f:o}, so the whole window is UNSERVED rather than quiet, and the raw tier no longer serves it. Run --backfill-rollups to materialize deeper history, where the store ever held any.";
            }
            else
            {
                servedWatch = await DarlingMcpWindowNotice.JudgeHeldAsync(
                    postgres, serverId, collectorName, f > startUtc ? f : startUtc, windowEndUtc, heldElsewhere: true, cancellationToken);
                reach = f > startUtc
                    ? $"The rollup has materialized history only from {f:o}; the part of the window before that is UNSERVED rather than quiet, and the raw tier no longer serves it. Run --backfill-rollups to materialize deeper history, where the store ever held any."
                        + (servedWatch.IsAllClear ? "" : $" For the part from {f:o}: {servedWatch.Sentence}")
                    : servedWatch.IsAllClear
                        ? $"The rollup has materialized history from {f:o}, which covers the whole window, so nothing was recorded for {(databases.IsAll ? "this server" : scoped)} in it in the tier searched: a quiet stretch, or a refresh gap inside the rollup (check get_collection_health)."
                        : $"The rollup has materialized history from {f:o}, which covers the whole window. {servedWatch.Sentence}";
            }

            return EmptyStatus(
                servedWatch is null ? "unavailable" : "empty",
                $"No {what} samples in the hourly rollup ({route.HourlyView}) for {scoped} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, from {startUtc:o}. The window reaches past the raw tier's {TimescaleSupport.RawRetentionSpan.TotalDays:0}-day retention, so this read served the rollup, not raw. {reach} Widening hours_back cannot help here.",
                servedWatch is null ? disclosure : WithWatch(disclosure, servedWatch), databases, servedWatch is null ? null : WatchedState(servedWatch));
        }

        /*
            Raw route. Honest "quiet" needs raw to reach the window's start. Raw's oldest row is MEASURED
            (the coverage probe reads min(collection_time) on every rolled table, rollups or not), so where it
            sits at or before the start the window is fully served and quiet is the truth. Where it is later,
            the head is unserved for one of two reasons the reader must not confuse: the window predates the
            store's own history (a young store, any engine — nothing was dropped, nothing ever existed), or
            retention dropped it (this grain's rollup exists, so its raw purge can be armed; the window is past
            the raw horizon; and coverage routed here because the rollup has materialized LESS than raw holds
            — the only way a past-horizon window routes to raw when the rollup exists). Unmeasured (an empty
            table), the horizon decides, and only where retention applies to this grain at all: a grain whose
            rollup is missing has its purge held by the arming gate, so raw is complete there.
        */
        var pastRawHorizon = route.RawRetentionApplies && startUtc < route.ResolvedAtUtc - TimescaleSupport.RawRetentionSpan;
        var rawReaches = route.RawReaches(startUtc) ?? !pastRawHorizon;
        /* A window that ends before the store's oldest row has no served stretch to name, so its logged runs answer for all of it (#12948). */
        var endsBeforeHistory = !pastRawHorizon && route.Coverage.RawOldestUtc >= windowEndUtc;
        if (rawReaches || endsBeforeHistory)
        {
            var watch = await JudgeAsync(postgres, probeServerName, collectorName, startUtc, windowEndUtc, cancellationToken);
            return EmptyStatus("empty", QuietWindowMessage(scoped, hours_back, what, watch), WithWatch(disclosure, watch), databases, WatchedState(watch));
        }

        if (!pastRawHorizon && route.Coverage.RawOldestUtc is DateTime storeOldest)
        {
            var heldWatch = await JudgeAsync(postgres, probeServerName, collectorName, storeOldest, windowEndUtc, cancellationToken);
            return EmptyStatus(
                "empty",
                $"No {what} samples were recorded for {scoped} between {storeOldest:o}: the oldest {route.RawTable} row this store holds for any server, and the end of the window. {QuietStretch(heldWatch)}; the part of the window before {storeOldest:o} predates the store's history rather than being quiet, and widening hours_back cannot reach it.",
                WithWatch(disclosure, heldWatch), databases, WatchedState(heldWatch));
        }

        /* Past the horizon on the raw route with the rollup present: coverage put the read here because the
           rollup has materialized less than raw holds (the #1759 held-purge shape), so raw's reach is the
           store's reach and the rollup is the remedy. */
        var oldest = route.Coverage.RawOldestUtc is DateTime o
            ? $"The raw tier's oldest row for any server is {o:o}"
            : $"The raw tier keeps about {TimescaleSupport.RawRetentionSpan.TotalDays:0} days";

        /* #13018: raw holds nothing of a range that ends before its oldest row, so there is no served part to call quiet. */
        if (route.Coverage.RawOldestUtc is not DateTime servedFrom || servedFrom >= windowEndUtc)
        {
            return EmptyStatus(
                "unavailable",
                $"No {what} samples are held for {scoped} in this window, which starts at {startUtc:o}. {oldest}: the whole window is UNSERVED rather than quiet, because the hourly rollup ({route.HourlyView}) that would serve deeper history has materialized less than raw holds. Widening hours_back reaches further into what raw no longer holds and cannot help; run --backfill-rollups to materialize the rollup, which is what serves deeper history.",
                disclosure, databases);
        }

        var rawWatch = await JudgeAsync(postgres, probeServerName, collectorName, servedFrom, windowEndUtc, cancellationToken);
        return EmptyStatus(
            "empty",
            $"No {what} samples were recorded for {scoped} in the part of the last {CountText.Plural(hours_back, "hour")} that the raw tier still holds. {oldest}, and the window as requested starts at {startUtc:o}: the part before raw's reach is UNSERVED rather than quiet, because the hourly rollup ({route.HourlyView}) that would serve deeper history has materialized less than raw holds. {(rawWatch.IsAllClear ? "This server HAS been sampled before." : rawWatch.Sentence)} Widening hours_back reaches further into what raw no longer holds and cannot help; run --backfill-rollups to materialize the rollup, which is what serves deeper history.",
            WithWatch(disclosure, rawWatch), databases, WatchedState(rawWatch));
    }

    /// <summary>
    /// True when the caller asked for Page Life Expectancy by any common spelling: the full counter name (case-insensitive) or an exact
    /// "PLE", not "PLE" as a substring, so counters like "samples" do not match. Lite's <c>McpPerfmonTools.IsPageLifeExpectancy</c>.
    /// </summary>
    private static bool IsPageLifeExpectancy(string counterName) =>
        counterName.Contains("page life expectancy", StringComparison.OrdinalIgnoreCase) ||
        counterName.Trim().Equals("PLE", StringComparison.OrdinalIgnoreCase);
}
