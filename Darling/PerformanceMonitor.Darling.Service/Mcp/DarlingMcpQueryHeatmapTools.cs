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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// get_query_heatmap (#2484): the viewer's Queries &gt; Query Heatmap tab as a bucketed table, a stored read over
/// <see cref="DarlingQueryHeatmapReader"/> with no live server hit. It adds the time axis that <c>get_top_queries_by_cpu</c> cannot show:
/// whether the window had a quiet half and a bad half.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpQueryHeatmapTools
{
    /// <summary>This tool's default cell cap (#4198, down from the web panel's 500): 500 cells of fixed per-cell fields ran to about 75 KB,
    /// over double the 32 KB budget (<see cref="McpResponseBudget.DefaultBytes"/>). 100 cells covers 14-plus 5-minute bins across all seven
    /// magnitude buckets. Raise bucket_minutes for more of the window, or limit for more cells.</summary>
    public const int DefaultCellLimit = 100;

    /// <summary>#11775: the most cells a read may ask for, a whole day of 5-minute bins (288) by the viewer's seven magnitude rows (2,016). It is
    /// above the shared row ceiling (<see cref="McpHelpers.MaxTop"/>, 1,000), which cannot hold that grid.</summary>
    public const int MaxCellLimit = 1440 / DarlingQueryHeatmapReader.ViewerBucketMinutes * DarlingQueryHeatmapReader.BucketCount;

    /// <summary>The default <c>top_query_text</c> preview width, in characters (#4198). Shrinking this alone
    /// barely moves the total — seven-field JSON structure plus <see cref="DefaultCellLimit"/> already spends
    /// most of the budget — but it is still cut well below the old fixed 120, and <c>full_text</c> opts back
    /// into the whole statement.</summary>
    public const int DefaultPreviewLength = 80;

    /// <summary>What <c>full_text = true</c> asks for: not a literally unbounded fetch (one absurd statement
    /// could still blow an opt-in call past the budget the caller explicitly waived), but a bound generous
    /// enough that no real T-SQL statement is cut by it.</summary>
    public const int FullTextPreviewLength = 32_000;

    /// <summary>#8570: what a rollup-served reply says about its precision.</summary>
    internal const string RollupPrecisionNote =
        "Whole hours from rollup_from up to rollup_to came from the hourly rollup. The hours before rollup_from and from rollup_to on came from the raw rows. "
        + "In the rollup hours a cell counts each query's hourly average, not each collection sample, and a query counts once for each database and plan handle that ran it in the hour. "
        + "An hour counts in the bin that holds its start. At a bin width that is not a multiple of 60 minutes a bin edge can fall inside an hour, so a bin then holds the hours that start in it. "
        + "The top query text is the newest text stored for that query hash, and is empty when no raw row of it is left. A query without a hash of its own shows a text that starts with '-- no text:'.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_heatmap"), Description("Draws the desktop viewer's Query Heatmap as a table: how many distinct queries fell into each (time bin x log-magnitude bucket) cell over a window, plus the most-executed query in each cell (a WAITFOR only when the cell holds nothing else or lies past the newest 100 such cells; a text that starts with '-- no text:' means its statements share one empty query hash). It answers when a server was slow and how slow at the same time - get_top_queries_by_cpu ranks queries over a whole window and cannot show that the window had two very different halves. Bins are 5 minutes wide by default because that is exactly what the desktop viewer uses, so a browser, an agent and a desktop pointed at the same server draw the same picture; raise bucket_minutes for a longer window, which is also the lever that fits more of the window inside the cell cap. For duration and cpu at 60 minutes or more, whole hours come from the hourly rollup (the reply's source says hourly_rollup, and precision_note says which hours): a cell then counts each query's hourly average rather than each collection sample, and the hours the rollup has not built yet and the partial hours at the window's edges are read raw. Under 60 minutes, and for the other metrics, a cell counts every collection sample (source raw): at 5-minute bins with at most one database filter, the whole hours the store has built into its hourly cell table come from that table, which holds the same cells the samples give, and only the rest of the window is read from the raw rows. Magnitude buckets are the viewer's seven, in the metric's own unit: under 1, 1-10, 10-100, 100-1K, 1K-10K, 10K-100K and over 100K." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetQueryHeatmap(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("How far back to look, in hours. Default 24.")] int hours_back = 24,
        [Description("Which per-execution metric to bucket by: duration, cpu, logical_reads, logical_writes or execution_count. Default duration.")] string? metric = null,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Width of each time bin, in minutes. Default 5 - the desktop viewer's own bin width, so the two surfaces agree. Raise it to cover a longer window in fewer cells.")] int bucket_minutes = DarlingQueryHeatmapReader.ViewerBucketMinutes,
        [Description("Maximum CELLS to return, most recent bins first. Default 100, at most 2016 (a day of 5-minute bins by the seven magnitude buckets). A full day of 5-minute bins can reach 2,016 cells on a busy server, and a reply past the 32 KB response budget keeps the newest whole bins and says so (budget_truncated, budget_note; truncated is true for the cell cap or the budget, budget_truncated is the budget alone), unless full_text is true: raise bucket_minutes rather than the cap to see the whole window in a small reply.")] int limit = DefaultCellLimit,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each cell's top query at full length instead of an 80-character preview. Default false.")] bool full_text = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => GetQueryHeatmap(
            postgres, server_name, hours_back, metric, DatabaseFilter.One(database_name), bucket_minutes, limit, as_of, full_text,
            logger, cancellationToken, fitBudget: true);

    /// <summary>
    /// #5245: the get_query_heatmap read over a list of databases. The echoed <c>database_name</c> (<see cref="DatabaseFilter.Describe"/>) and the
    /// empty-grid text (<see cref="EmptyAsync"/>) are list-aware.
    /// </summary>
    internal static Task<string> GetQueryHeatmap(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        string? metric,
        DatabaseFilter databaseFilter,
        int bucket_minutes,
        int limit,
        string? as_of,
        bool full_text,
        ILogger? logger,
        CancellationToken cancellationToken,
        bool fitBudget = false,
        bool textsOnDemand = false)
        => GetQueryHeatmap(
            postgres, server_name, hours_back, metric, databaseFilter, bucket_minutes, limit, as_of, full_text, logger, boundTheRead: true, cancellationToken, fitBudget, textsOnDemand);

    /// <summary><see cref="GetQueryHeatmap(NpgsqlDataSource, string?, int, string?, DatabaseFilter, int, int, string?, bool, ILogger?, CancellationToken)"/> with the choice
    /// of reading the whole window at once (<paramref name="boundTheRead"/> false), which is the oracle the tests compare the bounded read to (#9965).</summary>
    internal static async Task<string> GetQueryHeatmap(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        string? metric,
        DatabaseFilter databaseFilter,
        int bucket_minutes,
        int limit,
        string? as_of,
        bool full_text,
        ILogger? logger,
        bool boundTheRead,
        CancellationToken cancellationToken,
        bool fitBudget = false,
        bool textsOnDemand = false)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #5562: stays at 168 h. This reads raw query_stats, which a TimescaleDB store drops at four days (TimescaleSupport.RawRetentionInterval), so a
           longer reach would be a window the table cannot fill, so this keeps the 168-hour overload (its WebReadReach row says the same). */
        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd)
            ?? McpHelpers.ValidateTop(limit, MaxCellLimit);
        if (validation != null) return validation;

        /* The bin-width bound. Refused out of range rather than clamped, for the same reason the row cap is: a
           silently rewritten bin width draws a different grid than the one that was asked for. Built here, where
           the sentence is (#3897): it was a bare sentence behind a `??` chain, with no `invalid` status and no
           hints.parameter. */
        if (bucket_minutes < 1 || bucket_minutes > DarlingQueryHeatmapReader.MaxBucketMinutes)
            return McpHelpers.Refusal("bucket_minutes", $"Invalid bucket_minutes value '{bucket_minutes}'. Must be between 1 and 1440 (one day). The desktop viewer's Query Heatmap uses 5, which is this read's default.");

        /* A metric we do not know is REFUSED, not quietly turned into duration: a caller who asked for CPU
           and silently got elapsed time would read the wrong grid with nothing to tell them so. */
        if (!DarlingQueryHeatmapReader.TryParseMetric(metric, out var parsedMetric))
            return McpHelpers.Refusal("metric", $"Invalid metric '{metric}'. Valid values: duration, cpu, logical_reads, logical_writes, execution_count.");

        try
        {
            /*
                #2495: the anchor, and it earns its place here more than on most reads. A heatmap IS a time
                axis, so "the 4 hours ending Tuesday 03:00" is the shape of every question anyone brings to
                it — and widening hours_back until an old incident falls inside is not the same question,
                because the extra hours land as extra COLUMNS that push the incident's own columns past the
                cell cap.
            */
            var end = windowEnd;
            var start = end.AddHours(-hours_back);

            /*
                Over-fetch by one. Comparing the row count to the cap reports truncation for a server that
                happens to have exactly `limit` cells and nothing more, which is a false positive in the one
                field whose whole reason for existing is that the cap should not have to be inferred.
            */
            var previewLength = full_text ? FullTextPreviewLength : DefaultPreviewLength;

            /* #9965: the cap keeps the newest cells, so the read covers the fewest newest bins that can answer limit + 1 cells first, and the bins the last slice's
               own density says the cap needs (at least twice as many) each time a slice answers fewer than that, until it reads the whole window (#10243). The
               cells, the over-fetch and the trim below are the same as a whole-window read. At 5-minute bins the whole hours the store has built into its hourly cell table come from it and only the rest is read raw
               (#10243): those cells are the raw rows' cells, so the payload still says raw. boundTheRead false reads the whole window from the raw rows alone. */
            /* #8570: a bin of 60 minutes or more reads whole hours from the hourly rollup (duration and cpu only), and the hours it has not built yet, and the
               partial hours at the window's edges, from the raw rows. The store's measured coverage decides; a store with no rollup reads raw as before. */
            var (_, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, cancellationToken);
            /* #11967: the plan and the window notice come before the read, because the cut a reply makes on the cells (Cut below) is sized with the notice's keys and the
               source, and the read runs that cut on the cells' previews to complete the text of the cells the reply keeps only. The notice here is the one of an answer with
               cells, as the window notice was when the read had answered some; an empty answer asks again below. */
            var plan = DarlingQueryHeatmapReader.PlanRollup(coverage, parsedMetric, bucket_minutes, start, end);
            var source = DarlingQueryHeatmapReader.SourceOf(plan);
            Task<McpWindowNotice> ReadNoticeAsync(bool emptyAnswer) => DarlingMcpWindowNotice.ReadAsync(
                () => plan is null
                    ? DarlingMcpWindowNotice.Probe(postgres, "query_stats", resolved.ServerName, start, end, cancellationToken)
                    /* #8570: the rollup reaches further back than raw, so the floor is the earliest of the sources the read used. */
                    : DarlingMcpWindowNotice.Probe(postgres, DarlingQueryHeatmapReader.NoticeSources(coverage, plan, start), resolved.ServerName, start, end, cancellationToken),
                start, end, "query_stats", emptyAnswer: emptyAnswer, logger: logger, cancellationToken: cancellationToken);
            var notice = await ReadNoticeAsync(emptyAnswer: false);

            var labels = DarlingQueryHeatmapReader.BucketLabels[parsedMetric];

            /* The reply for the cells a read answered (limit + 1 of them, newest bin first): the over-fetch trimmed, the partial oldest column dropped, the cells in reading
               order, and the budget cut. Shown is the cells the reply carries. */
            (string Json, IReadOnlyList<DarlingQueryHeatmapReader.HeatmapCellRow> Shown) Cut(IReadOnlyList<DarlingQueryHeatmapReader.HeatmapCellRow> answered)
            {
                var truncated = answered.Count > limit;
                var cells = answered.Take(limit).ToList();

                if (truncated)
                {
                    /*
                        The rows arrive newest-bin-first so the cap keeps the RECENT end of the window, which is
                        what anyone looking at an incident wants. The cost is that the cap can land in the middle
                        of the oldest bin it reached, handing back a column missing its low buckets — and a column
                        with holes reads as "nothing fast ran then" rather than "we stopped looking", which is the
                        kind of quiet wrong answer a grid makes very easy to believe. So the partial column goes.
                        Kept when it is the ONLY column (a cap below one bin's seven cells has nothing to fall
                        back to); `truncated` and last_time_bin still say what happened.
                    */
                    var oldestReached = cells[^1].TimeBucket;
                    var wholeColumns = cells.Where(c => c.TimeBucket > oldestReached).ToList();
                    if (wholeColumns.Count > 0) cells = wholeColumns;
                }

                /*
                    Back into reading order: time ascending, and buckets ascending WITHIN each bin. A plain
                    Reverse() would hand back the bins in the right order with each bin's buckets upside down,
                    because the SQL sorts time DESC and bucket ASC. The DESC exists only so the cap cuts the
                    right end of the window; it should not leak into the shape of the grid.
                */
                cells = cells.OrderBy(c => c.TimeBucket).ThenBy(c => c.BucketIndex).ToList();

                string Reply(IReadOnlyList<DarlingQueryHeatmapReader.HeatmapCellRow> shown) => JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    hours_back,
                    /* The window floor, always present (false and null when the table covered the window). No effective_hours_back:
                       this payload carries a page `truncated`, and the census holds that key apart for the window floor. */
                    effective_start = notice.EffectiveStart,
                    window_truncated = notice.WindowTruncated,
                    truncation_note = notice.TruncationNote,
                    metric = DarlingQueryHeatmapReader.MetricName(parsedMetric),
                    metric_unit = DarlingQueryHeatmapReader.MetricUnit(parsedMetric),
                    database_name = databaseFilter.Describe(),
                    /* The window that was QUERIED, anchored or not — the caller reads the bins against it. */
                    window_start = McpHelpers.FormatUtcInstant(start),
                    window_end = McpHelpers.FormatUtcInstant(end),
                    bucket_minutes,
                    /* The same bin width the desktop viewer hardcodes, so the two surfaces cannot disagree
                       about the same server over the same window. */
                    bucket_minutes_matches_desktop_viewer = bucket_minutes == DarlingQueryHeatmapReader.ViewerBucketMinutes,
                    /* Echoed rather than left implicit in the cell-level flags alone (#4198): a caller who never
                       looks at an individual cell still learns, from this one field, that a second call with
                       full_text=true gets more than what came back. */
                    full_text,
                    /* A bare bucket_index is unreadable, and the labels differ by metric family: duration and
                       CPU are milliseconds, the other three are counts. */
                    magnitude_buckets = labels.Select((label, index) => new { bucket_index = index, label }),
                    coverage_note = QueryStatsCoverage.StoredRowsNote,
                    /* #8570: which store read answered. "hourly_rollup" means whole hours from the hourly rollup (rollup_from to rollup_to, the end
                       excluded) with the rest of the window raw, and a cell counts each query's hourly average. "raw" is every collection sample. */
                    source,
                    rollup_from = plan is null ? null : DateTime.SpecifyKind(plan.FromUtc, DateTimeKind.Utc).ToString("o"),
                    rollup_to = plan is null ? null : DateTime.SpecifyKind(plan.ToUtc, DateTimeKind.Utc).ToString("o"),
                    precision_note = plan is null ? null : RollupPrecisionNote,
                    time_bin_count = shown.Select(c => c.TimeBucket).Distinct().Count(),
                    cell_count = shown.Count,
                    /* Which slice of [window_start, window_end] actually came back. When truncated is true the
                       read dropped the OLDEST bins, not the least interesting cells, so these two are the only
                       way to see how much of the window is missing. */
                    first_time_bin = McpHelpers.FormatUtcInstant(shown[0].TimeBucket),
                    last_time_bin = McpHelpers.FormatUtcInstant(shown[^1].TimeBucket),
                    truncated,
                    /* #12018: the web page's first read (textsOnDemand) names which cells still wait for their text. The MCP reply and the default web read carry no such key. */
                    cells = textsOnDemand ? shown.Select(c => (object)new
                    {
                        time_bucket = McpHelpers.FormatUtcInstant(c.TimeBucket),
                        bucket_index = c.BucketIndex,
                        bucket_label = labels[Math.Clamp(c.BucketIndex, 0, DarlingQueryHeatmapReader.BucketCount - 1)],
                        query_count = c.QueryCount,
                        top_query_hash = c.TopQueryHash,
                        top_query_text = c.TopQueryText,
                        top_query_text_truncated = c.TopQueryTextTruncated,
                        top_query_text_pending = c.TopQueryTextPending,
                    }) : shown.Select(c => (object)new
                    {
                        time_bucket = McpHelpers.FormatUtcInstant(c.TimeBucket),
                        bucket_index = c.BucketIndex,
                        bucket_label = labels[Math.Clamp(c.BucketIndex, 0, DarlingQueryHeatmapReader.BucketCount - 1)],
                        /* Distinct queries in the cell, NOT executions — a cell of 40 is forty different queries
                           that ran at that speed, which is a different finding from one query running 40 times. */
                        query_count = c.QueryCount,
                        top_query_hash = c.TopQueryHash,
                        top_query_text = c.TopQueryText,
                        /* #4198: honest about the preview it just spent bytes on. True whenever the stored
                           statement is longer than this call's preview width, at either preview length. */
                        top_query_text_truncated = c.TopQueryTextTruncated,
                    }),
                }, McpHelpers.JsonOptions);

                /* #11910: a raised limit (up to 2,016 cells) answered about 400 KB with no word of the response budget every other read keeps.
                   The newest whole bins that fit the budget are kept and the reply says so (budget_truncated, budget_note, with the bucket_minutes that
                   fits the window). A reply inside the budget carries neither key. full_text opts out of the budget (see the #4198 pin), because it is
                   the caller's explicit ask for the whole statement and a cut grid would not hold the text it was asked for. Lite's twin does the same.
                   Only the MCP tool asks for the cut (fitBudget): the web Query Heatmap page reads this same method at 2,016 cells for a day of 5-minute
                   bins and draws the whole grid, so its reads stay whole (#11921). */
                return full_text || !fitBudget
                    ? (Reply(cells), cells)
                    : McpResponseBudget.CapBinnedGridKept(cells, c => c.TimeBucket, Reply, hours_back);
            }

            /* #11967: the MCP tool's cut runs on the cells' previews first, and only the cells it keeps have their whole text read. full_text opts out of the cut, and
               the web page keeps every cell, so those two read every text. */
            var read = await DarlingQueryHeatmapReader.GetQueryHeatmapRoutedAsync(
                postgres, coverage, resolved.ServerId, parsedMetric, start, end, databaseFilter, bucket_minutes, limit + 1, previewLength, boundTheRead, hooks: null,
                replyCut: fitBudget && !full_text ? answered => Cut(answered).Shown : null, cancellationToken, deferWholeTexts: textsOnDemand && !full_text,
                namesFailed: ex => logger?.LogWarning(ex, "get_query_heatmap: the name lookup for server {ServerId} failed; its cells keep the name of a WAITFOR.", resolved.ServerId));
            var rows = read.Rows;

            if (rows.Count == 0)
            {
                notice = await ReadNoticeAsync(emptyAnswer: true);
                /* #7167: an offline server's empty grid answers unavailable, as Lite's twin does. */
                return await DarlingServerOfflineNote.EmptyAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, end,
                    await EmptyAsync(postgres, resolved.DisplayName, resolved.ServerId, start, end, hours_back, notice, databaseFilter,
                        heldInRollup: plan is not null && plan.FromUtc <= start.AddHours(1), cancellationToken: cancellationToken),
                    cancellationToken, start);
            }

            var json = Cut(rows).Json;

            /* A failed probe costs the notice, never the cells (see DarlingMcpWindowNotice.ReadAsync). */
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_heatmap", ex);
        }
    }

    /// <summary>
    /// What an empty grid means, which is three different things.
    /// <para>The probe reads the data, not <c>collection_log</c> SUCCESS runs. <c>query_stats</c> is periodic, so an empty history means nobody
    /// looked. An edge table (blocking, deadlocks) would need the opposite, because zero rows is healthy there.</para>
    /// <para>The third branch: the window has captures and every one recorded zero executions. That is an idle server, so widening the window would be wrong advice.</para>
    /// </summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, string serverName, int serverId, DateTime start, DateTime end, int hours_back,
        McpWindowNotice notice, DatabaseFilter databaseFilter, bool heldInRollup, CancellationToken cancellationToken)
    {
        /* #10212: the engine gate first (permanent outranks fixable). Lite's twin does the same. */
        if (await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "query_stats", cancellationToken) is { } engineGap)
        {
            return engineGap;
        }

        var (hasAny, hasInWindow) = await DarlingQueryHeatmapReader.GetCoverageAsync(postgres, serverId, start, end, cancellationToken);

        /* #10212: the collector's newest run speaks only where the window holds no measured answer. A window with captures, all of them idle,
           is measured (the answer at the end), so today's run does not replace it. The rest says nothing was measured: a named skip is
           asked before the window notice, the healthy-empty message and the unavailable text. Lite's twin. */
        if (!(hasAny && hasInWindow) && await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "query_stats", (start, end), cancellationToken) is { } precondition)
        {
            return precondition;
        }

        /* #12963: the collector stored rows in the window and none is left, so the window was purged. Asked before the two sentences below,
           which would say nothing was collected. */
        if (!hasInWindow && await DarlingMcpWindowNotice.NotHeldAsync(
            postgres, serverId, "query_stats", start, end, () => Task.FromResult(notice), "query stats", "the grid cannot be drawn", cancellationToken) is { } notHeld)
        {
            /* The offline sentence goes in front: the finding holds for an offline server too, and the caller learns that nothing new arrives. */
            return await DarlingServerOfflineNote.WithLeadAsync(
                McpHelpers.Status("unavailable", notHeld.Finding, notHeld.Notice.AsHints()), postgres, serverId, serverName, cancellationToken, end);
        }

        if (!hasAny)
        {
            /* #6453: nothing ever stored, but the query_stats collector's newest run completed clean: the plan cache had
               nothing to read, which collection health calls HEALTHY, so this is a true negative and not "unavailable". */
            var healthyEmpty = await DarlingRuntimePrecondition.HealthyEmptyAsync(
                postgres, serverId, serverName, "query_stats", "query stats", (start, end), cancellationToken);
            if (healthyEmpty != null)
            {
                return healthyEmpty.Envelope();
            }

            return McpHelpers.Status(
                    "unavailable",
                    $"No query stats have EVER been collected for {serverName}, so this is NOT a report of a quiet server: there is nothing to draw. query_stats is a PERIODIC table rather than an edge table: the collector writes rows every cycle for whatever is in the plan cache, so an empty history means nobody looked. Check get_collection_health for this server.");
        }

        if (!hasInWindow)
        {
            /* #7459: this answer says unavailable now, which the caller's EmptyAsync leaves as it is, so the offline check is asked here. */
            return await DarlingServerOfflineNote.UnavailableOrEmptyAsync(postgres, serverId, serverName, end, McpHelpers.Status(
                "unavailable",
                $"{serverName} has query stats from outside this window but nothing collected {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so the grid has no columns rather than no hot cells. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                notice.AsHints()), cancellationToken);
        }

        if (!notice.IsUnavailable)
        {
            notice = notice.Judged(await DarlingMcpWindowNotice.JudgeHeldAsync(postgres, serverId, "query_stats", start, end, heldInRollup, cancellationToken), end);
        }

        /* #12948: a filtered answer keeps its own sentence, and the part of the range nobody watched is said after it. */
        var unwatched = notice.WatchSentence is { } sentence ? " " + sentence : "";
        return McpHelpers.Status(
            "empty",
            McpHelpers.QuietUnlessCut(
                /* A database_name filter is exempt: the coverage probe is unfiltered, so a filtered empty grid may be the filter and
                   not the window, and the covered sentence is the one that says so. */
                notice.WindowTruncated && databaseFilter.IsAll, notice.EffectiveStart,
                factual: $"Query stats WERE collected for {serverName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, but no capture recorded an execution: every row carried a zero execution delta, so nothing lands on the grid",
                coveredClaim: (databaseFilter.Names.Count > 1
                    ? ". A server that is up and idle looks exactly like this, and so does a filter on the chosen databases matching nothing collected."
                    : ". A server that is up and idle looks exactly like this, and so does a database_name filter matching nothing collected.") + unwatched,
                tail: " Delta-based collection also needs a SECOND cycle before the first non-zero row exists.",
                note: notice.WatchSentence),
            notice.AsHints());
    }
}
