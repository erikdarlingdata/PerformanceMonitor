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
    /// <summary>
    /// The empty-read sentence for the fleet sentinel's log (#3399). Maintenance passes run on a fixed cadence, so a window wider than the
    /// cadence with no row means a pass stopped, not "genuinely quiet". The filtered sentence avoids <c>get_collection_health</c>, which never
    /// lists these names. Pure, so all three branches pin without a store.
    /// </summary>
    internal static (string State, string Message) FleetMaintenanceLogMiss(
        bool everRecorded,
        string? collectorName,
        double? minDurationMs,
        int hoursBack,
        string? status = null)
    {
        var hours = hoursBack.ToString(CultureInfo.InvariantCulture);

        if (!everRecorded)
        {
            return ("unavailable",
                "No fleet-maintenance run-records have EVER been recorded. Both passes write one on their "
                + "FIRST pass after the service starts (data_retention for the daily purge, "
                + "oversized_plan_sweep for the fifteen-minute oversized-plan backlog drain), so this is a service "
                + "that has not completed a maintenance pass, not an empty window. Check that the service is "
                + "running, and check its log: these writes are failure-isolated and report at Debug.");
        }

        var cadence =
            "The passes run on a FIXED cadence (every fifteen minutes for oversized_plan_sweep, daily for data_retention) "
            + "and every tick writes a row whatever it found, including one that found nothing to do. So an "
            + "absent row over a window wider than the cadence means the pass did not RUN, which is the "
            + "reading these rows exist for. Do NOT check get_collection_health for these names: it is scoped "
            + "to monitored servers and lists neither of them.";

        /* #3869 joins this gate rather than only the server-shaped one below: the maintenance passes write
           SUCCESS and WARNING (a pass whose tables partly failed), so a status filter is a real question to
           ask of this population, and an unnamed filter here would let the cadence sentence claim the pass
           did not RUN when it ran and merely did not match. */
        if (!string.IsNullOrWhiteSpace(collectorName) || minDurationMs is not null || !string.IsNullOrWhiteSpace(status))
        {
            return ("empty",
                $"No fleet-maintenance run-records {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))} matched "
                + $"{McpHelpers.DescribeCollectionLogFilters(collectorName, minDurationMs, status)}. "
                + cadence);
        }

        return ("empty",
            $"No fleet-maintenance run-records at all {McpHelpers.InTheLast(CountText.Plural(hoursBack, "hour"))}. " + cadence);
    }

    /// <summary>
    /// #4198: error_message is this tool's one wide field (<c>DarlingObservability.LogCollectionAsync</c> caps it at 4000 characters), so each
    /// row previews it to this length unless <c>full_text: true</c>. It also covers the (fleet) sentinel's SUCCESS rows, which carry counts.
    /// </summary>
    internal const int ErrorMessagePreviewLength = 500;

    /// <summary>#4198: output_finding's preview length in PartialCollectionHealthRow, shorter than <see cref="ErrorMessagePreviewLength"/>
    /// because it previews a template sentence (FormatOutputFinding) and was the dominant cost on a fixture where every row needs a look.
    /// Field for field Lite's twin.</summary>
    internal const int OutputFindingPreviewLength = 200;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_collection_log"), Description("Raw per-run collector log: duration split into monitored-server and store-write time, rows, status, error. NEWEST FIRST by default; min_duration_ms flips it to SLOWEST FIRST, ranked by cost. hours_back is the ask; oldest/newest_returned_collection_time bound what you actually got, under a min_duration_ms floor that is the cost-ranked sample's age, not reach. Filters apply before the cap; truncated/run_count reflect matches. status is the failure filter: an unknown value is refused, never silently empty. get_collection_health is the rollup; this is the underlying runs. <<GUIDE>> Gets the RAW per-run collection log for a server, NEWEST FIRST by default and SLOWEST FIRST whenever min_duration_ms is supplied: one row per collector run with its total duration, the part spent querying the monitored server, the part spent writing to the store, rows collected, status and any error. error_message is a preview by default (ErrorMessagePreviewLength characters, error_message_truncated marks a cut); full_text returns it whole. get_collection_health rolls seven days of these into a per-collector verdict; this is the underlying runs, which is what you need when the rollup says healthy and collection still looks wrong, or when you want to see what a collector was doing during a specific incident window. READ THE PAGE-SPAN FIELDS BEFORE CONCLUDING ANYTHING FROM THE ROWS. hours_back is the span you ASKED for; oldest_returned_collection_time and newest_returned_collection_time bound the page you GOT, and on a busy fleet those are wildly different, roughly 500 log rows a minute across 50 servers means a 24-hour request at the 200-row default is satisfied by about the last 25 seconds of activity. truncated says the cap bit; the two timestamps say what the page holds. THE TWO FIELDS MEAN DIFFERENT THINGS UNDER THE TWO ORDERINGS and the difference matters: under the default newest-first ordering the page is a contiguous slice of the window's tail, so oldest_returned_collection_time IS how far back this read reached; under a min_duration_ms floor the page is a cost-RANKED sample drawn from the whole window, so it tells you how old the slowest matching runs are and NOTHING about reach. Read order to know which you have. Neither field is a window floor: nothing here probes for the oldest row the window could have held. A read whose newest and oldest are seconds apart has told you nothing about the window you named, and raising limit does NOT fix it under the default ordering because the slow runs are not the recent ones: min_duration_ms is the knob for that, because supplying it ranks by duration instead of by time. All THREE filters are applied in SQL, BEFORE the cap, so truncated and run_count describe the MATCHING rows rather than the unfiltered window. order names which ordering you got, so a caller never has to infer it from the filters it sent. status IS THE FAILURE-HUNTING FILTER and the reason to reach for this tool during an incident: 'show me the failures' is the most common question asked of this log, and without it a caller pages the newest-first tail eyeballing status, which the page-span contract above explains cannot work, because a 200-row page on a busy fleet covers seconds and raising limit does not reach a failure that happened twenty minutes ago. Pass one of SUCCESS, ANALYZED, SKIPPED, YIELDED, ABANDONED, ERROR, PERMISSIONS, EXTENSION_MISSING, SESSION_MISSING, WARNING (case-insensitive); an unknown value is REFUSED and the refusal names the whole set, rather than being applied as an equality filter that returns an empty page a caller would read as 'no failures'. get_collection_health is not this question's answer either: it carries one last_error per collector over a seven-day rollup, not the runs, their timestamps or their sequence, which is what says whether every collector failed at 03:41 or one collector failed all night. A status filter changes the page from a contiguous tail to a filtered one, so read the two page-span timestamps the same way you would under a duration floor. The filter you sent is echoed back as status_filter (not status, which on an empty result is the miss word instead), in the stored UPPERCASE spelling whatever case you sent. Also carries the phase decomposition where the run recorded one, as nested blocks that are null when the run took a path that does not report them, and a row carries at most ONE family. Server-scoped collectors fill sql_phases (open_ms, drain_ms, other_ms which is derived, watermark_ms) and drain (rows_read, bytes_read, last_read_ms, target_session_id). Per-database collectors that perform a deferred plan or statement-text fetch instead fill plan_fetch and/or text_fetch, each carrying probe_ms, target_ms, write_ms, ids_attempted and probe_ids summed across that run's databases. sweep_peer_max_ms is flat and present on every row: it is the slowest peer collector in the same sweep, the denominator for asking whether a slow run was slow alone or the whole sweep was. A null block means the run took the other path, not that the phase was free: most runs perform no deferred fetch at all. Divide target_ms by ids_attempted for the per-id target cost, probe_ms by probe_ids for the per-reference probe cost. Read sql_duration_ms on a fetching collector with care: it is NOT purely target-side there. The deferred fetches run inside the driver's per-item SQL stopwatch and each one round-trips the MONITORING STORE to decide what plan XML and statement text are already held before writing back what came off the target, so the store's probe and write are billed to the column documented as the monitored server's. Where this was measured, the probe is the largest single term in both fetches (55.4% of plan_fetch and 80.6% of text_fetch), and on one production run it was 107,334 ms of a 124,972 ms sql_duration_ms, 86%, against a plan-plus-text target time of 6,494 ms. sql_store_ms is that store share, derived from the two fetch blocks (probe_ms + write_ms of each) and null when no fetch ran. It is a FLOOR, not the whole: the per-item watermark refresh is also a store read inside the same stopwatch, the enumerated path records no watermark_ms, and that component is stored nowhere, so sql_duration_ms minus sql_store_ms is an UPPER bound on target-side time rather than the target-side time. store_duration_ms is not where the probe went either: it is the binary COPY of the collected rows and nothing else. Do NOT conclude a monitored server is slow from a large sql_duration_ms on query_store without reading sql_store_ms beside it. THE RESERVED server_name (fleet) READS THE FLEET-MAINTENANCE RUN-RECORDS instead of a monitored server's collector runs: the passes that iterate the whole fleet have no one server to attribute a run to, so they log under a sentinel that is not in the server list, data_retention for the daily purge, oversized_plan_sweep for the fifteen-minute oversized-plan backlog drain. Read those rows by their ABSENCE as much as their contents: every tick writes one whatever it found, including a tick that found an empty backlog and captured nothing, so rows_collected = 0 means the pass ran and had nothing to fetch while a MISSING row past the pass's cadence means the pass did not run at all. That is the only way to tell those two apart. error_message carries the tick's counts on a SUCCESS row (servers swept, plans claimed, captured, expired, fetch failures); sql_duration_ms is the time inside the monitored-server fetches and store_duration_ms the rest of the tick. These rows are excluded from get_collection_health and from get_fleet_overview by design: they are maintenance passes, not collectors, so a per-server staleness ladder does not apply to them. Five parameters carry more guidance than their 200-character cap allows; the rest of each below. collector_name: A name this server has never run returns the no-matches status rather than a quiet-window one. min_duration_ms: Applied in SQL before the cap. 0 is a real value: it admits every run and is how you ask for the whole window ranked by cost. A negative is refused. Omit for no floor and newest-first order. status: THE FAILURE FILTER, 'show me the failures' is what this log exists to answer, and paging the newest-first tail cannot reach a failure that is not recent. The value is matched case-insensitively against the log's own stored vocabulary; ANALYZED is the scheduled analysis pass's own row, which only Darling writes. An unknown value is REFUSED, naming the accepted set, rather than applied as a filter that matches nothing. Omit for every status. server_name: Omitted, blank, or \"*\" reads the WHOLE FLEET (every enabled server's runs, merged and ranked together, each row carrying server_name) instead of one server; this is different from the reserved name (fleet), which still reads the fleet-MAINTENANCE run-records and still requires being named exactly. limit: Default McpResponseBudget.CollectionLogPerServerDefaultLimit (58) for one server (sized so a default call stays under the shared response-size target on the wider SQL Server-target row shape). The fleet-wide form (server_name omitted or \"*\") defaults instead to McpResponseBudget.CollectionLogFleetDefaultLimit, sized the same way; pass limit explicitly for more rows either way. read_source: a Query Store run that read a replica carries where its rows came from, for example \"replica 12, primary 2\"; absent on every other run." + McpHelpers.UtcStampsDescription)]
    public static Task<string> GetCollectionLog(
        NpgsqlDataSource postgres,
        [Description("Server name or display name. Omit or pass \"*\" for the WHOLE FLEET (every enabled server's runs, merged; see tool guide): differs from the reserved name (fleet).")] string? server_name = null,
        [Description("Hours of history. Default 24. No upper bound (this read exists to look further back than the 168-hour reads allow); a negative or zero value is refused rather than read as its absolute value.")] [HoursBackLimit(HoursBackLimitAttribute.None)] int hours_back = 24,
        [Description("Maximum rows to return, applied after the filters. Default 58 for one server; the fleet-wide form (server_name omitted or \"*\") defaults lower: see tool guide.")] int? limit = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        /*
            APPENDED after as_of rather than grouped beside `limit`, and this is not tidiness deferred.
            as_of is `string?` and collector_name is `string?`, so a C# call site passing the anchor
            POSITIONALLY -- which one shipped test does -- would silently rebind it to the collector filter
            and compile without a word. The read would then refuse to match any collector and return the
            no-matches status for a call that asked about a past incident: a silently-different answer, which
            is the failure class these filters were added to remove. MCP invokes by name, so the position
            costs a client nothing; a positional C# caller is the only observer, and appending is what keeps
            every existing one meaning what it already meant.
        */
        [Description("Limit to one collector, matched EXACTLY (query_store, plan_correction, wait_stats, the names get_collection_health lists). Omit for every collector.")] string? collector_name = null,
        [Description("Return only runs whose total duration_ms is at or above this floor, AND rank the page SLOWEST FIRST rather than newest first: a floor under newest-first ordering still cannot reach the tail.")] double? min_duration_ms = null,
        /*
            #3869, APPENDED for the reason collector_name was: every filter joins the end of this list so no
            positional C# caller changes meaning. This one is the log's own stored vocabulary, so it is a
            ValidateChoice parameter rather than free text.
        */
        [Description("Limit to runs with this status (case-insensitive): SUCCESS, ANALYZED, SKIPPED, YIELDED, ABANDONED, ERROR, PERMISSIONS, EXTENSION_MISSING, SESSION_MISSING, WARNING.")] string? status = null,
        /*
            #4198, APPENDED for the reason collector_name and status were: every filter joins the end of
            this list so no positional C# caller changes meaning. error_message is the tool's one wide
            field (up to 4000 characters at write time, DarlingObservability.LogCollectionAsync's own
            ceiling) and is previewed at default the same shape get_store_query_stats already uses for
            full_text.
        */
        [Description("Return each run's error_message in full instead of a preview. Default false.")] bool full_text = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default) =>
        GetCollectionLog(postgres, server_name, hours_back, limit, as_of, collector_name, min_duration_ms, status, full_text, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>The same read under a caller's reply budget. The web passes null and keeps every row it asked for.</summary>
    internal static async Task<string> GetCollectionLog(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        int? limit,
        string? as_of,
        string? collector_name,
        double? min_duration_ms,
        string? status,
        bool full_text,
        ILogger? logger,
        int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        /* #4199: server_name OMITTED, blank, or "*" means the WHOLE FLEET rather than "auto-select the
           lone server" or "which server did you mean" -- the read whose subject is the log itself is also
           the one whose most common fleet-shaped question ("which servers' runs of collector X were slow
           this hour") has no single server to name, and today costs one call per server. Checked BEFORE
           the resolve below and deliberately NOT built into DarlingServerResolver: every other tool's
           omitted name still means "the one server, or tell me which", and only this read's omission gets
           a fleet-wide reading. The (fleet) SENTINEL is a different, explicit ask -- the fleet-MAINTENANCE
           run-records, not a fleet-wide page of every server's ordinary runs -- so it is untouched by this
           check and falls through to the resolve below exactly as it always has. */
        if (string.IsNullOrWhiteSpace(server_name) || server_name.Trim() == "*")
        {
            return await GetCollectionLogFleetAsync(
                postgres, hours_back, limit ?? McpResponseBudget.CollectionLogFleetDefaultLimit,
                as_of, collector_name, min_duration_ms, status, responseByteBudget, cancellationToken);
        }

        /* limit is nullable so the fleet branch above and this per-server branch can default it
           differently (#4199 wants a smaller fleet-wide default; #4198 sizes the per-server default
           against the wider of the two target-kind row shapes — see CollectionLogPerServerDefaultLimit)
           — a caller omitting the argument is otherwise indistinguishable from one passing the C#
           default explicitly. Resolved once, here, so everything below reads one concrete int exactly
           as it did before this became nullable. */
        var effectiveLimit = limit ?? McpResponseBudget.CollectionLogPerServerDefaultLimit;

        /* The SENTINEL-AWARE resolve, and this read is the only one that takes it (#3399): its subject is
           the log itself, so the fleet-maintenance run-records have to be nameable here or they answer
           nothing. Every other tool keeps the registry-only resolve, where "(fleet)" is correctly a miss. */
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorWithFleetSentinelAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* The shared row-cap contract every sibling read uses: rejects out of range rather than
           silently clamping, so a caller asking for 5000 is told no instead of quietly given 1000. */
        var invalidLimit = McpHelpers.ValidateTop(effectiveLimit);
        if (invalidLimit != null) return invalidLimit;

        /* Same contract for the floor, and for the same reason one step further on: supplying it also
           switches the ORDERING, so a negative quietly read as "no floor" would hand back a
           duration-ranked full page with nothing to say the filter was ignored. */
        var invalidFloor = McpHelpers.ValidateMinMs(min_duration_ms, "min_duration_ms");
        if (invalidFloor != null) return invalidFloor;

        /*
            #3869: the status VALUE is validated as loudly as #3870 makes an unknown ARGUMENT NAME a hard
            error, and deliberately so — the two halves of the same promise. An unknown key and an unknown
            value are the same caller mistake seen from two angles, and the quiet failure mode is identical:
            a read that looks like it answered. An equality filter on a misspelled status returns an empty
            page, and on THIS tool that page reads as "no failures in the window" — the single most
            dangerous false negative this surface can produce, since the caller asked the question during an
            incident. So the closed set is refused by name rather than applied, following #3541 A13's
            get_analysis_facts ruling, and the refusal prints the whole vocabulary because a caller cannot
            otherwise discover a set the store's writers define.
        */
        var invalidStatus = McpHelpers.ValidateChoice(
            status, CollectionLogStatuses, "status");
        if (invalidStatus != null) return invalidStatus;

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

            /* Over-fetch by one so truncation is OBSERVED rather than inferred. Comparing count to the
               cap cannot tell a window holding exactly `limit` runs from one holding more, and this
               read's whole premise is that the cap announces itself instead of being guessed at.

               The filters go INTO the read, so the over-fetch is of the FILTERED set and `truncated`
               keeps meaning "more rows match than you were given". Filtering the returned page instead
               would make it mean "more rows were in the window", which is a different sentence under the
               same field name. */
            var rows = await DarlingDataReader.GetCollectionLogAsync(
                postgres, resolved.ServerId, start, end, effectiveLimit + 1, collector_name, min_duration_ms, status, cancellationToken);
            var truncated = rows.Count > effectiveLimit;
            if (truncated) rows = rows.Take(effectiveLimit).ToList();
            /* #8571: runs_total is the runs that matched the filters in the window, not the page the limit left. Counted only when the over-fetch saw
               more than the limit; a page that is not cut holds every match. */
            long matchingRuns = rows.Count;
            if (truncated)
            {
                matchingRuns = Math.Max(rows.Count, await DarlingDataReader.CountCollectionLogAsync(
                    postgres, resolved.ServerId, start, end, collector_name, min_duration_ms, status, cancellationToken));
            }

            /* #4966: where the LOG's coverage of the window starts, in the three keys every window-floor tool writes. The probe reads
               the log whole (DataWindowFloor.Source.ForCollectionLog) and ignores collector_name, min_duration_ms and status ON
               PURPOSE: the notice says where the log starts for this server, not where one filter's matches do, and a quiet collector
               inside a covered window is the filtered answer's own sentence. An answer with rows over a window of 90 minutes or less
               needs no probe; an empty one is always probed. The fleet form carries no notice (no one server's start exists for it),
               and neither do the unavailable answer or the fleet-maintenance sentinel (not a registered server). */
            var rowCount = rows.Count;
            Task<McpWindowNotice> ReadNoticeAsync() => DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, DataWindowFloor.Source.ForCollectionLog(), resolved.ServerName, start, end, cancellationToken),
                start, end, "collection_log", emptyAnswer: rowCount == 0, logger: logger, cancellationToken: cancellationToken);

            var filtered = !string.IsNullOrWhiteSpace(collector_name)
                || min_duration_ms is not null
                || !string.IsNullOrWhiteSpace(status);

            if (rows.Count == 0)
            {
                /*
                    Zero rows is now THREE completely different facts and they need different answers.
                    A server that has collected before and simply did nothing in THIS window is a
                    true negative -- the caller narrowed to a quiet period, and widening the window
                    is the move. A server with no log rows at all has never collected, which is a
                    fault, and telling that caller "nothing in the last 24 hours" would send them
                    off widening a window that will never fill. So we ask which one it is rather
                    than emitting one sentence that is true of both.

                    The third is a filter that matched nothing, and it is the one that would have been
                    filed as a defect the day after the filters shipped: a misspelled collector_name or a
                    floor above every run in the window reaches the same zero, and the quiet-window
                    sentence would then assert the window is quiet on a read that never looked at the
                    whole window. It also names the filters back, because the caller cannot otherwise tell
                    a rejected value from an honestly empty match.

                    THE NEVER-COLLECTED CHECK COMES FIRST, ahead of the filter branch, and the order is the
                    whole correctness of this block. A fault outranks a miss: on a server that has never
                    collected, "the filters were applied, so unfiltered runs may well exist -- drop them to
                    see what the window holds" is FALSE, and it sends the caller to widen and unfilter a
                    window that will never fill. That is the same defect the two original branches exist to
                    prevent, reintroduced by the branch added to prevent it -- so the filters can only ever
                    narrow the answer given to a server that HAS collected. It costs one LIMIT 1 probe on a
                    path that already returned no rows.
                */
                var everCollected = await DarlingDataReader.HasAnyCollectionLogAsync(postgres, resolved.ServerId, cancellationToken);

                /* The sentinel gets its OWN three sentences, ahead of the server-shaped ones, because all
                   three of those are false about a maintenance pass — and one is false in the reassuring
                   direction on exactly the question this population exists to answer. See
                   FleetMaintenanceLogMiss. The server branches below are untouched. */
                if (resolved.ServerId == DarlingObservability.FleetServerId)
                {
                    var (state, text) = FleetMaintenanceLogMiss(
                        everCollected, collector_name, min_duration_ms, hours_back, status);

                    return McpHelpers.Status(state, text);
                }

                if (!everCollected)
                {
                    return await DarlingServerOfflineNote.OrAddedAfterRangeAsync(postgres, resolved.ServerId, start, end, McpHelpers.Status(
                        "unavailable",
                        $"No collector runs have EVER been recorded for {resolved.DisplayName}. This is not an empty window: collection has not run at all for this server. Check that the service is running and that the server is enabled for collection; get_collection_health will be equally empty until it does."), cancellationToken);
                }

                /* #12948: a window with no logged run of any collector was not watched, whatever the filters were. */
                var windowHoldsRuns = filtered && await DarlingDataReader.CountCollectionLogAsync(
                    postgres, resolved.ServerId, start, end, null, null, null, cancellationToken) > 0;

                if (windowHoldsRuns)
                {
                    var filteredNotice = await ReadNoticeAsync();
                    return McpHelpers.Status(
                        "empty",
                        $"No collector runs on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} matched {McpHelpers.DescribeCollectionLogFilters(collector_name, min_duration_ms, status)}. This says nothing about the window as a whole: the filters were applied, so unfiltered runs may well exist. Drop them to see what the window holds, and check collector_name against the names get_collection_health lists, since it is matched exactly.", filteredNotice.AsHints());
                }

                var emptyNotice = DarlingMcpWindowNotice.Build(null, start, "collection_log", emptyAnswer: true) with { WindowState = "not_held" };
                return await DarlingServerOfflineNote.OrAddedAfterRangeAsync(postgres, resolved.ServerId, start, end, McpHelpers.WatchedStatus(McpHelpers.Status(
                    "empty",
                    emptyNotice.QuietUnlessCut(
                        factual: $"No collector runs recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                        coveredClaim: "."),
                    emptyNotice.AsHints())), cancellationToken);
            }

            var result = rows.Select(r => new
            {
                collector = r.CollectorName,
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                duration_ms = r.DurationMs is null ? (double?)null : Math.Round(r.DurationMs.Value, 0),
                /*
                    The split matters more than the total. A collector slow because the monitored
                    server is slow needs work on that server; one slow because the store is slow
                    needs work here. The total alone cannot tell those apart, and it is the
                    question people actually ask of this log.

                    #3192: and on the ENUMERATED path that split does not fall where these two columns
                    put it. sql_duration_ms is the driver's per-item stopwatch, which wraps the whole
                    readItem closure -- and for query_store that closure round-trips the STORE to decide
                    what plan XML and statement text are already held, then writes back what came off the
                    target. So the store's probe and write are billed to the target's column, and on this
                    fleet the probe is the largest single term in both fetches (55.4% of plan_fetch, 80.6%
                    of text_fetch; 107,334 of a 124,972 ms run). store_duration_ms is NOT where that time
                    went either -- it is the binary COPY of the collected rows and nothing else, which is
                    the measurement ServiceCommandDeadlines derives the COPY deadline from.

                    So sql_store_ms names it instead, derived from the fetch blocks below rather than
                    stored (the SqlOtherMs / #2859 rule), which also makes it RETROACTIVE to every row
                    written since V110 instead of only to rows written after this change. Deliberately
                    NOT a correction applied to sql_duration_ms itself: that column feeds
                    collect.collector_cost, a 90-day hourly series that carries no phase split and is
                    written from an in-memory accumulator rather than re-aggregated from this table, so
                    the past could not be corrected to match and a re-based column would make the series
                    a step function across the deploy -- under a self-alert whose baseline window is 14
                    days. The number stays; the attribution arrives beside it.
                */
                sql_duration_ms = r.SqlDurationMs is null ? (double?)null : Math.Round(r.SqlDurationMs.Value, 0),
                store_duration_ms = r.StoreDurationMs is null ? (double?)null : Math.Round(r.StoreDurationMs.Value, 0),
                /* Flat and nullable rather than inside a block, like sweep_peer_max_ms: it decomposes
                   sql_duration_ms (the sql_ prefix carries that, V108's convention) and belongs to neither
                   fetch half, being the sum of both halves' store terms. NULL means no deferred fetch ran,
                   so nothing is attributable -- never "the store share was zero". */
                sql_store_ms = r.SqlStoreMs is null ? (double?)null : Math.Round(r.SqlStoreMs.Value, 0),
                rows_collected = r.RowsCollected,
                status = r.Status,
                /* #4198: a preview by default — see ErrorMessagePreviewLength's doc comment above this
                   method — with full_text opting back into the whole (up to 4000-character) field. */
                /* #7416: the stored column holds a SUCCESS run's note ("shred gated: 1"), not an error. error_message is the error of a run
                   that did not succeed, and the note of a successful run is run_note, so a reader never takes a note for an error. */
                error_message = full_text ? CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage) : McpHelpers.Truncate(CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage), ErrorMessagePreviewLength),
                error_message_truncated = !full_text && CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage) is { } errText && errText.Length > ErrorMessagePreviewLength,
                run_note = full_text ? CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage) : McpHelpers.Truncate(CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage), ErrorMessagePreviewLength),
                run_note_truncated = !full_text && CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage) is { } noteText && noteText.Length > ErrorMessagePreviewLength,
                /*
                    The phase decomposition, emitted here rather than only SELECTed because persisting a
                    column nothing reports is half a feature. V108 and V109 both widened CollectionLogSql
                    and CollectionLogEntry and stopped: the eight columns below were read off the row into
                    the record and dropped on the floor by this projection, so the only way to them was psql
                    on the monitoring box -- the exact reachability problem V108 was filed to fix. Found
                    while adding V110's ten (#2860) and fixed in the same pass, because a projection
                    carrying the fetch split but not the open/drain one would read as "the server-scoped
                    split is not stored".

                    GROUPED into blocks that collapse to a single null, rather than nineteen flat fields.
                    That is a measurement, not a preference: flat, a 200-row read went from 41,221 to
                    138,481 characters -- 3.36x, ~97KB of it the literal text "null" -- because a row
                    carries at most ONE of these blocks and most carry none. The nesting is not arbitrary
                    either: it is exactly the mutual exclusivity, which was previously only a comment. The
                    open/drain figures come from the SERVER-scoped path, the fetch figures from the
                    ENUMERATED one which never sets V108's measured flag and is the only path performing a
                    deferred fetch, so a null block means "this run took the other path" and NULL
                    throughout is the ordinary case rather than a fault.

                    sweep_peer_max_ms deliberately stays FLAT: V109 records it on every row on purpose,
                    because a ratio needs a denominator drawn from ordinary bodies rather than only from
                    failures, so it is not part of any conditional block and grouping it would imply it
                    shares their fate.
                */
                sql_phases = r.SqlOpenMs is null && r.SqlDrainMs is null && r.WatermarkMs is null ? null : new
                {
                    open_ms = r.SqlOpenMs is null ? (double?)null : Math.Round(r.SqlOpenMs.Value, 0),
                    drain_ms = r.SqlDrainMs is null ? (double?)null : Math.Round(r.SqlDrainMs.Value, 0),
                    /* Derived, not stored -- V108 keeps no other_ms column so the terms cannot drift from
                       the parent they decompose. Reported because a large residual is itself the finding:
                       it means the cost sits in our own code between the phases, in neither database. */
                    other_ms = r.SqlOtherMs is null ? (double?)null : Math.Round(r.SqlOtherMs.Value, 0),
                    watermark_ms = r.WatermarkMs is null ? (double?)null : Math.Round(r.WatermarkMs.Value, 0),
                },
                /* V109: what the drain DELIVERED, as against what the run STORED. rows_collected above is 0
                   for every abandoned cycle by definition, so it could never separate a target that sent
                   nothing from one that sent rows and went silent. */
                drain = r.DrainRowsRead is null && r.DrainBytesRead is null
                        && r.DrainLastReadMs is null && r.TargetSessionId is null ? null : new
                {
                    rows_read = r.DrainRowsRead,
                    bytes_read = r.DrainBytesRead,
                    last_read_ms = r.DrainLastReadMs is null ? (double?)null : Math.Round(r.DrainLastReadMs.Value, 0),
                    target_session_id = r.TargetSessionId,
                },
                sweep_peer_max_ms = r.SweepPeerMaxMs is null ? (double?)null : Math.Round(r.SweepPeerMaxMs.Value, 0),
                /*
                    V110 (#2860): the deferred plan/text fetch split, SUMMED across the run's fan-out. The
                    store probe is the largest single term on this fleet -- 55.4% of plan_fetch and 80.6% of
                    text_fetch measured over 38h -- which inverts the shape the sub-split was originally
                    written against, so getting it in front of a reader is the whole point.

                    Two blocks rather than one, because the halves are independently nullable: a run that
                    fetched text but no plans has one block and not the other, matching how the log line
                    emits its two sub-lines. Emitted raw rather than pre-divided into ms-per-id -- the rates
                    are what the counts are for, but there are three useful ones over these five figures (ms
                    per attempted id, ms per probed reference, and attempted / probed, which is the #2902
                    backlog signal), and blessing one here would hide the other two.
                */
                plan_fetch = r.PlanFetchProbeMs is null ? null : new
                {
                    probe_ms = Math.Round(r.PlanFetchProbeMs.Value, 0),
                    target_ms = r.PlanFetchTargetMs is null ? (double?)null : Math.Round(r.PlanFetchTargetMs.Value, 0),
                    write_ms = r.PlanFetchWriteMs is null ? (double?)null : Math.Round(r.PlanFetchWriteMs.Value, 0),
                    ids_attempted = r.PlanFetchIdsAttempted,
                    probe_ids = r.PlanFetchProbeIds,
                },
                text_fetch = r.TextFetchProbeMs is null ? null : new
                {
                    probe_ms = Math.Round(r.TextFetchProbeMs.Value, 0),
                    target_ms = r.TextFetchTargetMs is null ? (double?)null : Math.Round(r.TextFetchTargetMs.Value, 0),
                    write_ms = r.TextFetchWriteMs is null ? (double?)null : Math.Round(r.TextFetchWriteMs.Value, 0),
                    ids_attempted = r.TextFetchIdsAttempted,
                    probe_ids = r.TextFetchProbeIds,
                },
            });

            var notice = await ReadNoticeAsync();
            /* #6180: a large limit (1000 measured at 70-86 KB) passes the shared response target, so the reply is built per page
               size and the newest-first (or slowest-first) prefix that fits is served: whole runs only, with the page fields
               (run_count, the returned-time span, truncated) describing the page actually served. */
            var runRows = result.ToList();
            string LogReply(int pageCount)
            {
            var pageRows = rows.Take(pageCount).ToList();
            var cut = pageCount < rows.Count;
            var payload = new
            {
                server = resolved.DisplayName,
                /* The span REQUESTED. Kept under its shipped name, and no longer the only span reported --
                   see the two timestamps below. */
                hours_back = hours_back,
                /* #4966: the window floor, right after hours_back. No effective_hours_back: this payload carries a page `truncated`, and
                   the census holds that key apart from the window floor, so the reach is the instant. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5735, twin of Lite's #5731: a collector RUN is a row a collector wrote. The log page also shows the loop's own
                   collection_cycle/SKIPPED rows (CollectionCycleRow: a late cycle's skipped slots; filterable with status = SKIPPED),
                   which are not runs, so they are counted in skipped_cycle_rows and not here. #5824: nor is the analysis pass's
                   analysis_pass row, which the page shows and neither count holds. The returned-time span fields below
                   describe the PAGE, cycle rows included. */
                run_count = pageRows.Count(r => CollectionCycleRow.IsCollectorRun(r.CollectorName)),
                skipped_cycle_rows = pageRows.Count(r => r.CollectorName == CollectionCycleRow.CollectorName),
                /* Observed by the over-fetch above, not inferred from the row count; also true when the size target cut the page. */
                truncated = truncated || cut,
                /*
                    #3287: the span this PAGE covers, beside the span requested.

                    `hours_back = 24` next to `truncated = true` told a caller the cap bit and then showed
                    them the 24 hours as if that were the window -- an instrument reporting a span it did
                    not measure. On the production fleet a 24-hour request at the default cap is satisfied
                    by roughly the last 25 SECONDS of activity, and nothing in the payload said so, which
                    is how a 114,331 ms run went unfound behind a page whose maximum was 19,064 ms.

                    The _returned_ in these names is load-bearing and is the whole reason the unqualified
                    spellings are not used. (Not written out here: a pin forbids them across this file, and
                    a correction that names what it corrected would be the one occurrence that defeats it.)
                    Under the DEFAULT ordering the page is a contiguous slice of the window's tail, so its
                    oldest row IS how far back the read reached -- the #3287 figure. Under a duration floor
                    it is a cost-RANKED sample drawn from the whole window, so its oldest row says how old
                    the slowest runs happen to be and says NOTHING about reach. The same trap
                    holds for get_query_store_top, where the rows are ALWAYS
                    cost-ranked and the window therefore has to come from a bounded probe; here the rows are
                    reach under one ordering and a sample under the other, so the field NAMES what it is and
                    the tool description says which case is which, rather than one number quietly meaning
                    two things depending on a parameter the caller may not have sent.

                    Both ends, not just the oldest, because under either ordering the newest row is not
                    necessarily recent (an as_of anchor or a stalled collector both move it), so a caller
                    cannot bound the page from the oldest alone.

                    Computed over the rows rather than from rows[0] / rows[^1]: those are the same thing
                    only under time ordering, and the ranked page would silently report the wrong ends
                    while the time-ordered test kept passing.
                */
                /* #4966: where the page's rows stop describes the window it covers, so it prints like effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Min(r => r.CollectionTime)),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Max(r => r.CollectionTime)),
                /* Which ordering the page actually came back in. Stated rather than left to be inferred
                   from whether min_duration_ms was sent, because the first sentence of this tool's
                   description is the only other place that coupling is written down. */
                order = min_duration_ms is null
                    ? McpHelpers.CollectionLogOrderNewestFirst
                    : McpHelpers.CollectionLogOrderSlowestFirst,
                /* Echoed back so the filters that produced this page are on the page. run_count and
                   truncated describe the MATCHING rows, and that sentence is unreadable without them. */
                collector_name = string.IsNullOrWhiteSpace(collector_name) ? null : collector_name.Trim(),
                min_duration_ms,
                /*
                    #3869. Echoed in the STORED spelling rather than the caller's, because the filter matched
                    case-insensitively and a page echoing "error" beside rows whose status field reads "ERROR"
                    would invite a client to compare the two and conclude the filter had not applied.

                    Spelled status_FILTER, breaking the convention its two neighbours follow of echoing a
                    filter under the parameter's own name, and the exception is the point: `status` is already
                    a key on this tool's OTHER branch, where McpHelpers.Status puts the miss word (empty /
                    unavailable). A client reading `.status` off this tool would get "empty" on a miss and
                    "ERROR" on a hit -- one key meaning two unrelated things depending on a branch, which is
                    the defect the _returned_ names and the truncated/window_truncated split were both made
                    to remove. Each ROW still carries its own `status`, where there is nothing to collide
                    with.
                */
                status_filter = string.IsNullOrWhiteSpace(status) ? null : status.Trim().ToUpperInvariant(),
                runs_returned = pageCount,
                runs_total = matchingRuns,
                size_note = cut
                    ? $"{rows.Count - pageCount} of the {CountText.Plural(rows.Count, "run")} this read selected {(rows.Count - pageCount == 1 ? "was" : "were")} left off the end to keep this answer within about 32 KB. {RestOfTheRuns(pageCount)}"
                    : null,
                runs = runRows.Take(pageCount),
            };
            var json = WithReadSource(JsonSerializer.Serialize(payload, McpHelpers.JsonOptions), pageRows.Select(r => r.ReadSource));
            return notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
            }

            /* A page with a duration floor is ranked slowest first, so moving as_of to its oldest run would skip runs. */
            string RestOfTheRuns(int kept)
            {
                McpResponseBudget.ReadOnFilter[] filters = [new("collector_name", i => rows[i].CollectorName), new("status", i => rows[i].Status)];
                return min_duration_ms is null
                    ? McpResponseBudget.ReadOnRemedy(rows.Select(r => (DateTime?)r.CollectionTime).ToList(), kept, "oldest_returned_collection_time", "runs", null, filters)
                    : McpResponseBudget.RestRemedy(kept, rows.Count, McpResponseBudget.ShorterWindows, filters);
            }

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(rows.Count, LogReply, budget).Json : LogReply(rows.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_collection_log", ex);
        }
    }

    /// <summary>
    /// #6254: adds <c>read_source</c> to the page's runs that have one, in page order. A run with none gets no key, so a page with no
    /// <c>read_source</c> is returned as it is.
    /// </summary>
    internal static string WithReadSource(string json, IEnumerable<string?> readSources) =>
        McpHelpers.WithRunsReadSource(json, readSources);

    /// <summary>
    /// The fleet-wide <see cref="GetCollectionLog"/> (#4199): server_name omitted, blank or "*". Same validations and ordering, merged across
    /// every enabled server, with a <c>server_name</c> per row instead of a single <c>server</c>.
    /// </summary>
    private static async Task<string> GetCollectionLogFleetAsync(
        NpgsqlDataSource postgres,
        int hours_back,
        int limit,
        string? as_of,
        string? collector_name,
        double? min_duration_ms,
        string? status,
        int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var invalidLimit = McpHelpers.ValidateTop(limit);
        if (invalidLimit != null) return invalidLimit;

        var invalidFloor = McpHelpers.ValidateMinMs(min_duration_ms, "min_duration_ms");
        if (invalidFloor != null) return invalidFloor;

        var invalidStatus = McpHelpers.ValidateChoice(
            status, CollectionLogStatuses, "status");
        if (invalidStatus != null) return invalidStatus;

        var anchorError = DarlingReadWindow.ValidateUncapped(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);

            /* Over-fetch by one, exactly like the per-server read, so truncated is OBSERVED across the
               merged fleet page rather than inferred. */
            var rows = await DarlingDataReader.GetCollectionLogFleetAsync(
                postgres, start, end, limit + 1, collector_name, min_duration_ms, status, cancellationToken);
            var truncated = rows.Count > limit;
            if (truncated) rows = rows.Take(limit).ToList();
            /* #8571: runs_total is the runs that matched the filters in the window across the enabled fleet, not the page the limit left.
               Counted only when the over-fetch saw more than the limit; a page that is not cut holds every match. */
            long matchingRuns = rows.Count;
            if (truncated)
            {
                matchingRuns = Math.Max(rows.Count, await DarlingDataReader.CountCollectionLogFleetAsync(
                    postgres, start, end, collector_name, min_duration_ms, status, cancellationToken));
            }

            var filtered = !string.IsNullOrWhiteSpace(collector_name)
                || min_duration_ms is not null
                || !string.IsNullOrWhiteSpace(status);

            if (rows.Count == 0)
            {
                /* Same three-way split as the per-server branch, over the whole enabled fleet instead of
                   one server: never-collected (every server newly added, or the service never started)
                   outranks a filter miss, which outranks a window with no logged run. */
                var everCollected = await DarlingDataReader.HasAnyCollectionLogFleetAsync(postgres, cancellationToken);

                if (!everCollected)
                {
                    return McpHelpers.Status(
                        "unavailable",
                        "No collector runs have EVER been recorded for any enabled server. This is not an empty window, either no server is enabled yet, or collection has not run at all. Check that the service is running and that at least one server is enabled for collection.");
                }

                if (filtered)
                {
                    return McpHelpers.Status(
                        "empty",
                        $"No collector runs fleet-wide {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} matched {McpHelpers.DescribeCollectionLogFilters(collector_name, min_duration_ms, status)}. This says nothing about the window as a whole: the filters were applied, so unfiltered runs may well exist. Drop them to see what the window holds.");
                }

                /* #12948: no logged run anywhere means no server was watched, which is the opposite of an all-clear. Lite's twin. */
                return McpHelpers.WatchedStatus(McpHelpers.Status(
                    "empty",
                    $"No collector runs recorded fleet-wide {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. At least one enabled server has collected before, but no run is logged in this window, so nothing shows that any server was watched in it: widen hours_back to find the most recent runs.",
                    new { window_state = "not_held" }));
            }

            var result = rows.Select(fr => new
            {
                /* The one field this shape adds over the per-server page: which server each merged row
                   came from. Everything else below is the per-server row verbatim, so a client that
                   already parses one page's `runs` needs only this one extra field to parse the other. */
                server_name = fr.ServerName,
                collector = fr.Entry.CollectorName,
                collection_time = McpHelpers.FormatUtcInstant(fr.Entry.CollectionTime),
                duration_ms = fr.Entry.DurationMs is null ? (double?)null : Math.Round(fr.Entry.DurationMs.Value, 0),
                sql_duration_ms = fr.Entry.SqlDurationMs is null ? (double?)null : Math.Round(fr.Entry.SqlDurationMs.Value, 0),
                store_duration_ms = fr.Entry.StoreDurationMs is null ? (double?)null : Math.Round(fr.Entry.StoreDurationMs.Value, 0),
                sql_store_ms = fr.Entry.SqlStoreMs is null ? (double?)null : Math.Round(fr.Entry.SqlStoreMs.Value, 0),
                rows_collected = fr.Entry.RowsCollected,
                status = fr.Entry.Status,
                error_message = CollectorHealthClassifier.RunError(fr.Entry.Status, fr.Entry.ErrorMessage),
                run_note = CollectorHealthClassifier.RunNote(fr.Entry.Status, fr.Entry.ErrorMessage),
                sql_phases = fr.Entry.SqlOpenMs is null && fr.Entry.SqlDrainMs is null && fr.Entry.WatermarkMs is null ? null : new
                {
                    open_ms = fr.Entry.SqlOpenMs is null ? (double?)null : Math.Round(fr.Entry.SqlOpenMs.Value, 0),
                    drain_ms = fr.Entry.SqlDrainMs is null ? (double?)null : Math.Round(fr.Entry.SqlDrainMs.Value, 0),
                    other_ms = fr.Entry.SqlOtherMs is null ? (double?)null : Math.Round(fr.Entry.SqlOtherMs.Value, 0),
                    watermark_ms = fr.Entry.WatermarkMs is null ? (double?)null : Math.Round(fr.Entry.WatermarkMs.Value, 0),
                },
                drain = fr.Entry.DrainRowsRead is null && fr.Entry.DrainBytesRead is null
                        && fr.Entry.DrainLastReadMs is null && fr.Entry.TargetSessionId is null ? null : new
                {
                    rows_read = fr.Entry.DrainRowsRead,
                    bytes_read = fr.Entry.DrainBytesRead,
                    last_read_ms = fr.Entry.DrainLastReadMs is null ? (double?)null : Math.Round(fr.Entry.DrainLastReadMs.Value, 0),
                    target_session_id = fr.Entry.TargetSessionId,
                },
                sweep_peer_max_ms = fr.Entry.SweepPeerMaxMs is null ? (double?)null : Math.Round(fr.Entry.SweepPeerMaxMs.Value, 0),
                plan_fetch = fr.Entry.PlanFetchProbeMs is null ? null : new
                {
                    probe_ms = Math.Round(fr.Entry.PlanFetchProbeMs.Value, 0),
                    target_ms = fr.Entry.PlanFetchTargetMs is null ? (double?)null : Math.Round(fr.Entry.PlanFetchTargetMs.Value, 0),
                    write_ms = fr.Entry.PlanFetchWriteMs is null ? (double?)null : Math.Round(fr.Entry.PlanFetchWriteMs.Value, 0),
                    ids_attempted = fr.Entry.PlanFetchIdsAttempted,
                    probe_ids = fr.Entry.PlanFetchProbeIds,
                },
                text_fetch = fr.Entry.TextFetchProbeMs is null ? null : new
                {
                    probe_ms = Math.Round(fr.Entry.TextFetchProbeMs.Value, 0),
                    target_ms = fr.Entry.TextFetchTargetMs is null ? (double?)null : Math.Round(fr.Entry.TextFetchTargetMs.Value, 0),
                    write_ms = fr.Entry.TextFetchWriteMs is null ? (double?)null : Math.Round(fr.Entry.TextFetchWriteMs.Value, 0),
                    ids_attempted = fr.Entry.TextFetchIdsAttempted,
                    probe_ids = fr.Entry.TextFetchProbeIds,
                },
            }).ToList();

            /* #6180: a large limit passes the shared response target, so the page is cut to the newest (or slowest) whole runs
               that fit, with the page fields describing what was served. */
            string FleetReply(int pageCount)
            {
            var pageRows = rows.Take(pageCount).ToList();
            var cut = pageCount < rows.Count;
            return WithReadSource(JsonSerializer.Serialize(new
            {
                /* No single `server`: `scope` is the fleet-form's own signal, so a client branching on
                   shape does not have to infer it from a null/absent field. */
                scope = "fleet",
                hours_back,
                /* #5735: collector runs only; the collection_cycle/SKIPPED rows the page also shows are counted apart. The analysis_pass rows are in neither count. The returned-time span fields describe the page, cycle rows included. */
                run_count = pageRows.Count(r => CollectionCycleRow.IsCollectorRun(r.Entry.CollectorName)),
                skipped_cycle_rows = pageRows.Count(r => r.Entry.CollectorName == CollectionCycleRow.CollectorName),
                truncated = truncated || cut,
                /* #4966: where the page's rows stop describes the window it covers, so it prints like effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Min(r => r.Entry.CollectionTime)),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Max(r => r.Entry.CollectionTime)),
                order = min_duration_ms is null
                    ? McpHelpers.CollectionLogOrderNewestFirst
                    : McpHelpers.CollectionLogOrderSlowestFirst,
                collector_name = string.IsNullOrWhiteSpace(collector_name) ? null : collector_name.Trim(),
                min_duration_ms,
                status_filter = string.IsNullOrWhiteSpace(status) ? null : status.Trim().ToUpperInvariant(),
                runs_returned = pageCount,
                runs_total = matchingRuns,
                size_note = cut
                    ? $"{rows.Count - pageCount} of the {CountText.Plural(rows.Count, "run")} this read selected {(rows.Count - pageCount == 1 ? "was" : "were")} left off the end to keep this answer within about 32 KB. {RestOfTheRuns(pageCount)}"
                    : null,
                runs = result.Take(pageCount),
            }, McpHelpers.JsonOptions), pageRows.Select(r => r.Entry.ReadSource));
            }

            /* A page with a duration floor is ranked slowest first, so moving as_of to its oldest run would skip runs. */
            string RestOfTheRuns(int kept)
            {
                McpResponseBudget.ReadOnFilter[] filters = [new("server_name", i => rows[i].ServerName), new("collector_name", i => rows[i].Entry.CollectorName), new("status", i => rows[i].Entry.Status)];
                return min_duration_ms is null
                    ? McpResponseBudget.ReadOnRemedy(rows.Select(r => (DateTime?)r.Entry.CollectionTime).ToList(), kept, "oldest_returned_collection_time", "runs", null, filters)
                    : McpResponseBudget.RestRemedy(kept, rows.Count, McpResponseBudget.ShorterWindows, filters);
            }

            return responseByteBudget is int budget ? McpResponseBudget.FitPrefix(rows.Count, FleetReply, budget).Json : FleetReply(rows.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_collection_log", ex);
        }
    }
}
