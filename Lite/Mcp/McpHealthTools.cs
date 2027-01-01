using System.ComponentModel;
using System.Reflection;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using AlertReadFailureCounter = PerformanceMonitor.Alerting.AlertReadFailureCounter;
/* #3869: for EnumeratedCollectorDriver.CollectionLogStatuses, get_collection_log's status vocabulary. The
   plain namespace import rather than a type alias, matching every sibling tool file here (McpWaitTools,
   McpMemoryTools, McpQueryTools); the alias above is the exception, and it exists to disambiguate a name
   this namespace also defines. */
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Analysis;

namespace PerformanceMonitorLite.Mcp;

[McpServerToolType]
public sealed class McpHealthTools
{
    /* #8533: get_collection_health runs the Collection Health read, and its description words that read's window in literals
       ("7-day", "always 7 days"). This constant compiles only while the window is seven days, so the window cannot change
       under a description that says otherwise. */
    internal const byte CollectionHealthDescriptionDays = CollectionHealthWindow.Days == 7 ? 7 : -1;

    /// <summary>get_server_summary's description, VERBATIM Darling's (#3541 A10); the cross-SKU census pins them
    /// equal. Names the three clocks the payload carries, because the payload used to carry one.</summary>
    internal const string ServerSummaryDescription =
        "Gets a quick health overview for a SQL Server instance: current CPU %, memory usage, recent blocking count, and deadlock count. Use this for a fast health check before drilling into specific areas. cpu_percent is the newest CPU snapshot and cpu_captured_at is its instant; memory_mb is the newest memory snapshot and memory_captured_at is its instant; last_collection is the newest collection of ANY collector for this server, NOT the age of the two figures above. cpu_percent is null, and cpu_captured_at with it, when the newest CPU snapshot is older than the freshness bound; memory_mb is still the newest memory snapshot at any age (48 hours with as_of). blocking_count and deadlock_count cover the counts_window_hours ending at as_of, else now. blocking_measured or deadlocks_measured false: that 0 was not watched.";

    /// <summary>The span <c>GetServerSummaryAsync</c>'s blocking and deadlock counts cover (its two
    /// <c>UtcNow.AddHours(-1)</c> bounds), published so "recent" has a number. Darling's twin is
    /// <c>DarlingHealthReader.ServerSummaryCountsWindowHours</c>.</summary>
    internal const int ServerSummaryCountsWindowHours = 1;

    /// <summary>The get_server_summary reply for one summary card. Every collection stamp in it is a UTC instant ending in Z (#11216).</summary>
    internal static string ServerSummaryPayload(string displayName, ServerSummaryItem summary)
    {
        return JsonSerializer.Serialize(new
        {
            server = displayName,
            cpu_percent = summary.ShownCpuPercent,
            /* #3541 A10: each latest figure carries ITS OWN clock. last_collection below is the newest
               collection of ANY collector — a live collection log beside a dead CPU collector made a
               day-old cpu_percent read as current, because the only stamp on the payload was fresh. */
            cpu_captured_at = McpHelpers.FormatUtcInstant(summary.ShownCpuCollectionTime),
            memory_mb = summary.MemoryMb,
            memory_captured_at = McpHelpers.FormatUtcInstant(summary.MemoryCollectionTime),
            blocking_count = summary.BlockingCount,
            deadlock_count = summary.DeadlockCount,
            /* #12948: false when the count is 0 and no collector watched the hour, so the 0 is not an all-clear. */
            blocking_measured = summary.BlockingIsMeasured,
            deadlocks_measured = summary.DeadlocksAreMeasured,
            counts_window_hours = ServerSummaryCountsWindowHours,
            last_collection = McpHelpers.FormatUtcInstant(summary.LastCollectionTime)
        }, McpHelpers.JsonOptions);
    }

    [McpServerTool(Name = "get_server_summary"), Description(ServerSummaryDescription)]
    public static async Task<string> GetServerSummary(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name. Optional if only one server is configured.")] string? server_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        try
        {
            var summary = await dataService.GetServerSummaryAsync(
                resolved.ServerId, resolved.ServerName, ServerResolver.RegisteredAtUtc(serverManager, resolved.ServerId), asOfUtc);
            if (asOfUtc is { } at && summary is null or { ShownCpuPercent: null, MemoryMb: null, LastCollectionTime: null })
            {
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, McpHelpers.Status(
                    "unavailable",
                    AsOfSnapshot.NoneMessage("CPU, memory or collection", AsOfSnapshot.ServerSummaryLookback, at)));
            }

            if (summary == null)
            {
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, McpHelpers.Status(
                    "unavailable",
                    $"No data available for {resolved.DisplayName}. The collector may not have run yet."));
            }

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, ServerSummaryPayload(resolved.DisplayName, summary));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_server_summary", ex);
        }
    }

    [McpServerTool(Name = "get_daily_summary"), Description("Gets one day's health band (Healthy/Warning/Critical/NoData), wait time (sec), top wait, unique queries, deadlocks, blocking, high-CPU samples, memory pressure, errors, alerts for summary_date (UTC day, default today). status unavailable: nothing collected that day. Before retention_horizon: same, data_state purged, zeros are absences, no verdict; past_horizon if a signal table still holds the day (band NoData, non-zero counts real). Inside retention the band stands on real zeros, but a quiet partly_watched or no_run_record day watched under an hour is NoData (see data_note). <<GUIDE>> Gets a daily health summary: overall composite health band (Healthy/Warning/Critical), total wait time, top wait type, unique query count (distinct statements with a stored row: a collection stores at most the top 200 by each ranking, so on a busy server this is a lower bound), deadlocks, blocking events, memory pressure (and severe memory pressure), high-CPU samples, collection errors, and actionable alert count for one day. Use this for a quick overview to decide which areas need investigation. A day before the store's retention_horizon (the oldest day the shortest-lived signal table still holds) returns status=unavailable with data_state=purged rather than a health band: its per-signal counts would be COALESCEd zeros, not measurements, and a zero is only a measurement inside retention. A returned day carries data_state=collected (a verdict), partly_watched (the blocking or deadlock collector did not watch the whole day: data_note says which part, a zero covers only that part, and with under an hour watched a quiet day is health_band=NoData), past_horizon (before the horizon but some signal table still holds rows, the purge has not reached it; health_band=NoData, non-zero counts real) or no_run_record (inside retention, no collector run recorded, banded on the counts as read, or NoData when quiet and known to be unwatched; the collection-error share has no denominator).")]
    public static async Task<string> GetDailySummary(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Summary date, ISO-8601 yyyy-MM-dd ONLY (e.g. 2026-07-09), interpreted as a UTC day; any other spelling is refused rather than guessed at. Default is today.")] string? summary_date = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* #3541 A9: exact ISO-8601, refused otherwise — McpHelpers.ParseSummaryDate says why the general
           parse this replaced was the wrong tool; Darling's twin makes the same call. */
        var dateError = McpHelpers.ParseSummaryDate(summary_date, out var date);
        if (dateError != null) return dateError;

        try
        {
            var row = await dataService.GetDailySummaryAsync(resolved.ServerId, date);

            /* #3541 A9: a day before the retention horizon is "unavailable" in the miss vocabulary's own
               sense — it existed and is not retrievable now — told apart from a never-collected day because
               the two send a caller to different places. Darling's twin says the same words. */
            if (row is { DataState: DailySummaryDataState.Purged })
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, McpHelpers.Status(
                    "unavailable",
                    DailySummaryRetention.PurgedDayMessage(row.SummaryDate, resolved.DisplayName, row.RetentionHorizon),
                    new
                    {
                        summary_date = row.SummaryDate.ToString("yyyy-MM-dd"),
                        overall_health = row.HealthBand.ToString(),
                        data_state = DailySummaryRetention.Label(row.DataState),
                        retention_horizon = row.RetentionHorizon?.ToString("yyyy-MM-dd"),
                        collection_runs = row.CollectionRuns,
                        alert_count = row.AlertCount,
                    }));

            if (row == null || !row.HasData)
            {
                var missDate = row?.SummaryDate ?? date ?? DateTime.UtcNow.Date;
                /* #7193: a day with no spine row is a day nothing was collected (the app was closed, or the server was
                   not yet registered), so "unavailable", not "empty": the caller is sent to collection health. */
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.AddedAfterRangeOrAnswerAsync(dataService, resolved.ServerId, missDate.Date, missDate.Date.AddDays(1), McpHelpers.Status(
                    "unavailable",
                    $"No data collected for {resolved.DisplayName} on {missDate:yyyy-MM-dd}. Nothing was collected that day, so this is a gap in collection, not a quiet day: check get_collection_health.",
                    new { summary_date = missDate.ToString("yyyy-MM-dd"), overall_health = row?.HealthBand.ToString() })));
            }

            return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                summary_date = row.SummaryDate.ToString("yyyy-MM-dd"),
                /* #3653 (A15/A16, one vocabulary): overall_health and health_band are the SAME band and now
                   carry the SAME spelling — the enum token (Healthy / Warning / Critical / NoData), which is
                   what every other band on the wire is spelled as (HealthSeverity, FleetHealthBand) and what
                   the Darling web client builds its CSS classes from. overall_health used to publish the
                   calculator's human LABEL, and the two differed on exactly one value: "No Data" beside
                   "NoData" in one object. The label stays on the row type for the viewer's tooltip; the wire
                   gets the token. overall_health is kept as a key because it is the older of the two (the
                   Dashboard's daily-summary column name) — removing it is a wire-shape change, not a spelling. */
                overall_health = row.HealthBand.ToString(),
                health_band = row.HealthBand.ToString(),
                /* #3541 A9: collected, partly_watched, past_horizon or no_run_record here (purged returned above); the note
                   says what the zeros are on a non-collected day, null on a collected one. */
                data_state = DailySummaryRetention.Label(row.DataState),
                data_note = row.RetentionHorizon is { } horizon ? DailySummaryRetention.Note(row.DataState, horizon, row.SignalSourcesPresent, row.Watch) : null,
                retention_horizon = row.RetentionHorizon?.ToString("yyyy-MM-dd"),
                /* #8572: the store's numeric carries sixteen decimals (9387.6560000000000000); the source is whole milliseconds, so three places. */
                total_wait_time_sec = Math.Round(row.TotalWaitTimeSec, 3),
                top_wait_type = row.TopWaitType,
                unique_queries = row.UniqueQueries,
                deadlock_count = row.DeadlockCount,
                blocking_events = row.BlockingEvents,
                high_cpu_events = row.HighCpuEvents,
                memory_pressure_events = row.MemoryPressureEvents,
                memory_critical_events = row.MemoryCriticalEvents,
                collection_errors = row.CollectionErrors,
                alert_count = row.AlertCount,
                max_block_duration_ms = row.MaxBlockDurationMs,
                /* #3539 A2/A3, additive: the figures the band read that the counts alone cannot show — the
                   run total the error share is a share OF, and the blocking rate over the day's window (null
                   when the window was too short to normalise). The window is the row's own clamp against
                   its ReferenceUtc, so an anchored read rates against its as_of, not the process clock. */
                collection_runs = row.CollectionRuns,
                blocking_rate_per_hour = TrendPayloads.RoundRate(ServerHealthClassifier.BlockingRatePerHour(row.BlockingEvents, row.ToSignals().Window), 2), // #8572: 0.32255504310332606 otherwise
            }, McpHelpers.JsonOptions));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_daily_summary", ex);
        }
    }

    /// <summary>
    /// #2484: the daily rollup across a span of days, the Performance Calendar's month grid. A sibling of get_daily_summary, not a wider
    /// version: a single-day tool returns scalars and a range returns rows, and one tool returning either by argument would make every
    /// consumer branch on it. Both share one aggregate, so they cannot disagree about a day.
    /// </summary>
    [McpServerTool(Name = "get_daily_summary_range"), Description("Gets one row per day over a span ending at as_of (default now), same per-day fields as get_daily_summary: health band, wait time (sec), queries, deadlocks, blocking, CPU, memory, errors, alerts. A day with ANY collection appears here even if quiet, so a gap is a COLLECTION gap. status unavailable: no collected day in range. partly_watched: a zero covers only the watched part; a quiet day watched under an hour is NoData. Before retention_horizon: data_state purged rows' zeros are absences; past_horizon rows are real but a zero may be either; both health_band NoData, never Healthy. <<GUIDE>> Gets the daily health summary for a SPAN of days rather than one: one row per collected day, each with its composite health band (Healthy/Warning/Critical), total wait time, top wait type, unique query count (distinct statements with a stored row: a collection stores at most the top 200 by each ranking, so on a busy server this is a lower bound), deadlocks, blocking events with the peak block wait, high-CPU samples, memory pressure, collection errors and actionable alert count. This is what the desktop viewer's Performance Calendar month grid draws, and it is the read to use when the question is WHICH day rather than how one day went: scan the bands, then call get_daily_summary for the day that stands out. A day on which anything at all was collected appears here even if every signal was quiet (that day is Healthy when it was watched, not missing), so a gap in the returned days is a gap in COLLECTION: INSIDE RETENTION. The per-signal tables age out at the store's shortest retention while the collection log and alert log live longer, so retention_horizon is the oldest day every signal can still answer for; a returned day before it carries data_state=purged (no signal table holds it) or past_horizon (some still do, the purge has not reached it), health_band=NoData and a data_note, NEVER Healthy: a purged day's zeros are absences, and days_before_horizon counts both kinds. A day that the blocking or deadlock collector did not watch whole is data_state=partly_watched: data_note says which part was watched, a zero covers only that part, with under an hour watched a quiet day is NoData, and partly_watched_day_count counts these days (collected_day_count includes them). A day inside retention with no collector run recorded is data_state=no_run_record: it keeps its band unless it is quiet and known to be unwatched (an alert-only day is Warning), with the caveat that the error share has no denominator. Purged and past_horizon rows carry no verdict The reply is held to the 32,768-byte response budget, whole days only, so a wide days_back can return fewer days than asked for: the newest days are kept, day_count is how many it lists, budget_truncated says days were left out, and budget_note names the as_of and days_back that read the older ones." + McpHelpers.UtcDayDescription)]
    public static async Task<string> GetDailySummaryRange(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Days of history, ending on the anchor day (inclusive). Default 30; max 366 (a year).")] int days_back = 30,
        [Description(McpHelpers.AsOfDaysDescription)] string? as_of = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* The ceiling is SHARED with Darling so the two SKUs cannot accept different spans. */
        var daysError = McpHelpers.ValidateDaysBack(days_back, McpHelpers.MaxDailySummaryDaysBack);
        if (daysError != null) return daysError;

        /* The anchor is the ONLY source of "now" in this body — see AsOfWindowAnchorTests, which fails a
           tool that advertises as_of and then reads the process clock anyway. (That check is a source scan
           and the rule is absolute, so this comment cannot name the property either.) */
        var anchorError = McpHelpers.ResolveAsOf(as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        try
        {
            /* Days, not hours: the anchor names a DAY here and only its UTC date is used, because the
               aggregate buckets on whole days. The range is half-open [from, to), so `days_back` days
               ending ON the anchor day means the anchor day is the last one included. */
            var lastDay = windowEnd.Date;
            var fromDate = lastDay.AddDays(-(days_back - 1));
            var toDate = lastDay.AddDays(1);

            /* The anchor is also the clock the still-forming day's window clamps against (#3525 review). Only its
               date counts, so that means the end of its date (#7504). */
            var rows = await dataService.GetDailySummaryRangeAsync(resolved.ServerId, fromDate, toDate, asOfUtc: McpHelpers.DayAnchorClock(as_of, windowEnd));

            /* #4966: NO data-start notice, deliberately. Every row below carries its own data state and the store's retention
               horizon (data_state, data_note, retention_horizon, days_before_horizon): a day before the horizon says purged or
               past_horizon with health_band NoData, never Healthy, and a day the spine does not hold is absent, which the tool's
               contract names as a collection gap, not a quiet day (the description, and the empty answer below, which says the
               range lies outside what the store holds). The desktop viewer's Daily Summary says the same through the same two
               fields (DataState, RetentionHorizon), so there is no start left for a notice to add. */
            if (rows.Count == 0)
            {
                /*
                    Zero DAYS is two facts. The aggregate's day spine is a UNION over nine sources and one of
                    them is the collection log, where ANY run marks the day collected — that is why a quiet
                    but monitored day comes back Healthy rather than absent. So a range with no rows at all
                    cannot be "the server was quiet".

                    The denominator is therefore the DATA, probed on the collection log — the spine member
                    that guarantees a collected day appears. It is PERIODIC: every collector run writes a row
                    whatever it found, so its presence is proof somebody looked, and unlike an edge table it
                    cannot report a healthy server as uncollected. Darling's twin uses the same words.
                */
                var everCollected = await dataService.HasAnyCollectionLogAsync(resolved.ServerId);
                return await McpMasterFigures.WithNoteAsync(dataService, serverManager, resolved.ServerId, await McpQueryTools.AddedAfterRangeOrAnswerAsync(dataService, resolved.ServerId, fromDate, toDate, everCollected
                    ? McpHelpers.Status(
                        "unavailable",
                        $"No collected days for {resolved.DisplayName} between {fromDate:yyyy-MM-dd} and {lastDay:yyyy-MM-dd}. A day with ANY collection appears here even when every signal was quiet, so this range is outside what the store holds for this server rather than a stretch of quiet days: widen days_back, or move as_of.",
                        new { from_date = fromDate.ToString("yyyy-MM-dd"), to_date = lastDay.ToString("yyyy-MM-dd"), collected_elsewhere = true })
                    : McpHelpers.Status(
                        "unavailable",
                        $"No collector runs have EVER been recorded for {resolved.DisplayName}, so the calendar is empty because nothing has been collected, not because those days were quiet. Check that the service is running and that the server is enabled for collection.",
                        new { from_date = fromDate.ToString("yyyy-MM-dd"), to_date = lastDay.ToString("yyyy-MM-dd") })));
            }

            /* #8682: the newest days that fit the response budget, as Darling's twin keeps them. A year of days is 100 KB and
               more, so days are left off the OLD end whole, never cut, and every count below is that of the days the reply
               kept. The caller's way to the rest is as_of at the day before the oldest day kept. */
            string Reply(int kept)
            {
                var shown = rows.Skip(rows.Count - kept).ToList();
                var cut = kept < rows.Count;
                var beforeOldest = shown[0].SummaryDate.Date.AddDays(-1);
                return JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                days_back,
                /* The bounds the read actually used, echoed back: with an anchor in play, a caller cannot
                   otherwise tell which days they were given from the days they got. */
                from_date = fromDate.ToString("yyyy-MM-dd"),
                to_date = lastDay.ToString("yyyy-MM-dd"),
                /* Days the spine holds, not days in the span. The two differ exactly where collection has a
                   hole, and that difference is the most useful thing on this payload — read it together with
                   days_before_horizon, because a held day before the horizon is a shell, not a collected day. */
                day_count = shown.Count,
                /* #3541 A9: the store's horizon (reader clock, Lite's one archive retention — see the reader)
                   and how many returned days fall before it. Every row carries the same horizon, so the
                   first row's is the range's. */
                retention_horizon = shown[0].RetentionHorizon?.ToString("yyyy-MM-dd"),
                days_before_horizon = shown.Count(row => row.DataState is DailySummaryDataState.Purged or DailySummaryDataState.PastHorizon),
                purged_day_count = shown.Count(row => row.DataState == DailySummaryDataState.Purged),
                collected_day_count = shown.Count(row => row.DataState is DailySummaryDataState.Collected or DailySummaryDataState.PartlyWatched),
                days = shown.Select(row => new
                {
                    summary_date = row.SummaryDate.ToString("yyyy-MM-dd"),
                    /* #3653: one spelling for one band — see get_daily_summary. */
                    overall_health = row.HealthBand.ToString(),
                    health_band = row.HealthBand.ToString(),
                    data_state = DailySummaryRetention.Label(row.DataState),
                    data_note = row.RetentionHorizon is { } rowHorizon ? DailySummaryRetention.Note(row.DataState, rowHorizon, row.SignalSourcesPresent, row.Watch) : null,
                    total_wait_time_sec = Math.Round(row.TotalWaitTimeSec, 3),
                    top_wait_type = row.TopWaitType,
                    unique_queries = row.UniqueQueries,
                    deadlock_count = row.DeadlockCount,
                    blocking_events = row.BlockingEvents,
                    high_cpu_events = row.HighCpuEvents,
                    memory_pressure_events = row.MemoryPressureEvents,
                    memory_critical_events = row.MemoryCriticalEvents,
                    collection_errors = row.CollectionErrors,
                    alert_count = row.AlertCount,
                    max_block_duration_ms = row.MaxBlockDurationMs,
                    /* #3539 A2/A3, additive — see get_daily_summary's members of the same names. */
                    collection_runs = row.CollectionRuns,
                    blocking_rate_per_hour = TrendPayloads.RoundRate(ServerHealthClassifier.BlockingRatePerHour(row.BlockingEvents, row.ToSignals().Window), 2), // #8572: 0.32255504310332606 otherwise
                }),
                /* #8682: the shared budget keys, spelled as every budgeted read spells them. */
                budget_truncated = cut,
                budget_note = cut
                    ? McpResponseBudget.PageCutNote(rows.Count, kept, "newest days first", "days",
                        $"The oldest {CountText.Plural(rows.Count - kept, "day")} {(rows.Count - kept == 1 ? "is" : "are")} not listed. Call again with as_of {beforeOldest:yyyy-MM-dd} and days_back {Math.Max(1, (beforeOldest - fromDate).Days + 1)} to read them.")
                    : null,
                /* #13018: how many of collected_day_count the blocking or deadlock collector did not watch whole. */
                partly_watched_day_count = shown.Count(row => row.DataState == DailySummaryDataState.PartlyWatched),
            }, McpHelpers.JsonOptions);
            }

            var masterNote = await McpMasterFigures.NoteAsync(dataService, serverManager, resolved.ServerId);
            return McpMasterFigures.With(McpResponseBudget.FitPrefix(rows.Count, Reply, McpMasterFigures.BudgetFor(masterNote)).Json, masterNote);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_daily_summary_range", ex);
        }
    }

    /// <summary>The server-level connection answer for <c>get_collection_health</c> (#7590): null while the server is online or unchecked, else the block
    /// Darling's twin builds from its stored failed connect, over the in-process check's facts (<c>StatusChangedAt</c>, <c>ErrorMessage</c>).
    /// The check re-runs on its own interval and stores no retry time, so <c>next_connect_attempt</c> is null.</summary>
    internal static object? ServerConnectionBlock(ServerConnectionStatus? status, DateTime nowUtc, bool hasCollectorRows) =>
        status is { IsOnline: false } && (status.StatusChangedAt ?? status.LastChecked) is { } since
            ? ServerHealthClassifier.ServerConnectionBlock(since.ToUniversalTime(), status.ErrorMessage, null, nowUtc, hasCollectorRows)
            : null;

    [McpServerTool(Name = "get_collection_health"), Description("Per-collector 7-day health for a server. STOPPED (gate off) does not count as failing; rows_stored=0 is NOT a fault by itself: output_finding says whether it is a resting event-collector or a denial needing a grant. last_error is a sticky slot, not necessarily current: check last_error_at/denied_since_last_success. regressed_from_productive floors WARNING on an axis SEPARATE from failed_collector_count, never add them. alert_read_health uses a DIFFERENT since-restart window, not this one; zero there means none since restart, not none in 7 days. <<GUIDE>> A collector reads STOPPED rather than FAILING when it has attempted nothing at all (no success, no error, nothing), for longer than the FAILING cutoff, despite a history of runs: that is a collector whose gate (AppliesTo) flipped off for this target rather than one that keeps running and erroring, and it does not count toward a server's failing-collector total. An enabled collector with a set run time and no run in the last 7 days is listed as a short row (collector, status, message, last_run, last_success, run_at, next_run_utc, run_time_note): status NO_RECENT_RUN, or NEVER_RUN when the log holds no run. It adds to no health count, and when no collector has a run the reply is unavailable and carries only these rows. never_ran_read_failed / run_times_read_failed: true when unread, else absent. A collector reads EXTENSION_MISSING when every attempt in the window was skipped because a PostgreSQL extension it declares is not installed on the target - last_error names the extension, CREATE EXTENSION (plus shared_preload_libraries and a restart where the message says so) is the remedy, never a grant, and an optional extension left uninstalled is a legitimate resting state rather than a fault. That last reading holds ONLY for a collector that never produced on this target, and regressed_from_productive is the field that tells you which one you are looking at: it is true when this collector WAS storing rows and has reported a named skip - EXTENSION_MISSING, PERMISSIONS or SESSION_MISSING - on every cycle since. That is a restart or an upgrade changing what the collector can read, which is a regression rather than rest, and it is not something the band can tell you on its own: the skip bands are reached only when the whole window holds no success, so a collector that regressed inside the last day still has a fresh success, reads HEALTHY on the ordinary staleness ladder, and is floored to WARNING by this flag alone. last_productive_at is when this collector last stored anything, rows_in_prior_7d is how much it stored over this seven-day window and is served only when the flag is true (only then is that figure entirely pre-regression, because a named skip stores nothing), and regression_finding is the sentence that puts the three facts in the order they happened. The flag is also true for the second regression class: a collector that WAS storing rows and has recorded SUCCESS with zero rows on its last three runs, which no skip word or staleness reading can show. A collector whose rows exist only while the target is busy (waiting_tasks, query_snapshots, running_jobs, job_history, procedure_stats, query_stats, pg_lock_stats, pg_session_states) must also have gone 72 hours without a row, because an idle target legitimately returns nothing for that long, and query_store must have gone just over a day, its longest Query Store interval. Darling's get_fleet_overview counts the same rows per server as its regressed_collector_count. That count is a SEPARATE AXIS from its failed_collector_count and the two must never be added: one regression reads WARNING on its first day and FAILING once its success clock runs out, and is regressed on both. Each row also carries last_note/note_count: what a NON-failing run reported, e.g. an enumeration that came back with 0 items. For a note without counts, note_count equal to total_runs means the collector has been collecting nothing all window, not a fault (the target may be legitimately empty), but the reason a HEALTHY collector can still have no data; when last_note carries label=value counts it is the newest NOTED run's counts and never a window total, and note_count equal to total_runs then says only that every run measured itself. target_has_user_databases tells those two apart: true means the target DID have user databases in the same window, so an all-window empty enumeration is worth investigating (a login that cannot enter them, an exclusion filter that matched everything, a databases scope on the collector's schedule row that admits nothing - the last a Darling-only schedule knob); false means either no user databases or no inventory to go on. Each row also carries abandoned and abandon_rate_pct: cycles the 120-second whole-server wall-clock budget gave up on, which stored nothing and advanced no watermark. Unlike a yield, which retries, an abandoned cycle is collected data you do not have. A rate above 0.5% bands the collector WARNING, so a WARNING here may have nothing to do with errors - read abandoned beside errors to attribute it. Read last_error with care: it is a single slot carrying the newest ERROR, PERMISSIONS, or EXTENSION_MISSING message in the whole window, and a message in it is NOT evidence that the condition is current. Read last_error_at for when it happened, last_denied_at for when the newest DENIAL specifically happened, and denied_since_last_success for the derived answer - true means a denial is the collector's current state, false means every denial in the window predates a later success and the collector is reading fine now. Do not infer a live condition from last_error alone. Total abandonment still reads FAILING through staleness; the rate exists for the partial case, where a collector abandons some cycles and succeeds often enough to stay fresh, which otherwise read HEALTHY with errors 0 indefinitely. The sweep_pressure block is the server-level roll-up: it compares the collectors' combined execution demand (average duration amortized by cadence) against the minute the fastest cadence holds. SATURATED means the collection body cannot fit inside its cadence, so relaunches are skipped and the server collects at a multiple of its configured interval while every collector still reads healthy: heaviest_collectors names where that budget goes. That verdict is the SUSTAINED answer only. peak_cycle_risk is the separate single-sweep answer: peak_cycle_ms is what the body costs on the cycle where every scheduled cadence comes due together, and BODY_OVERRUN means that one body cannot fit the budget even when the verdict reads OK, the signature of one infrequent heavy collector, which amortization hides and heaviest_collectors therefore ranks out of sight. peak_collector names it, and peak_cycle_note explains it. Read both fields: a server can be OK/BODY_OVERRUN (a schedule-shape problem, fix by moving or splitting that collector) or SATURATED/BODY_OVERRUN (a capacity problem). Every collector row carries avg_duration_ms, p95_duration_ms and max_duration_ms, because a collector's runs are not always one population. Read the three together: avg close to p95 close to max is one population, avg far below p95 is two, and p95 far below max is one pathological run. peak_cycle_ms is built from p95 (floored at the mean, so it can never read lower than a mean-based figure) for exactly that reason, and peak_collector carries peak_run_ms beside avg_duration_ms so the gap is visible. p95_duration_ms is exact on Lite; on Darling it is the upper bound of its log-spaced duration bucket, up to about 47% above the exact p95, and the peak cycle charges the bucket's lower bound, which peak_cycle_note says. Those three still describe RUNS, and a collector that runs once per DATABASE writes one blended row, so no run-level statistic can say which database cost what. Up to ten fan out from an enumeration on any SQL Server target (query_store, plan_correction, query_store_health, query_store_forced_plans, query_store_hints, identity_capacity, and object_inventory and object_dependencies in Darling only, index_object_stats, database_scoped_config); separately, eleven more fan out over a per-database connection loop when the target is Azure SQL DB, and pg_autovacuum_stats always does on PostgreSQL. The per-collector `fanout` block is that answer, null for a collector that does not fan out: `items` is how wide the fan-out was, `slowest`/`slowest_ms` name the dearest database and its cost on the window's worst run, `run_ms` is that whole run, `slowest_share_pct` is slowest_ms / run_ms as a percentage (the slowest item's share of the whole pass), and `dominance` is slowest_ms * items / run_ms, the slowest item against the MEAN item: 1.0 for a perfectly even fan-out, rising with concentration. The remediation decision routes through the SHARE, not through dominance: a low share means the cost is the fan-out's WIDTH (no single database is worth chasing, and bounded parallelism is the lever), while a high share means one database dominates the pass and a per-database schedule override or a stagger is what helps. Dominance is NOT that verdict, because its ceiling is items. A fixed threshold on dominance misreads exactly the widest fan-outs, where the cost lives. Dominance only reads as dominance when it approaches a meaningful fraction of items (share = dominance / items); it stays published as the evenness ratio, for continuity. Do not try to infer any of this from p95 versus avg, on a per-database collector that ratio is usually saturated by empty-versus-productive runs and says nothing about databases. Every field named so far describes what a collector SPENT; rows_stored, runs_with_rows and productive_run_pct are what it BOUGHT, counted over the same window as total_runs and the durations, so cost and output on a row always describe the same runs. Read them together for the readings that need different actions: rows_stored above zero is expensive AND productive; rows_stored zero with denied_since_last_success false, no faulted run and no note is a collector that read and found nothing, which for one that stores a row only when an event occurs (e.g. deadlocks, blocked_process_report, pg_blocking, pg_xmin_horizon) is the correct resting state and needs no action; rows_stored zero with denied_since_last_success true is a collector that could not read and needs a grant. output_finding says which zero reading applies and is null whenever rows_stored is positive. Six readings, in decision order: a current denial is the grant case; errors plus session_missing above zero means that many runs recorded a fault rather than a result, so on those runs the collector was UNABLE to read and the resting-state reading is withheld for the whole window (every run faulted is nothing read at all and needs action); a newest run that never asked its source (last_note says why) is not one that read and found nothing; note_count above zero means the runs recorded what they found, so the finding defers to last_note instead of assuming a category - which keeps a DELIBERATE zero distinguishable from a collector that quietly stopped storing rows; nothing on the row explaining the zero from an event collector is that collector at rest; and the same from a collector that is NOT event-triggered - a configuration or snapshot read such as database_scoped_config, which returns a row per setting per database - is its source coming back empty on every run, which is not a resting state and the finding says needs a look. The event-collector set is a closed list on the shared classifier, so a collector left off it gets the non-reassuring sentence. query_store on a read-replica target is the deliberate case: it is not an event collector, and every run notes an empty enumeration because Query Store on a readable secondary is excluded by design. This is deliberately NOT a band. A verdict keyed on cost-plus-zero-rows would fire on the healthy quiet install rather than the blind one. These are NOT the hourly per-collector series Darling's get_collector_cost reports as total_rows - a separate series over that caller's own days_back and across every server at once, and Darling-only, so Lite has no twin of it; the top-level output_note names both windows and disclaims that one. rows_stored is also what a run STORED, never what the monitored engine counted, so a zero cannot tell a genuinely quiet source apart from a reader capturing nothing off a busy one - nothing on this surface measures that. One block on this response is deliberately NOT on the seven-day window: alert_read_health, which counts the alerting layer's OWN store reads that failed and were swallowed. A condition check that cannot read the store logs one line and skips - correctly, because firing on absent evidence would fabricate an alert and resolving on it would fabricate a recovery - and that skip is not a collector run, so it writes no collection_log row and reaches no other health surface: only a grep of the service log found the class. It matters out of proportion to the count because the alert pass runs on a much shorter store deadline than the collection sweep, so as store latency rises the alerting layer is the FIRST thing to fail and collection is the last. Read server_read_failures beside server_alert_passes for this server (a pass is one alert evaluation pass containing many reads, so more failures than passes is ordinary and the pair is NOT a ratio; a Darling sweep runs two passes for a SQL Server target, three for a PostgreSQL one, and Lite runs one, so the denominator is comparable within a host and engine but not across them), instance_read_failures for the whole service (which also covers the fleet-scoped conditions that belong to no server and so appear in no per-server count: " + AlertReadFailureCounter.FleetScopedReads + "), fleet_read_failures for how many of that service total belong to no server at all - the figure that makes a nonzero service count readable from a server whose own count is zero, because those two populations take opposite actions: a blind fleet-scoped read means the store's own self-alerts went quiet and two of them are the reads whose alerts would say the store is in trouble, while one on another server is answered by reading this same block there, last_failure_read for which condition went blind most recently, last_failure_elapsed_ms for how long that read ran before it faulted - which is the term that says whose deadline ended it ONLY WHERE THE ALERT PASS SETS ONE. The Darling service does, on every store read; Lite's alerting reads go into its local store with no command deadline at all, so on Lite this is a plain duration that says a read became slow and nothing about who ended it. Where there is a deadline: an elapsed at or about it means this process stopped waiting while the statement was still running on the store, one well below that bound means the store returned a fault, and the exception text cannot make that distinction because a client-side deadline renders as a torn stream with no SQLSTATE exactly like a dropped connection. A figure well ABOVE the bound is a third reading: the failure was not a single bounded read, which each site's clock restart between consecutive awaits makes rare and which is expected only on the shared engine sweep entry, whose awaited operation is a whole alert pass - and last_failure_at to tell a healed episode from a live one: this count never ages out of a window, so a nonzero value with a stamp from days ago is history. Every count on this block carries its own newest-failure stamp, read name and elapsed, so none of them sits undated: last_failure_* are THIS server's, fleet_last_failure_* are the fleet-scoped conditions' and are attributable by construction, and instance_last_failure_* are the newest failure anywhere in this service whatever its scope - that last trio may therefore name a read on a server you did not ask about and makes no claim about which, which is why the fleet trio is reported separately rather than inferred from it. The third population is a subtraction: instance_read_failures minus server_read_failures minus fleet_read_failures is how many failed on OTHER servers, and that one has no stamp here by design - nothing holds a newest failure for it, and a count with nothing to date or name it is the gap the three trios close, so read this block on those servers to attribute it. retried_reads is the SECOND population and on the Darling service is where most of what this block used to count now lands: reads that crossed the 10 s alert-pass deadline once and succeeded on the single retry two seconds later - the store's write bands' cost, counted rather than blinding an alert. Read the two together: retries rising with failures at zero is a store under write pressure whose alerting is intact, and both rising is a store where a second attempt twelve seconds later still found the band on, which wants the store's write schedule looked at rather than the reader's. A read that failed twice counts in both. It carries no stamp and no read name, deliberately: a retried read did not go blind, so there is no episode to date. instance_retried_reads is the same figure across the whole service, with no fleet part because nothing records a fleet-scoped retry today. On Lite both read zero as a property of the SKU and not of a quiet store: Lite's alerting reads carry no command deadline, so there is no deadline to cross and nothing to retry. counting_since is when this process began counting, early in its own startup - these are in-memory counts and a restart takes them to zero, so a zero means \"none since counting_since\" and NOT \"none in seven days\"; check the stamp before reading the zero as reassurance. It does NOT count alerts that failed to DELIVER and makes no claim about them - that is get_alert_history's question. And deliberately not a band. The service block beside alert_read_health is the build-attribution read: nothing else on this surface says WHAT build is answering, so the question an operator watching an install actually asks - \"is the running service the build that carries fix X\" - is answered by version directly instead of by restart inference plus a merge-list lookup the watcher has no way to perform. version is the running build's informational version - the same read the Darling service's --version verb prints, with any SemVer build-metadata suffix stripped and the prerelease suffix KEPT, because the nightly stamp lives in the prerelease and one nightly differs from the next in nothing else; Lite has no version verb and reads the same attribute off its own app assembly, stamped from the same single declaration. counting_since remains the restart detector, and a restart is NOT a build: a crash-restart moves it exactly as an install does. started_at is the SAME instant counting_since carries, deliberately: one clock for one fact. compiled_schema_version is the schema rung this BUILD expects - the compiled constant, not a read of the store's migrated rung - so beside version it says what this build requires of the store it serves, whether or not that store has caught up. When a recent analysis pass could not read one of its fact families for this server, the payload also carries analysis_caveats (analysis_time, families_failed, families_total, entries[{family, read, outcome, message, failed_in_last_passes}]): the analysis pass's own reads of the collectors' tables, a different layer from the collector rows; absent when the last 24 remembered passes were clean. Process memory: a service restart forgets. full_detail: every collector row above defaults to a compact shape - collector, status, compact, total_runs, rows_stored, avg_duration_ms, last_success - for a collector that is HEALTHY with zero errors, session_missing, extension_missing, permission_denied and abandoned runs this window, not regressed, whose newest run's note does not say the cycle did not look, and either stored rows or is a known event collector reading zero at rest. Any other row - failing, stale, stopped, erroring, denied, regressed, did-not-look, or a non-event collector's unexplained zero - is never dropped and never silently shortened to that seven-field shape: it gets partial_detail: true instead of compact, and a leaner shape naming what is wrong and since when - collector, status, partial_detail, total_runs, errors, session_missing, abandoned, rows_stored, last_success, last_error, last_error_truncated, last_error_at, last_denied_at, denied_since_last_success, regressed_from_productive, regression_finding, recovered_note, last_note, note_count (only for a did-not-look note), output_finding, output_finding_truncated - rather than every field named earlier in this guide. In a partial row a missing key means null, false or 0: only collector, status, partial_detail, total_runs and errors are always present, and a key shows only when its value is set. Pass full_detail=true for every field on every row regardless of health or tier. collector_detail_note on the envelope names how many rows compacted, how many took the leaner shape, and how full_detail restores each. Run time: a collector that runs once a day or less often can have a run time, a fixed time of day on the monitored server's own clock. run_at is that time as 24-hour HH:MM, or null when the collector has none. next_run_utc is when the collector is next due, in UTC, or null when it has no run time or is disabled. It is the run time plus this server's fixed spread of under 60 minutes, so a fleet-wide run time does not start every server in the same minute, and a run may start up to 60 minutes after it. When next_run_utc equals the time of the read, the collector is due now and has not run for this slot yet. A day missed past those 60 minutes is skipped, never replayed, so a collector that skipped a day reads STALE before its next run (a daily collector goes stale after 36 hours). run_time_note says so: how long the collector has not run, the stale line it is past, and when the next run is due. On Lite it also names the slot, in the form run_at uses, and says Lite collects only while it is open. run_time_note is null when no day was skipped, and while the collector is due now or disabled. A server whose clock is not known yet reads the run time as UTC. A run time does not change the health bands or frequency_minutes, which stay on the shipped cadence. A full row always carries run_at, next_run_utc and run_time_note, each null when the collector has no run time. A partial or compact row carries run_at and next_run_utc only when the collector has a run time, so one without them has none. A partial row carries run_time_note under the same condition, and a compact row never carries it, because a skipped day is not healthy. skipped_cycles: slots skipped in 24 h; status unavailable, figures null if its read failed. get_collection_log: skipped_cycle_rows counts them. FLEET FORM: server_name \"*\" with collector_name gives its newest SUCCESS and failure per server (hours_back, default 24), others under not_applicable. needs_setup = all EXTENSION_MISSING (servers_needing_setup); no_completed_run = none finished; stopped_producing = rows, then empty runs. Held to 32 KB. read_source: on the query_store row, where its newest run read from, e.g. \"replica 12, primary 2\"; absent otherwise.")]
    public static async Task<string> GetCollectionHealth(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Every field on every row. One server: default compacts a HEALTHY collector with nothing to report; failing, stale, stopped, erroring, denied or regressed ones stay full. Fleet: see its note.")] bool full_detail = false,
        McpCollectorRunTimes? runTimes = null,
        [Description("With server_name \"*\": the one collector to report on every server (e.g. query_store, wait_stats). Required then; ignored for one server.")] string? collector_name = null,
        [Description("With server_name \"*\": hours of history. Default 24. Ignored for one server (always 7 days).")] int? hours_back = null)
    {
        /* #6074: server_name "*" is the fleet form, one collector's liveness on every enabled server (omitted still means the lone server). */
        if (server_name is not null && server_name.Trim() == "*")
        {
            return await GetCollectionHealthFleetAsync(dataService, serverManager, collector_name, hours_back ?? 24, full_detail);
        }

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        try
        {
            var rows = await dataService.GetCollectionHealthAsync(resolved.ServerId);
            /* #7590: the in-process connection check's answer, the same server_connection block Darling's twin reads from its stored one. Null while
               the server is online or unchecked, and then the reply is the one it was before. */
            var serverConnection = ServerConnectionBlock(
                serverManager.GetEnabledServers()
                    .Where(s => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)) == resolved.ServerId)
                    .Select(s => serverManager.GetConnectionStatus(s.Id))
                    .FirstOrDefault(),
                DateTime.UtcNow, hasCollectorRows: rows.Count > 0);
            /* #13491: a collector with a run time and no run in the window is listed too, kept out of rows so no count reads it. */
            var (neverRanRead, missedRows) = runTimes is null
                ? (true, new List<CollectorHealthRow>())
                : await ExplainingRead.OrElseAsync(
                    async ct => (true, await runTimes.MissingRowsAsync(dataService, resolved.ServerId, rows, ct)),
                    (false, new List<CollectorHealthRow>()),
                    ex => AppLogger.Warn("Mcp", $"get_collection_health answers without the collectors that never ran: {ex.Message}"), CancellationToken.None);
            async Task<(bool Read, IReadOnlyDictionary<string, CollectorRunTimeReading> Readings)> RunTimeReadingsAsync(List<CollectorHealthRow> of) =>
                await ExplainingRead.OrElseAsync<(bool, IReadOnlyDictionary<string, CollectorRunTimeReading>)>(
                    async _ => (true, await runTimes!.ReadAsync(dataService, resolved.ServerId, of, DateTime.UtcNow)),
                    (false, new Dictionary<string, CollectorRunTimeReading>()),
                    ex => AppLogger.Warn("Mcp", $"get_collection_health answers without the run times: {ex.Message}"), CancellationToken.None);
            /* #7375: the Always On rule, read here because it also drops missed rows ahead of the no-data answer. */
            var alwaysOnOff = await McpEngineCapability.AlwaysOnOffAsync(dataService, resolved.ServerId);
            if (missedRows.Count > 0)
            {
                (missedRows, _) = await McpEngineCapability.SplitCollectionHealthByEngineAsync(
                    dataService, serverManager, resolved.ServerId, resolved.DisplayName, missedRows);
                missedRows.RemoveAll(r => CollectorHealthClassifier.IsNotCollectedWhenAlwaysOnOff(r.CollectorName, CollectorHealthClassifier.Healthy, alwaysOnOff));
            }

            static object MissedCollectionHealthRow(CollectorHealthRow r, CollectorRunTimeReading? runTime) => new
            {
                collector = r.CollectorName,
                status = r.HealthStatus,
                message = r.NoRunInWindowMessage,
                last_run = McpHelpers.FormatUtcInstant(r.LastRunTime),
                last_success = McpHelpers.FormatUtcInstant(r.LastSuccessTime),
                run_at = runTime?.RunAt,
                next_run_utc = runTime?.NextRunUtcText,
                run_time_note = runTime?.SkippedDayNote,
            };

            if (rows.Count == 0)
            {
                var downMessage = serverConnection is null
                    ? null
                    : JsonSerializer.SerializeToElement(serverConnection, McpHelpers.JsonOptions).GetProperty("message").GetString();
                var noData = downMessage is null ? "No collection health data available." : "No collection health data available. " + downMessage;
                if (missedRows.Count == 0)
                {
                    return McpHelpers.WithTrueFlags(serverConnection is null
                        ? McpHelpers.Status("unavailable", noData)
                        : JsonSerializer.Serialize(new
                        {
                            status = "unavailable",
                            message = noData,
                            server = resolved.DisplayName,
                            server_connection = serverConnection,
                        }, McpHelpers.JsonOptions), ("never_ran_read_failed", !neverRanRead));
                }

                /* #13491: nothing was read, so no verdict and no counts, only the scheduled collectors. */
                var (missedRead, missedReadings) = await RunTimeReadingsAsync(missedRows);
                return McpHelpers.WithTrueFlags(JsonSerializer.Serialize(new
                {
                    status = "unavailable",
                    message = noData,
                    server = resolved.DisplayName,
                    server_connection = serverConnection,
                    collectors = missedRows.Select(r => MissedCollectionHealthRow(r, missedReadings.GetValueOrDefault(r.CollectorName))).ToList(),
                }, McpHelpers.JsonOptions), ("run_times_read_failed", !missedRead));
            }

            /* #6912: a collector this server's engine does not run reads not_collected whatever it logged before the gate existed, and is
               left out of the figures below. */
            List<object> engineNotCollected;
            (rows, engineNotCollected) = await McpEngineCapability.SplitCollectionHealthByEngineAsync(
                dataService, serverManager, resolved.ServerId, resolved.DisplayName, rows);

            /* #4938: a collector's run time, read fresh on every call from the schedule the sweep reads. It is never an
               input to the band: HealthStatus is classified from the shipped cadence inside the health read. */
            var (runTimesRead, runTimeReadings) = runTimes is null
                ? (true, new Dictionary<string, CollectorRunTimeReading>())
                : await RunTimeReadingsAsync([.. rows, .. missedRows]);

            /* #7375: on a server with Always On off, a HEALTHY Always On collector is listed once as not_collected with Darling's sentence
               and is left out of the listed rows and the detail counts, as on Darling. The newest server_properties row decides, a NULL flag
               reading as off. A FAILING one keeps its row. The sweep figures below keep every row, as Darling's do. */
            var (shownRows, alwaysOnNotCollected) = McpEngineCapability.SplitCollectionHealthByAlwaysOn(alwaysOnOff, rows);

            var compactCount = full_detail ? 0 : shownRows.Count(IsCollectionHealthCompactEligible);
            /* #4198's second cut: a row that fails the predicate above used to keep the full ~30-field shape
               below regardless of full_detail. Measured on both SKUs' #4198 fixtures that alone could not clear
               the response budget -- the weight is 30+ small fields times every row that needs a look, which
               previewing free text cannot touch -- so that row now gets PartialCollectionHealthRow instead,
               unless full_detail=true asks for everything. */
            /* #9086: a HEALTHY row that stored nothing and says why is not a collector that needs a look. It keeps the partial shape (its
               output_finding is the reason an agent should see) but the note counts it apart, so the counts agree with the rows. */
            var explainedZeroCount = full_detail ? 0 : shownRows.Count(r => !IsCollectionHealthCompactEligible(r) && IsCollectionHealthExplainedZero(r));
            var partialCount = full_detail ? 0 : shownRows.Count - compactCount - explainedZeroCount;
            var result = shownRows.Select(r =>
            {
                runTimeReadings.TryGetValue(r.CollectorName, out var runTime);
                return full_detail
                    ? (object)FullCollectionHealthRow(r, runTime)
                    : IsCollectionHealthCompactEligible(r)
                        ? (object)CompactCollectionHealthRow(r, runTime)
                        : (object)PartialCollectionHealthRow(r, runTime);
            }).Concat(missedRows.Select(r => MissedCollectionHealthRow(r, runTimeReadings.GetValueOrDefault(r.CollectorName))))
                .Concat(alwaysOnNotCollected).Concat(engineNotCollected);

            static object FullCollectionHealthRow(CollectorHealthRow r, CollectorRunTimeReading? runTime) => new
            {
                collector = r.CollectorName,
                status = r.HealthStatus,
                total_runs = r.TotalRuns,
                successes = r.SuccessCount,
                errors = r.ErrorCount,
                /* #3754: runs whose XE session was missing or could not be created (SESSION_MISSING). Its
                   own number rather than folded into errors, because it is not one: it feeds no band (the
                   capture-down story is the self-alert's) and it is not a grant. Until now the status reached
                   this surface as total_runs and nothing else, so a collector whose every run was
                   SESSION_MISSING read `errors 0` beside a FAILING band and an output_finding that said it had
                   read and found nothing. It is the second count output_finding reads as "could not read".
                   0 for every collector that reads no XE session. */
                session_missing = r.SessionMissingCount,
                /* Deliberate 1s lock-timeout yields (#1805) — benign, distinct from errors; clustering
                   here is a lock-contention signal about the monitored server. */
                yields = r.YieldCount,
                /* #2804: runs the #2673 wall-clock budget gave up on. Unlike a yield, which retries, an
                   abandoned cycle stored nothing and advanced no watermark — it is data LOSS, and it is
                   the reason a WARNING here may have nothing to do with `errors`. Before this it reached
                   the surface only inside note_summary's prose, so there was no number to threshold,
                   alert or trend on. */
                abandoned = r.AbandonedCount,
                abandon_rate_pct = Math.Round(r.AbandonRatePercent, 2),
                failure_rate_pct = Math.Round(r.FailureRatePercent, 1),
                avg_duration_ms = Math.Round(r.AvgDurationMs, 0),
                /* #2460: the mean above is a blend whenever a collector's runs come in two sizes, and
                   on this fleet one of them plainly does — query_store averaged 13,834 ms over 1,155
                   runs where 958 yielded nothing at ~36 ms, which puts the other 197 at ~80,900 ms
                   each. p95 is what a HEAVY run of this collector costs and is what the peak-cycle
                   arithmetic below is built from; max is carried beside it so a routine tail can be
                   told from a single pathological cycle, which is the one thing a max alone cannot
                   say about itself. Read the three together: avg ~= p95 ~= max is one population,
                   avg << p95 is two, and p95 << max is one bad run. */
                p95_duration_ms = Math.Round(r.P95DurationMs, 0),
                max_duration_ms = Math.Round(r.MaxDurationMs, 0),
                /* #3017: what the spend BOUGHT, beside what it cost. Every field above this line
                   describes cost — the run count, the three durations, and the sweep-pressure roll-up
                   built from them — and none of them said whether any of it bought anything. The rows
                   figure lived on get_collector_cost, a different tool over a different (hourly,
                   fleet-wide) series, so correlating spend against output was a join a caller had to
                   know to make.

                   Measured: pg_deadlocks was the single dearest collector on a managed store —
                   49,258,335 ms over 79,333 runs in seven days, about 13.7 h/week — and stored zero
                   rows. THAT ZERO WAS CORRECT: the reader was working on all 50 targets and there were
                   no deadlocks to find. Which is exactly why this is a fact placed beside the cost and
                   NOT a band — a verdict keyed on cost-plus-zero-rows fires on the healthy quiet
                   install rather than the blind one, the cry-wolf failure #1852 exists to prevent.

                   Flat rather than a nested block like `fanout`: the denominator these are read against
                   is total_runs, which is already flat on this row, and nesting the numerator away from
                   its denominator would be the half-a-ratio shape the block would have existed to
                   prevent. runs_with_rows is get_pg_blocking's captures_with_blocking move — 12 rows
                   over 3 of 79,333 runs is a different collector from 12 rows over all of them. */
                rows_stored = r.RowsStored,
                runs_with_rows = r.RunsWithRows,
                productive_run_pct = Math.Round(r.ProductiveRunPercent, 1),
                last_success = McpHelpers.FormatUtcInstant(r.LastSuccessTime),
                last_run = McpHelpers.FormatUtcInstant(r.LastRunTime),
                last_error = r.LastError,
                /* #3010: WHEN that error was, which the field never carried. `last_error` is a single slot
                   holding the newest ERROR/PERMISSIONS message in the window, and it was served with no
                   timestamp beside it — so a condition from six days ago, on a code path the collector no
                   longer takes, reads exactly like one from the last cycle.

                   That is not hypothetical. `pg_deadlocks` moved from the in-database pg_read_file route
                   to the RDS log API; its PERMISSIONS rows stop dead at the cutover and every cycle since
                   has been a SUCCESS on all 50 targets. Six days later this tool still reported HEALTHY,
                   errors 0, a reassuring note, AND `permission denied for function pg_read_file`. Every
                   element was individually true and together they described a server being refused right
                   now, which was false. A bug report was filed on exactly that reading.

                   So all three ride together: the instant of the newest failure of either class, the
                   instant of the newest DENIAL specifically, and the derived answer to the only question a
                   reader actually has — is this current, or a fossil. */
                last_error_at = McpHelpers.FormatUtcInstant(r.LastErrorTime),
                last_denied_at = McpHelpers.FormatUtcInstant(r.LastDeniedTime),
                denied_since_last_success = r.DeniedSinceLastSuccess,
                /* #3017's third term, and the whole reason this waited for #3010. rows_stored = 0 spans
                   two collectors that want opposite actions: one that read and found nothing, and one
                   that could not read. denied_since_last_success is what separates them, so the finding
                   sits directly beneath it and names which reading applies. Null when the collector
                   stored something — a note that fires on the healthy case is how a signal teaches
                   people to ignore it (FormatPeakCycleNote's own reasoning).

                   Composed from the shared formatter, like note_summary above, so the web table and any
                   other consumer cannot re-derive the sentence differently. Reading the predicate here
                   does not band on it: this is display text and HealthStatus never sees it. */
                output_finding = r.OutputFinding,
                /* #3819: whether this collector STOPPED producing, and the three facts behind it. A named
                   skip means one thing on a collector that never produced here (the Aurora
                   optional-extension class, a legitimate resting state) and the opposite on one that was
                   producing until a restart or an upgrade — and until now the row read the same both
                   ways. Worse, the band agreed with the benign reading for a full day: the ladder's skip
                   arms need a window with NO success in it, so a regressed collector never reaches them
                   and reads HEALTHY until its last productive cycle ages past the FAILING cutoff.

                   rows_in_prior_7d and the finding are null unless the flag is true. The rows figure is
                   rows_stored above, which on a regressed row is entirely pre-regression because a named
                   skip stores nothing; served under its own name only where that reading holds, so the
                   name cannot claim a scope the row does not support. last_productive_at rides
                   unconditionally — "when did this last store anything" is worth answering on every row.

                   Composed from the shared classifier, like output_finding and note_summary above, so no
                   consumer re-derives either the predicate or the sentence differently. */
                /* #3885 widened the flag from the skip class to EITHER regression class — a collector
                   recording SUCCESS with zero rows on three consecutive runs after a productive history
                   has stopped doing what it used to do, and that class is strictly harder to see because
                   its successes are fresh and no staleness reading moves. Darling's payload carries the
                   same four names off the same shared predicate, plus zero_row_success_runs, which rides
                   unconditionally: on a HEALTHY row below the N=3 boundary it is what says how close this
                   collector is to it. */
                regressed_from_productive = r.AnyRegression,
                last_productive_at = McpHelpers.FormatUtcInstant(r.LastProductiveTime),
                rows_in_prior_7d = r.AnyRegression ? r.RowsStored : (long?)null,
                regression_finding = r.AnyRegressionFinding,
                zero_row_success_runs = r.TrailingZeroRowSuccessRuns,
                /* #1837: what a NON-failing run reported — an enumeration that came back with 0 items,
                   items whose enumeration probe failed. note_count == total_runs means every run in the
                   window came back that way, which is the "collecting nothing for weeks" case that reads
                   as HEALTHY (correctly — an empty target is not a fault) and needs saying out loud. */
                last_note = r.LastNote,
                note_count = r.NoteCount,
                /* #1852: whether the store saw user databases on this target in the same window. The
                   fact that separates "nothing to collect" from "collecting nothing" — a caller
                   diagnosing an empty collector gets it as a boolean instead of parsing it out of the
                   sentence below. False also means "no inventory to go on", never "no databases". */
                target_has_user_databases = r.TargetHasUserDatabases,
                /* The same string both WPF grids render, composed on this side so the web dashboard and
                   any other consumer cannot re-derive it differently. */
                note_summary = CollectorHealthClassifier.FormatCollectionNote(
                    r.LastNote, r.NoteCount, r.TotalRuns, r.CollectorName, r.TargetHasUserDatabases, r.RecoveredNote),
                /* #2472: the per-database breakdown of a collector that fans out, null for one that does
                   not. A nested object rather than sibling fields so a consumer cannot read a slowest item
                   without the width it has to be judged against — the parts only mean something together.
                   #3502: `slowest_share_pct` is the verdict (the slowest item's share of the whole pass);
                   `dominance` stays as the evenness ratio, whose ceiling is `items` and which therefore
                   reads high at width with no concentration behind it. Field-for-field Darling's. */
                fanout = r.FanoutDominance is null ? null : new
                {
                    items = r.FanoutItems,
                    /* #5813: a query_store database whose read the time budget ended is stored under its plain
                       name (the column is an identity); the words are added here, from its budget-sized cost. */
                    slowest = QueryStoreReadBudget.RenderSlowestItem(r.CollectorName, r.SlowestItem, r.SlowestItemMs),
                    slowest_ms = r.SlowestItemMs,
                    run_ms = r.SlowestRunDurationMs,
                    slowest_share_pct = Math.Round(r.FanoutSlowestSharePercent!.Value, 2),
                    dominance = Math.Round(r.FanoutDominance.Value, 2)
                },
                /* #4938: the collector's run time, appended after the last field so nothing a consumer indexes by
                   position moved. run_at is the configured time as HH:MM on the monitored server's clock; null
                   means the collector has no run time. next_run_utc is when it is next due, UTC: the run time plus
                   the server's fixed spread, and the time of this read when the collector is due now. Null with a
                   run_at present means the collector is disabled. run_time_note is set only when a day was skipped:
                   no run for longer than the stale line while the next slot is still ahead. None of the three is a
                   band input. Field-for-field Darling's twin. */
                run_at = runTime?.RunAt,
                next_run_utc = runTime?.NextRunUtcText,
                run_time_note = runTime?.SkippedDayNote
            };

            /* #2296: the roll-up that makes half-rate collection visible. Every collector on a saturated
               server reads HEALTHY — from each one's own seat nothing is wrong — so the condition only
               existed as a service-log warning ("collection body has not completed … skipping relaunch").
               The verdict compares the collectors' combined execution demand (average duration amortized
               by cadence) against the minute the fastest cadence holds; heaviest_collectors names where
               the budget goes, which is the actionable half of the answer. */
            var (pressure, heaviestRows) = LiteSweepPressure.From(rows);
            var heaviest = heaviestRows.Select(r => new
            {
                collector = r.Collector,
                avg_duration_ms = r.AvgDurationMs,
                p95_duration_ms = r.P95DurationMs,
                max_duration_ms = r.MaxDurationMs,
                frequency_minutes = r.FrequencyMinutes,
                /* #4938: the run time beside the shipped cadence it replaces for a daily collector; null when the
                   collector has none. */
                run_at = runTimeReadings.TryGetValue(r.Collector, out var heaviestRunTime) ? heaviestRunTime.RunAt : null,
                /* #2446: the ranking key said out loud, beside the single-run cost it is derived from. */
                amortized_ms_per_minute = r.AmortizedMsPerMinute,
                /* #2460: from the run that actually costs something (PeakRunMs, the p95 floored at the mean). */
                pct_of_sweep_budget_per_run = r.PctOfSweepBudgetPerRun
            });

            /* #2446: the collector that owns the most of ONE sweep, which is a different collector from
               the ones above whenever it is infrequent enough for amortization to hide it. Named on every
               server, not only on BODY_OVERRUN — knowing where a body's time concentrates is worth having
               before it is a problem, and this is exactly the row heaviest_collectors ranks out of sight. */
            var peakCollector = pressure.PeakCollectorName == null ? null : new
            {
                collector = pressure.PeakCollectorName,
                /* #2460: what one aligned body is charged for this collector — its p95, floored at its
                   mean — with the mean kept beside it, because on a bimodal collector the GAP between
                   the two is the finding. amortized_ms_per_minute stays derived from the mean: that is
                   what amortization means, and a rate built from a tail would claim work the server
                   never sustains. */
                peak_run_ms = Math.Round(pressure.PeakCollectorPeakRunMs, 0),
                avg_duration_ms = Math.Round(pressure.PeakCollectorAvgDurationMs, 0),
                frequency_minutes = pressure.PeakCollectorFrequencyMinutes,
                amortized_ms_per_minute = Math.Round(pressure.PeakCollectorAvgDurationMs / pressure.PeakCollectorFrequencyMinutes, 0),
                pct_of_sweep_budget_per_run = Math.Round(pressure.PeakCollectorPeakRunMs / SweepPressureClassifier.SweepBudgetMs * 100.0, 1)
            };
            var peakCycleNote = SweepPressureClassifier.FormatPeakCycleNote(pressure);

            /* #3013: the alerting layer's own store reads, which appear on no other health surface. A
               condition check that cannot read the store logs one line and skips - correctly, since firing
               on absent evidence fabricates an alert - but the skip is not a collector run, so it writes no
               collection_log row and every field above this line stays green while the alert pass goes
               blind one condition at a time. The key is derived the way THIS SKU's alert pass derives it
               (MainWindow.AlertEngine.cs's summary.ServerId.ToString()), so the read and the write land in
               the same bucket; Lite.Tests' AlertReadFailureSurfaceTests pins that agreement from source rather than
               trusting it. Lite's alert reads hit the local DuckDB store, so the deadline stratification
               #3013 measured on a Postgres store does not apply here - but the SURFACE gap did, and this
               block is a parity change, not a port of the mechanism. */
            var alertReads = AlertReadFailureCounter.Shared.ReadFor(resolved.ServerId.ToString());
            /* #5643: the collection loop's late cycles over the last 24 h. Their rows are not collectors, so the collector
               rows above never carry them. */
            /* #5735: the one supplementary figure in the payload (the collector rows, the sweep verdict and the caveats are the
               answer), so a failed read degrades the block to status "unavailable" with its figures null instead of removing the
               payload from the tool an operator reaches for when collection looks wrong. Darling's twin does the same. */
            var skippedCycles = await ReadSkippedCyclesOrNullAsync(
                () => dataService.GetSkippedCycleSummaryAsync(resolved.ServerId));
            var alertReadFinding = AlertReadFailureCounter.FormatFinding(alertReads);

            /* #3691: wraps the whole payload rather than sitting in it as a property — McpHelpers.JsonOptions
               WRITES nulls, so a property would ship analysis_caveats: null on every clean answer — and it reads
               the process-wide ledger because the scheduled sweep builds a fresh analysis service per pass.
               A different layer from the collector rows above: 43 healthy collectors above a family the pass timed out reading. */
            /* #6180, #12204, #12214: full_detail serves ~30 fields for every collector (52 KB measured), past the shared response target.
               Past the budget whole rows are left off by need: the appended rows first, then the healthy rows, the explained zeros, the
               HEALTHY rows that need a look, the rows with a band other than HEALTHY, and last the rows with an error or a denial. The
               logged rows come first in collectorRows and rank by their own state, the rows appended after them rank last, and the reply
               says how many rows it kept and names every row it leaves off. */
            var collectorRows = result.ToList();
            var cutEntries = collectorRows
                .Select((row, index) => index < shownRows.Count
                    ? (Row: row, Name: shownRows[index].CollectorName, Rank: CollectionHealthCutRank(shownRows[index]))
                    /* #13491: a missed row follows shownRows and is cut like a row with a band other than HEALTHY. */
                    : (Row: row, Name: McpResponseBudget.CollectorNameOf(row, McpHelpers.JsonOptions), Rank: index < shownRows.Count + missedRows.Count
                        ? McpResponseBudget.CollectionHealthCutRank(false, false, CollectorDetailNote.NoRecentRunStatus, 0, 0)
                        : McpResponseBudget.CutAppended))
                .ToList();
            /* #6254: the Query Store collector's newest read source, when it has one (the row carries it from the health read). Empty with the
               replica setting off, and then the reply is the one it was before. */
            var readSources = rows
                .Where(r => !string.IsNullOrWhiteSpace(r.ReadSource))
                .ToDictionary(r => r.CollectorName, r => r.ReadSource!, StringComparer.Ordinal);
            return McpResponseBudget.FitPrefixByRank(cutEntries, e => e.Rank, (keptEntries, leftOffEntries) => McpHelpers.WithTrueFlags(McpHelpers.WithCollectorReadSource(JsonSerializer.Serialize(CollectionCaveatLedger.Shared.Attach(McpResponseBudget.WithNamesAfter(new
            {
                server = resolved.DisplayName,
                /* #7590: set only while the in-process check says the server is unreachable; the collector rows are the last runs from before. */
                server_connection = serverConnection,
                /* #3453: the build-attribution read, and deliberately the same block Darling's twin
                   carries - the two SKUs' descriptions are pinned byte-identical, so a block the shared
                   text documents has to exist on both or the text lies to one SKU's callers. On this SKU
                   the version is the app assembly's informational version through the same mechanics as
                   Darling's --version read (Lite has no version verb; ProductVersion below is that read's
                   twin), stamped from the same one declaration every project in the tree inherits. */
                service = new
                {
                    version = ProductVersion(),
                    /* The SAME instant alert_read_health.counting_since carries below, deliberately: both
                       mean "when this process came up", and a second clock for one fact would put two
                       near-identical stamps on one payload whose skew a reader would have to explain
                       away. Round-trip "o", matching every other stamp on this response. */
                    started_at = alertReads.CountingSinceUtc.ToString("o"),
                    /* This SKU's compiled expectation - the DuckDB initializer's rung, Lite's spelling of
                       the fact StorageVersion.SchemaVersion is on Darling. The constant, never a literal,
                       so the field moves with every future migration by construction; the initializer's
                       own startup migration pass is what makes the store agree with it. */
                    compiled_schema_version = DuckDbInitializer.CurrentSchemaVersion
                },
                /* #3013: a BLOCK rather than flat fields, unlike #3017's row-level output figures. There the
                   denominator (total_runs) was already on the row, so nesting the numerator away from it
                   would have split a ratio; here neither number exists on the response yet, so the block is
                   what keeps them together. Deliberately not a band and not a status input: any threshold
                   over it would have to guess how many blind reads make alerting unhealthy, and a wrong
                   guess on THIS surface fails in the direction #3013 is about. */
                alert_read_health = new
                {
                    /* Both scopes, because the two answer different questions and neither substitutes. The
                       per-server number is the actionable unit and matches this tool's scope; the instance
                       number is the only home a failure belonging to no server has. On Lite every counted
                       read is per-server (the fleet-scoped store self-alerts are Darling's, and Lite has no
                       twin of them), so instance_read_failures here is the sum across this app's servers
                       rather than that sum plus a fleet bucket - the field means the same thing and is
                       reported for the same reason, and keeping it makes the two SKUs' payloads one shape. */
                    server_read_failures = alertReads.ServerReadFailures,
                    server_alert_passes = alertReads.ServerAlertPasses,
                    instance_read_failures = alertReads.InstanceReadFailures,
                    /* The currency term, and the reason a count alone would be misread: this figure never
                       ages out of a window, so without a stamp beside it a healed episode from days ago and
                       one still in progress read identically. Exactly last_error's #3010 lesson.

                       Round-trip "o", matching last_success / last_error_at / last_denied_at on the full
                       collector rows and last_success on the compact rows of this same response, which keep
                       full precision. A raw DateTime would serialize to an ISO string too, but with
                       trailing zeros trimmed, so two timestamps on one payload would carry different
                       precision guarantees for no reason. The partial rows (collectors that need a look)
                       are the exception: they write whole-second, truncated times, which nothing reads
                       below a second. */
                    last_failure_at = alertReads.LastFailureAtUtc?.ToString("o"),
                    last_failure_read = alertReads.LastFailureRead,
                    /* How long the newest failing read ran before it faulted. Reported on Lite for the same
                       reason the counts are - one payload shape across both SKUs - but it does NOT carry
                       the same reading here: Lite's alerting reads go through LiteAlertReadAdapter into the
                       local DuckDB store with NO command deadline of their own, so an elapsed here is a
                       plain duration - useful for seeing that a read has become slow, and not evidence
                       about who ended it. Darling's alert pass does set a deadline, which is what makes the
                       figure a client-versus-server discriminator there.

                       That split is stated in the tool DESCRIPTION too, not only here. The descriptions are
                       pinned byte-identical across the SKUs, so a caveat that lived only in this comment
                       would leave the text an MCP caller actually reads asserting the deadline framing on
                       a SKU that has no deadline - which it did, until review caught it.

                       Null exactly when last_failure_at is null, from the same value in the counter rather
                       than a matching test, so this response can never carry a duration belonging to no
                       event. */
                    last_failure_elapsed_ms = alertReads.LastFailureElapsedMs,
                    /* The fleet scope, reported here for the same reason the counts are - one payload shape
                       across both SKUs - and it reads differently on this one. Lite records exactly one
                       fleet-scoped read, the mute-rule reload, whose failure leaves the rules already in
                       force still in force and a rule written during the outage not yet honoured; the other
                       members of the set are Darling store self-alerts Lite has no twin of. So a nonzero
                       count here names that read rather than spanning a group, and the subtraction against
                       instance_read_failures gives Lite's own other-server population the same way. */
                    fleet_read_failures = alertReads.FleetReadFailures,
                    fleet_last_failure_at = alertReads.FleetLastFailureAtUtc?.ToString("o"),
                    fleet_last_failure_read = alertReads.FleetLastFailureRead,
                    /* A plain duration on this SKU, like its per-server sibling above: Lite's alerting reads
                       carry no command deadline, so it says a read became slow and nothing about who ended
                       it. */
                    fleet_last_failure_elapsed_ms = alertReads.FleetLastFailureElapsedMs,
                    /* The instance count's currency term - the newest failure anywhere in this app whatever
                       its scope, and the only one that covers the failures on OTHER servers, which have no
                       count of their own here. It makes no claim about scope. */
                    instance_last_failure_at = alertReads.InstanceLastFailureAtUtc?.ToString("o"),
                    instance_last_failure_read = alertReads.InstanceLastFailureRead,
                    instance_last_failure_elapsed_ms = alertReads.InstanceLastFailureElapsedMs,
                    /* The floor under the zero. A restart resets these counts, so counting_since is what
                       says whether a zero covers weeks or ninety seconds. */
                    counting_since = alertReads.CountingSinceUtc.ToString("o"),
                    /* #3848's pair, rendered here for field parity and STRUCTURALLY ZERO on this SKU — which
                       is a property of Lite rather than of a quiet store, and the note says so. The retry
                       seam lives in Darling's alert-read adapter and exists because that pass sets a 10 s
                       command deadline on every store read; Lite's alerting reads go into the local store
                       with no command deadline at all, so there is no deadline for a read to cross and
                       nothing for a retry to re-ask. Rendered anyway because both SKUs' blocks carry one
                       field set — a client must not learn a different shape depending on which answered —
                       and because a missing field reads as an older build rather than as an inapplicable
                       measurement. */
                    retried_reads = alertReads.ServerRetriedReads,
                    instance_retried_reads = alertReads.InstanceRetriedReads,
                    finding = alertReadFinding,
                    note = AlertReadFailureCounter.WindowNote
                },
                skipped_cycles = SkippedCyclesBlock(skippedCycles),
                sweep_pressure = new
                {
                    busy_ms_per_minute = Math.Round(pressure.BusyMsPerMinute, 0),
                    busy_percent = Math.Round(pressure.BusyPercent, 1),
                    verdict = pressure.Verdict,
                    /* #2446: the second dimension, and deliberately NOT folded into verdict. verdict
                       answers "does sustained demand fit the cadence on average"; this answers "does one
                       scheduled body fit at all". They disagree exactly when an infrequent heavy collector
                       owns most of a single sweep — which an amortized number cannot see by construction,
                       since dividing by that collector's own long cadence is what makes it small. Its own
                       vocabulary (FITS / BODY_OVERRUN) so it can never be read as a fourth verdict band,
                       and its own field so a fleet scan can filter on it. */
                    peak_cycle_ms = Math.Round(pressure.PeakCycleMs, 0),
                    peak_cycle_percent = Math.Round(pressure.PeakCyclePercent, 1),
                    peak_cycle_risk = pressure.PeakCycleRisk,
                    peak_collector = peakCollector,
                    peak_cycle_note = string.IsNullOrEmpty(peakCycleNote) ? null : peakCycleNote,
                    heaviest_collectors = heaviest,
                    note = pressure.Verdict switch
                    {
                        SweepPressureClassifier.Saturated =>
                            "The collection body cannot finish inside its cadence: relaunches are skipped every cycle and this server collects at a multiple of its configured interval, while each collector above correctly reads healthy from its own seat. The lever is capacity or placement (lighter or fewer scheduled collectors, a longer cadence, or a collector closer to the target), not collector repair.",
                        SweepPressureClassifier.AtRisk =>
                            "The collection body's average demand is close to its cadence; variance will intermittently push it over, skipping relaunches and stretching the delivered interval.",
                        _ => null
                    }
                },
                /* #3017: the windows, said once for the whole array rather than repeated on all ~41
                   rows. It names the window rows_stored/runs_with_rows were counted over — the same
                   fixed trailing seven days as total_runs and the durations, out of one aggregate, so
                   cost and output on a row can never describe different runs — and DISCLAIMS the one it
                   did not read: get_collector_cost's hourly series over the caller's own days_back and
                   across every server at once. That disclaiming is #3027's discipline one level down; a
                   sentence claiming both windows were read here would be the same defect it was written
                   to avoid. It also says outright that rows are what a run STORED and never what the
                   monitored engine counted, because nothing on this surface measures the second. */
                output_note = CollectorHealthClassifier.OutputWindowNote,
                /* #4198: what the default cut left out and how to get it back, read fresh every call rather
                   than a static sentence — full_detail=true changes compactCount to 0, so the note always
                   describes what THIS response actually did instead of what the argument nominally requested. */
                collector_detail_note = full_detail
                    ? CollectorDetailNote.FullDetail
                    : CollectorDetailNote.Build(compactCount, shownRows.Count, partialCount, collectorRows.Count - shownRows.Count - missedRows.Count, explainedZeroCount, missedRows.Count),
                /* #6180: the response-size cut, observed. Null note and false flag when every collector fit.
                   #12204: a cut reply also carries collectors_omitted, the names of the rows left off, written after collectors_total. */
                truncated = leftOffEntries.Count > 0,
                collectors_returned = keptEntries.Count,
                collectors_total = collectorRows.Count,
                size_note = leftOffEntries.Count > 0
                    ? McpResponseBudget.CollectionHealthSizeNote(leftOffEntries.Count, collectorRows.Count, full_detail)
                    : null,
                collectors = keptEntries.Select(e => e.Row).ToList()
            }, "collectors_total", "collectors_omitted", leftOffEntries.Select(e => e.Name).ToList(), McpHelpers.JsonOptions), resolved.ServerId, McpHelpers.JsonOptions), McpHelpers.JsonOptions), readSources),
                ("never_ran_read_failed", !neverRanRead), ("run_times_read_failed", !runTimesRead))).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_collection_health", ex);
        }
    }

    /* Kept after get_collection_health, not before it: AsOfWindowAnchorTests slices a tool's source from its attribute to the next
       attribute, and the fleet form legitimately names DateTime.UtcNow (get_collection_health takes no as_of) so it must not sit
       inside get_daily_summary_range's slice. */
    /// <summary>#6074: the fleet form of get_collection_health. The twin of Darling's <c>GetCollectionHealthFleetAsync</c>: the same
    /// <see cref="CollectorFleetLiveness.LivenessSql"/> over <c>v_collection_log</c>, the same <see cref="CollectorFleetLiveness.Build"/>.</summary>
    private static async Task<string> GetCollectionHealthFleetAsync(
        LocalDataService dataService, ServerManager serverManager, string? collector_name, int hours_back, bool full_detail)
    {
        if (CollectorFleetLiveness.ValidateCollector(collector_name) is { } badCollector) return badCollector;
        var hoursError = McpHelpers.ValidateHoursBack(hours_back);
        if (hoursError != null) return hoursError;

        var collector = collector_name!.Trim();
        try
        {
            var windowEnd = DateTime.UtcNow;
            var windowStart = windowEnd.AddHours(-hours_back);
            var enabled = serverManager.GetEnabledServers();
            if (enabled.Count == 0)
            {
                return McpHelpers.Status("unavailable", "No enabled server is registered, so there is no fleet to report on.");
            }

            /* #12147: a collector whose stopped-producing check measures quiet time against its cadence is judged at the interval it is
               scheduled at on each server, the one the one-server rows carry. Every other collector keeps the shipped cadence. */
            var scheduled = CollectorHealthClassifier.IsActivitySourcedCollector(collector) && CollectorScheduleDefaults.All.ContainsKey(collector)
                ? dataService.CollectorFrequencyMinutes
                : null;
            var servers = new List<CollectorFleetLiveness.ServerFacts>();
            foreach (var s in enabled)
            {
                var id = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s));
                servers.Add(new CollectorFleetLiveness.ServerFacts(
                    id, s.ServerName, string.IsNullOrWhiteSpace(s.DisplayName) ? null : s.DisplayName,
                    await McpEngineCapability.EngineEditionAsync(dataService, id), null,
                    McpEngineCapability.AwsRdsKindOf(serverManager, id), McpEngineCapability.SqlMajorVersionOf(serverManager, id),
                    FrequencyMinutes: scheduled is null
                        ? null
                        : CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(
                            CollectorScheduleDefaults.ResolveFrequencyMinutes(collector, scheduled(id, collector), fleetOverride: null))));
            }

            var runs = await dataService.GetCollectorFleetLivenessAsync(collector, windowStart, windowEnd);
            return CollectorFleetLiveness.Build(collector, hours_back, windowStart, windowEnd, servers, runs, fullDetail: full_detail);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_collection_health", ex);
        }
    }

    /// <summary>The <c>status</c> word of a <c>skipped_cycles</c> block that was read.</summary>
    internal const string SkippedCyclesRead = "ok";

    /// <summary>
    /// The <c>status</c> word of a <c>skipped_cycles</c> block whose read failed: this server may have skipped slots and the
    /// read could not say. Every figure on that block is then null, which is not the zero a real empty window reports.
    /// </summary>
    internal const string SkippedCyclesUnavailable = "unavailable";

    /// <summary>
    /// #5735: runs the skipped-cycle read and returns null when it fails, so the caller can degrade the block instead of losing
    /// the payload. Cancellation propagates, every other failure is logged once and swallowed.
    /// </summary>
    internal static async Task<SkippedCycleSummary?> ReadSkippedCyclesOrNullAsync(Func<Task<SkippedCycleSummary>> read)
    {
        ArgumentNullException.ThrowIfNull(read);
        try
        {
            return await read();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("McpHealthTools",
                $"get_collection_health: the skipped-cycle read failed, so the skipped_cycles block reports status {SkippedCyclesUnavailable}: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// #5643: the <c>skipped_cycles</c> block of <c>get_collection_health</c>. Zero is a real answer (status ok, count_24h 0, the rest
    /// null) and the block is always present. A failed read is <paramref name="s"/> null: status unavailable and every figure null,
    /// never a zero. Same fields as Darling's twin.
    /// </summary>
    internal static object SkippedCyclesBlock(SkippedCycleSummary? s) => new
    {
        status = s is null ? SkippedCyclesUnavailable : SkippedCyclesRead,
        count_24h = s?.Count,
        slots_skipped_24h = s?.SlotsSkipped,
        last_at = McpHelpers.FormatUtcInstant(s?.LastAtUtc),
        last_slowest_step = s?.LastSlowestStep,
        last_slowest_step_ms = s?.LastSlowestStepMs,
        last_message = s?.LastMessage
    };

    /* #4198: the default-argument size cut for get_collection_health, which unlike a row-limited tool has no
       row to drop — every collector on the server is one row, and a health read must never hide one that is
       failing, stale, disabled or erroring by leaving it off the page. So the cut is per-FIELD instead: a
       collector this predicate calls boring gets the seven-field CompactCollectionHealthRow shape instead of
       the ~30-field full one. Every check here is a fact this window's aggregate already computed, not a new
       read, and each one guards against exactly the "erroring collector went quiet" failure #4198 warns about:
       HealthStatus alone is not enough, because Classify() bands WARNING only above a 20% error rate or a 0.5%
       abandon rate, or when the newest run's partial-database note says half or more of its databases failed
       (#4748), so a collector could carry a handful of errors, session-missing runs or abandoned cycles
       and still read HEALTHY. RowsStored > 0 (or a known event collector reading zero at rest) rules out the
       "non-event collector came back empty and needs a look" reading FormatOutputFinding would otherwise carry
       — dropped here specifically because it is the one non-obvious way a HEALTHY-banded row can still be
       worth a second look. HealthStatus == Healthy already implies AnyRegression is false (HealthStatus floors
       regressed rows to WARNING, #3819) and PermissionDeniedCount == 0 already implies
       DeniedSinceLastSuccess is false (it requires a PERMISSIONS run to exist), so neither is re-checked here
       — this predicate tests only what HealthStatus does NOT already cover. YieldCount is deliberately absent:
       a yield retries and is benign by design (#1805), unlike the counts checked here. #12153: a newest run whose own
       note says the collector never asked its source this cycle (IsDidNotLookNote) keeps the row out of the compact
       shape, which has no note key; a resting collector's counters and "no new events" notes do not. The newest run's
       note, not LastNote: a run that looked leaves either no note or a note without the did-not-look words, and LastNote
       would keep the old one. When the newest run is not a SUCCESS its note is null and the row is judged by its other
       signals. Field-for-field Darling's twin. */
    internal static bool IsCollectionHealthCompactEligible(CollectorHealthRow r) =>
        r.HealthStatus == CollectorHealthClassifier.Healthy
        && r.ErrorCount == 0
        && r.SessionMissingCount == 0
        && r.ExtensionMissingCount == 0
        && r.PermissionDeniedCount == 0
        && r.AbandonedCount == 0
        && !CollectorHealthClassifier.IsDidNotLookNote(r.LatestRunNote)
        && (r.RowsStored > 0 || CollectorHealthClassifier.IsEventCollector(r.CollectorName));

    /// <summary>#9086: the HEALTHY zero-row row whose output_finding explains the zero, so the note does not count it among the collectors that
    /// need a look. Field-for-field the twin product's predicate over the one shared rule.</summary>
    private static bool IsCollectionHealthExplainedZero(CollectorHealthRow r) =>
        CollectorHealthClassifier.IsExplainedZero(
            r.HealthStatus, r.CollectorName, r.RowsStored, r.TotalRuns, r.ErrorCount, r.SessionMissingCount,
            r.ExtensionMissingCount, r.PermissionDeniedCount, r.AbandonedCount, r.NoteCount);

    /// <summary>#12204, #12214: how soon the row is left off when the reply is over the budget, from its own state, the one compact predicate,
    /// the #9086 explained-zero predicate and its band (<see cref="McpResponseBudget.CollectionHealthCutRank"/>). Field-for-field Darling's twin.</summary>
    internal static int CollectionHealthCutRank(CollectorHealthRow r) =>
        McpResponseBudget.CollectionHealthCutRank(
            IsCollectionHealthCompactEligible(r), IsCollectionHealthExplainedZero(r), r.HealthStatus, r.ErrorCount, r.PermissionDeniedCount);

    /// <summary>The compact shape <see cref="IsCollectionHealthCompactEligible"/> rows get by default: enough to confirm the
    /// collector is fine and cheap. <c>compact: true</c> marks a shortened row, a full row never carries the property.</summary>
    private static object CompactCollectionHealthRow(CollectorHealthRow r, CollectorRunTimeReading? runTime) => runTime is null
        ? new
        {
            collector = r.CollectorName,
            status = r.HealthStatus,
            compact = true,
            total_runs = r.TotalRuns,
            rows_stored = r.RowsStored,
            avg_duration_ms = Math.Round(r.AvgDurationMs, 0),
            last_success = McpHelpers.FormatUtcInstant(r.LastSuccessTime),
        }
        /* #4938: a compact row exists to stay small, so two null keys on every one of ~40 rows would only make it
           bigger. A compact row carries the run time only when the collector has one, which is the row that needs it:
           a healthy daily collector is exactly what compacts by default. A compact row without the keys has none. It
           never carries run_time_note: a skipped day reads STALE or worse, so its row is never a compact one.
           Field-for-field Darling's twin. */
        : new
        {
            collector = r.CollectorName,
            status = r.HealthStatus,
            compact = true,
            total_runs = r.TotalRuns,
            rows_stored = r.RowsStored,
            avg_duration_ms = Math.Round(r.AvgDurationMs, 0),
            last_success = McpHelpers.FormatUtcInstant(r.LastSuccessTime),
            run_at = (string?)runTime.RunAt,
            next_run_utc = runTime.NextRunUtcText,
        };

    /// <summary>#4198: the shape a row that fails <see cref="IsCollectionHealthCompactEligible"/> gets by default, cut down to what
    /// says a collector is wrong and since when. <c>partial_detail: true</c> marks it, deliberately not <c>compact</c>, which means
    /// "healthy, nothing to report": a caller scanning for <c>compact != true</c> must never skip a row that needs a look
    /// (CollectionHealthPayloadBudgetLiveTests). #5748: the row omits every key whose value is null, false or 0, except collector,
    /// status, partial_detail, total_runs and errors. full_detail=true restores every field.</summary>
    internal static Dictionary<string, object?> PartialCollectionHealthRow(CollectorHealthRow r, CollectorRunTimeReading? runTime)
    {
        /* OutputFinding recomputes FormatOutputFinding's sentence on every access -- read it once rather than
           twice (preview, then the truncated comparison). */
        var outputFinding = r.OutputFinding;
        /* #5748: a partial row names only the keys that say something. A key whose value is null, false or 0 is left
           out, because spelling out ~10 such keys on every row that needs a look cost about a third of the answer, and
           with every collector in that state the worst case passed the default budget as collectors were added. The
           identity keys below are the exception and are always present: collector, status, partial_detail, total_runs
           and errors (errors is 0 on a row that is partial for another reason, and that 0 is the answer). A missing key
           therefore means null, false or 0; full_detail=true returns every field. This replaces #4198's follow-up rule
           that every partial row carries the same keys so a reader can compare them: the comparison now reads a missing
           key as its default. Field-for-field Darling's twin. */
        var row = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["collector"] = r.CollectorName,
            ["status"] = r.HealthStatus,
            ["partial_detail"] = true,
            ["total_runs"] = r.TotalRuns,
            ["errors"] = r.ErrorCount,
        };
        /* #4198 follow-up: IsCollectionHealthCompactEligible fails a HEALTHY row on session-missing runs, abandoned
           cycles, or a denial even after a later success, so each of the three has a field here for the row to say why
           it is partial. Same names and formats FullCollectionHealthRow uses, so a caller already reading the full
           shape does not learn a second vocabulary for the same facts. */
        AddUnlessDefault(row, "session_missing", r.SessionMissingCount);
        AddUnlessDefault(row, "abandoned", r.AbandonedCount);
        AddUnlessDefault(row, "rows_stored", r.RowsStored);
        /* #7643: the times to the whole second, Darling's twin: the fraction digits cost the worst case about 800 B of the budget. */
        AddUnlessDefault(row, "last_success", WholeSecond(r.LastSuccessTime));
        AddUnlessDefault(row, "last_error", McpHelpers.Truncate(r.LastError, ErrorMessagePreviewLength));
        /* The two truncated flags are written as plain indexer assignments, the form McpPayloadContractCensusTests reads
           a payload key from, so the census still sees these cut keys. */
        if (r.LastError is not null && r.LastError.Length > ErrorMessagePreviewLength)
            row["last_error_truncated"] = true;
        AddUnlessDefault(row, "last_error_at", WholeSecond(r.LastErrorTime));
        AddUnlessDefault(row, "last_denied_at", WholeSecond(r.LastDeniedTime));
        AddUnlessDefault(row, "denied_since_last_success", r.DeniedSinceLastSuccess);
        AddUnlessDefault(row, "regressed_from_productive", r.AnyRegression);
        /* #4620: the flag used to ride here without the sentence that explains it, so a WARNING row whose only issue
           was a regression said nothing about why. Whole, not previewed like output_finding: both regression
           sentences are fixed templates around a count, an instant and a status word (about 200 characters at most),
           and only a regressed row carries one at all. */
        AddUnlessDefault(row, "regression_finding", r.AnyRegressionFinding);
        /* #5646: the recovery sentence, with the last failure time. */
        AddUnlessDefault(row, "recovered_note", r.RecoveredNote);
        /* #12153: a did-not-look note is a fixed short sentence, so it rides whole with the count of runs that left a note.
           The gate is the newest run's own note. LastNote is the newest noted run's text, which is the newest run's note
           except when two SUCCESS rows share the newest instant. Any other note stays off the partial row: a resting
           collector writes one on most runs. Darling's twin. */
        if (CollectorHealthClassifier.IsDidNotLookNote(r.LatestRunNote))
        {
            AddUnlessDefault(row, "last_note", r.LastNote);
            AddUnlessDefault(row, "note_count", r.NoteCount);
        }
        AddUnlessDefault(row, "output_finding", McpHelpers.TruncateAtWord(outputFinding, OutputFindingPreviewLength));
        if (outputFinding is not null && outputFinding.Length > OutputFindingPreviewLength)
            row["output_finding_truncated"] = true;
        /* #4938: a partial row carries the run time only when the collector has one, like a compact row. A collector
           with none has nothing to add, and the keys are omitted by the rule above anyway. run_time_note rides with
           them: only a collector with a run time can skip a day, and the note is null unless a day was skipped. A
           skipped day reads STALE or worse, so its row is never a compact one: the note has no compact twin. The full
           row always carries it. */
        if (runTime is not null)
        {
            AddUnlessDefault(row, "run_at", runTime.RunAt);
            AddUnlessDefault(row, "next_run_utc", runTime.NextRunUtcText);
            AddUnlessDefault(row, "run_time_note", runTime.SkippedDayNote);
        }
        return row;
    }

    /// <summary>#7643: a partial row's time to the whole second. #11487: always UTC with the Z, like the full row's (a stored time is
    /// Kind=Unspecified, and the "K" suffix printed nothing for it). Field-for-field Darling's twin.</summary>
    private static string? WholeSecond(DateTime? value) =>
        value is { } instant
            ? DateTime.SpecifyKind(instant, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture)
            : null;

    /// <summary>#5748: adds a partial row's key unless the value is null, false or 0. Three overloads rather than one
    /// object check, so a number is compared as a number and a bool as a bool. Field-for-field Darling's twin.</summary>
    private static void AddUnlessDefault(Dictionary<string, object?> row, string key, string? value)
    {
        if (value is not null) row[key] = value;
    }

    private static void AddUnlessDefault(Dictionary<string, object?> row, string key, bool value)
    {
        if (value) row[key] = true;
    }

    private static void AddUnlessDefault(Dictionary<string, object?> row, string key, long value)
    {
        if (value != 0) row[key] = value;
    }

    /// <summary>#4198, matching Darling's twin exactly: the raw driver/engine error text both get_collection_log's
    /// error_message and get_collection_health's PartialCollectionHealthRow.last_error preview to this length by
    /// default (get_collection_log's full_text=true opts back in; get_collection_health's full_detail=true
    /// does).</summary>
    private const int ErrorMessagePreviewLength = 500;

    /// <summary>#4198: PartialCollectionHealthRow.output_finding's preview length, shorter than <see cref="ErrorMessagePreviewLength"/>
    /// because it previews a template sentence and was the dominant cost on a fixture where every row needs a look.</summary>
    private const int OutputFindingPreviewLength = 200;

    [McpServerTool(Name = "get_collection_log"), Description("Raw per-run collector log: duration split into monitored-server and store-write time, rows, status, error. NEWEST FIRST by default; min_duration_ms flips it to SLOWEST FIRST, ranked by cost. hours_back is the ask; oldest/newest_returned_collection_time bound what you actually got, under a min_duration_ms floor that is the cost-ranked sample's age, not reach. Filters apply before the cap; truncated/run_count reflect matches. status is the failure filter: an unknown value is refused, never silently empty. get_collection_health is the rollup; this is the underlying runs. <<GUIDE>> Gets the RAW per-run collection log for a server, NEWEST FIRST by default and SLOWEST FIRST whenever min_duration_ms is supplied: one row per collector run with its total duration, the part spent querying the monitored server, the part spent writing to the local store, rows collected, status and any error. error_message is a preview by default (ErrorMessagePreviewLength characters, error_message_truncated marks a cut); full_text returns it whole. get_collection_health rolls these into a per-collector verdict; this is the underlying runs, which is what you need when the rollup says healthy and collection still looks wrong, or when you want to see what a collector was doing during a specific incident window. READ THE PAGE-SPAN FIELDS BEFORE CONCLUDING ANYTHING FROM THE ROWS. hours_back is the span you ASKED for; oldest_returned_collection_time and newest_returned_collection_time bound the page you GOT, and the row cap can make those wildly different: enough collectors writing often enough will satisfy a 24-hour request out of the last few seconds of activity. truncated says the cap bit; the two timestamps say what the page holds. THE TWO FIELDS MEAN DIFFERENT THINGS UNDER THE TWO ORDERINGS and the difference matters: under the default newest-first ordering the page is a contiguous slice of the window's tail, so oldest_returned_collection_time IS how far back this read reached; under a min_duration_ms floor the page is a cost-RANKED sample drawn from the whole window, so it tells you how old the slowest matching runs are and NOTHING about reach. Read order to know which you have. Neither field is a window floor: nothing here probes for the oldest row the window could have held. A read whose newest and oldest are seconds apart has told you nothing about the window you named, and raising limit does NOT fix it under the default ordering because the slow runs are not the recent ones: min_duration_ms is the knob for that, because supplying it ranks by duration instead of by time. All THREE filters are applied in SQL, BEFORE the cap, so truncated and run_count describe the MATCHING rows rather than the unfiltered window. order names which ordering you got, so a caller never has to infer it from the filters it sent. status IS THE FAILURE-HUNTING FILTER and the reason to reach for this tool during an incident: 'show me the failures' is the most common question asked of this log, and without it a caller pages the newest-first tail eyeballing status, which the page-span contract above explains cannot work, because the cap covers a fraction of the window and raising limit does not reach a failure that is not recent. Pass one of SUCCESS, SKIPPED, YIELDED, ABANDONED, ERROR, PERMISSIONS, EXTENSION_MISSING, SESSION_MISSING, WARNING (case-insensitive); an unknown value is REFUSED and the refusal names the whole set, rather than being applied as an equality filter that returns an empty page a caller would read as 'no failures'. get_collection_health is not this question's answer either: it carries one last_error per collector over a rollup, not the runs, their timestamps or their sequence, which is what says whether every collector failed at once or one collector failed all night. A status filter changes the page from a contiguous tail to a filtered one, so read the two page-span timestamps the same way you would under a duration floor. The filter you sent is echoed back as status_filter (not status, which on an empty result is the miss word instead), in the stored UPPERCASE spelling whatever case you sent. Two of those statuses are Darling-only in practice, EXTENSION_MISSING and WARNING are written by PostgreSQL collectors and the fleet-maintenance passes, neither of which exists on this SKU, and they are accepted rather than refused here so the vocabulary is ONE set on both products: a filter that matches nothing on this SKU is an honest empty answer, where a refusal would teach a caller the value does not exist. One precision on sql_duration_ms, which Darling's twin of this tool states at length: on the collectors that enumerate databases it is the driver's per-item stopwatch, which also wraps the per-database watermark refresh - a read against the LOCAL store, so a small part of it is not the monitored server. What does NOT apply here is the large part: this SKU never enables the deferred plan-XML or statement-text fetches, so none of the store probe or write-back that dominates Darling's figure for query_store is in this one, and there is nothing here to attribute. Five parameters carry more guidance than their 200-character cap allows; the rest of each below. collector_name: A name this server has never run returns the no-matches status rather than a quiet-window one. min_duration_ms: Applied in SQL before the cap. 0 is a real value: it admits every run and is how you ask for the whole window ranked by cost. A negative is refused. Omit for no floor and newest-first order. status: THE FAILURE FILTER, 'show me the failures' is what this log exists to answer, and paging the newest-first tail cannot reach a failure that is not recent. An unknown value is REFUSED, naming the accepted set, rather than applied as a filter that matches nothing. Omit for every status. server_name: Omitted, blank, or \"*\" reads the WHOLE FLEET (every enabled server's runs, merged and ranked together, each row carrying server_name) matching Darling's twin exactly (Lite has no (fleet) maintenance sentinel to protect). limit: Default McpResponseBudget.CollectionLogPerServerDefaultLimit (58) for one server, matching Darling's twin. The fleet-wide form (server_name omitted or \"*\") defaults instead to McpResponseBudget.CollectionLogFleetDefaultLimit, sized the same way; pass limit explicitly for more rows either way. read_source: a Query Store run that read a replica carries where its rows came from, for example \"replica 12, primary 2\"; absent on every other run." + McpHelpers.UtcStampsDescription)]
        public static async Task<string> GetCollectionLog(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name. Omit or pass \"*\" for the WHOLE FLEET (every enabled server's runs, merged; see tool guide).")] string? server_name = null,
        [Description("Hours of history. Default 24. No upper bound (this read exists to look further back than the 168-hour reads allow); a negative or zero value is refused rather than read as its absolute value.")] [HoursBackLimit(HoursBackLimitAttribute.None)] int hours_back = 24,
        [Description("Maximum rows to return, applied after the filters. Default 58 for one server; the fleet-wide form (server_name omitted or \"*\") defaults lower: see tool guide.")] int? limit = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        /*
            APPENDED after as_of rather than grouped beside `limit`, matching Darling's twin and for the same
            reason it gives: as_of and collector_name are both `string?`, so a C# call site passing the anchor
            POSITIONALLY would silently rebind it to the collector filter and compile without a word. MCP
            invokes by name, so the position costs a client nothing; a positional C# caller is the only
            observer, and appending keeps every existing one meaning what it already meant.
        */
        [Description("Limit to one collector, matched EXACTLY (query_store, plan_correction, wait_stats, the names get_collection_health lists). Omit for every collector.")] string? collector_name = null,
        [Description("Return only runs whose total duration_ms is at or above this floor, AND rank the page SLOWEST FIRST rather than newest first: a floor under newest-first ordering still cannot reach the tail.")] double? min_duration_ms = null,
        /*
            #3869, APPENDED for the reason collector_name was, and word-for-word Darling's twin: every filter
            joins the end of this list so no positional C# caller changes meaning, and the two SKUs describe
            one parameter one way.
        */
        [Description("Limit to runs with this status, matched case-insensitively against the log's own vocabulary: SUCCESS, SKIPPED, YIELDED, ABANDONED, ERROR, PERMISSIONS, EXTENSION_MISSING, SESSION_MISSING, WARNING.")] string? status = null,
        /* #4198, APPENDED for the reason collector_name and status were, matching Darling's twin exactly. */
        [Description("Return each run's error_message in full instead of a preview. Default false.")] bool full_text = false)
    {
        /* #4199, matching Darling's twin exactly: server_name omitted, blank or "*" means every enabled
           server merged and ranked together, each row carrying server_name, instead of "auto-select the
           lone server" or "which server did you mean". Lite has no (fleet) maintenance sentinel to protect
           here (that population is Darling-only), so this check is unconditional. */
        if (string.IsNullOrWhiteSpace(server_name) || server_name.Trim() == "*")
        {
            return await GetCollectionLogFleetAsync(
                dataService, serverManager, hours_back, limit ?? McpResponseBudget.CollectionLogFleetDefaultLimit,
                as_of, collector_name, min_duration_ms, status);
        }

        /* limit is nullable so the fleet branch above and this per-server branch can default it
           differently, matching Darling's twin exactly — see its comment for why. */
        var effectiveLimit = limit ?? McpResponseBudget.CollectionLogPerServerDefaultLimit;

        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* Same shared row-cap contract as Darling's twin: reject out of range, do not silently clamp. */
        var invalidLimit = McpHelpers.ValidateTop(effectiveLimit);
        if (invalidLimit != null) return invalidLimit;

        /* And the same contract for the floor, one step further on: supplying it also switches the ORDERING,
           so a negative quietly read as "no floor" would hand back a duration-ranked full page with nothing
           to say the filter was ignored. Darling's twin refuses the same value with the same words. */
        var invalidFloor = McpHelpers.ValidateMinMs(min_duration_ms, "min_duration_ms");
        if (invalidFloor != null) return invalidFloor;

        /*
            #3869, and Darling's twin refuses the same value with the same words. The status VALUE is
            validated as loudly as #3870 makes an unknown ARGUMENT NAME a hard error, deliberately: an
            unknown key and an unknown value are the same caller mistake with the same quiet failure mode,
            a read that looks like it answered. An equality filter on a misspelled status returns an empty
            page, and on THIS tool that page reads as "no failures in the window" — the most dangerous false
            negative this surface can produce, since the caller asked during an incident. The whole set is
            printed because a caller cannot otherwise discover a vocabulary the store's writers define.

            The set is the SHARED one, not a Lite subset, even though two of its members are never written
            on this SKU: one vocabulary on both products means a caller moving between them is not taught
            that a value does not exist, and an honest empty answer is the right response to a status this
            store simply has no rows for.
        */
        var invalidStatus = McpHelpers.ValidateChoice(
            status, EnumeratedCollectorDriver.CollectionLogStatuses, "status");
        if (invalidStatus != null) return invalidStatus;

        /* ValidateUncappedWindow, deliberately NOT ValidateWindow. These three reads have never capped
           hours_back, so routing them through the shared validator would impose the 168-hour ceiling every
           other read carries and take reach away from exactly the read whose premise is looking FURTHER back
           than the default. What they no longer do is Math.Abs() a negative span (#3541 A13): a window that
           ends before it starts is a caller error, and flipping the sign answered a different question with
           nothing to say so. Refused, with Darling's twin's words. */
        var anchorError = McpHelpers.ValidateUncappedWindow(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        try
        {
            var hours = hours_back;

            /* Over-fetch by one so truncation is observed, not inferred -- see Darling's twin. The filters go
               INTO the read for the same reason they do there: the over-fetch is then of the FILTERED set, so
               `truncated` keeps meaning "more rows match than you were given" rather than "more rows were in
               the window", which is a different sentence under the same field name. */
            var rows = await dataService.GetRecentCollectionLogAsync(
                resolved.ServerId, hours, maxRows: effectiveLimit + 1, asOfUtc: windowEnd,
                collectorName: collector_name, minDurationMs: min_duration_ms, status: status);
            var truncated = rows.Count > effectiveLimit;
            if (truncated) rows = rows.Take(effectiveLimit).ToList();
            /* #8571, Darling's twin: runs_total is the runs that matched the filters in the window, counted only when the over-fetch saw more than the limit. */
            long matchingRuns = rows.Count;
            if (truncated)
            {
                matchingRuns = Math.Max(rows.Count, await dataService.CountRecentCollectionLogAsync(
                    resolved.ServerId, hours, asOfUtc: windowEnd, collectorName: collector_name, minDurationMs: min_duration_ms, status: status));
            }

            var filtered = !string.IsNullOrWhiteSpace(collector_name) || min_duration_ms is not null
                || !string.IsNullOrWhiteSpace(status);

            /* #4966: where this server's run log starts for the window. The probe reads the log itself (v_collection_log, on
               collection_time; the relation names no collector, so it is the row-only probe) over the window the read took, and it
               ignores the collector, duration and status filters on purpose: the notice says where the LOG starts, not where one
               collector's or one status's runs do. A run is stamped with its own time, so no run can be older than the probe's
               floor: the plain notice fits, not the event-time form. The window is uncapped, so one past the log's retention is
               exactly what this reports. The fleet form (server_name omitted or "*") names no server and carries no notice: there
               is no one server's start to give (see GetCollectionLogFleetAsync). */
            var requestedStart = windowEnd.AddHours(-hours);
            Task<McpQueryTools.McpWindowNotice> NoticeAsync(bool emptyAnswer) => McpQueryTools.WindowNoticeAsync(
                () => dataService.GetQueryWindowFloorAsync(QueryWindowRelation.CollectionLog, resolved.ServerId, requestedStart, windowEnd),
                requestedStart, windowEnd, "collection_log", emptyAnswer: emptyAnswer);

            if (rows.Count == 0)
            {
                /*
                    Zero rows is THREE different facts wanting different responses. A server that collected
                    and was simply quiet in THIS window is a true negative and the move is to widen it; a
                    server with no log rows at all has never collected, which is a fault, and telling that
                    caller "nothing in the last 24 hours" sends them off widening a window that will never
                    fill. Darling's twin makes the same distinction with the same words -- a user moving
                    between the SKUs must not be told a different story about the same state.

                    The third is a filter that matched nothing. A misspelled collector_name or a floor above
                    every run in the window reaches the same zero, and the quiet-window sentence would then
                    assert the window is quiet on a read that never looked at the whole window. Same words as
                    Darling's twin, and the filters are named back because the caller cannot otherwise tell a
                    rejected value from an honestly empty match.

                    THE NEVER-COLLECTED CHECK COMES FIRST, ahead of the filter branch, and the order is the
                    whole correctness of this block. A fault outranks a miss: on a server that has never
                    collected, "unfiltered runs may well exist -- drop them to see what the window holds" is
                    FALSE and sends the caller to unfilter a window that will never fill. That is the same
                    defect the two original branches exist to prevent, reintroduced by the branch added to
                    prevent it -- so the filters can only ever narrow the answer given to a server that HAS
                    collected. Same order as Darling's twin.
                */
                var everCollected = await dataService.HasAnyCollectionLogAsync(resolved.ServerId);

                if (!everCollected)
                {
                    return await McpQueryTools.AddedAfterRangeOrAnswerAsync(dataService, resolved.ServerId, windowEnd.AddHours(-hours), windowEnd, McpHelpers.Status(
                        "unavailable",
                        $"No collector runs have EVER been recorded for {resolved.DisplayName}. This is not an empty window: collection has not run at all for this server. Check that collection is running and that the server is enabled; get_collection_health will be equally empty until it does."));
                }

                /* #12948: a window with no logged run of any collector was not watched, whatever the filters were. */
                var windowHoldsRuns = filtered && await dataService.CountRecentCollectionLogAsync(
                    resolved.ServerId, hours, asOfUtc: windowEnd, collectorName: null, minDurationMs: null, status: null) > 0;

                if (windowHoldsRuns)
                {
                    var filteredNotice = await NoticeAsync(emptyAnswer: true);
                    return McpHelpers.Status(
                        "empty",
                        $"No collector runs on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours, "hour"))} matched {McpHelpers.DescribeCollectionLogFilters(collector_name, min_duration_ms, status)}. This says nothing about the window as a whole: the filters were applied, so unfiltered runs may well exist. Drop them to see what the window holds, and check collector_name against the names get_collection_health lists, since it is matched exactly.",
                        filteredNotice.AsHints());
                }

                var emptyNotice = await McpQueryTools.WindowNoticeAsync(
                    () => Task.FromResult<DateTime?>(null), requestedStart, windowEnd, "collection_log", emptyAnswer: true) with { WindowState = "not_held" };
                return await McpQueryTools.AddedAfterRangeOrAnswerAsync(dataService, resolved.ServerId, requestedStart, windowEnd, McpHelpers.WatchedStatus(McpHelpers.Status(
                    "empty",
                    emptyNotice.QuietUnlessCut(
                        factual: $"No collector runs recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours, "hour"))}",
                        coveredClaim: "."),
                    emptyNotice.AsHints())));
            }

            var notice = await NoticeAsync(emptyAnswer: false);

            var result = rows.Select(r => new
            {
                collector = r.CollectorName,
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                duration_ms = r.DurationMs,
                /*
                    The split matters more than the total: a collector slow because the monitored server
                    is slow needs a different fix from one slow because the store is, and the total alone
                    cannot tell them apart. Named store_duration_ms rather than duckdb_duration_ms so the
                    two SKUs advertise ONE field name for one meaning -- the storage engine differs, the
                    question the caller is asking does not.
                */
                sql_duration_ms = r.SqlDurationMs,
                store_duration_ms = r.DuckDbDurationMs,
                rows_collected = r.RowsCollected,
                status = r.Status,
                /* #4198, matching Darling's twin exactly: a preview by default, full_text opts back into
                   the whole field. */
                /* #7416, matching Darling's twin: error_message is a run that did not succeed, run_note is what a SUCCESS run left. */
                error_message = full_text ? CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage) : McpHelpers.Truncate(CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage), ErrorMessagePreviewLength),
                error_message_truncated = !full_text && CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage) is { } errText && errText.Length > ErrorMessagePreviewLength,
                run_note = full_text ? CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage) : McpHelpers.Truncate(CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage), ErrorMessagePreviewLength),
                run_note_truncated = !full_text && CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage) is { } noteText && noteText.Length > ErrorMessagePreviewLength,
            });

            /* #6180: a large limit (1000 measured at 70-86 KB) passes the shared response target, so the newest-first (or
               slowest-first) prefix of whole runs that fits is served, with the page fields describing what was served. */
            var runRows = result.ToList();
            /* A page with a duration floor is ranked slowest first, so moving as_of to its oldest run would skip runs. */
            string RestOfTheRuns(int kept)
            {
                McpResponseBudget.ReadOnFilter[] filters = [new("collector_name", i => rows[i].CollectorName), new("status", i => rows[i].Status)];
                return min_duration_ms is null
                    ? McpResponseBudget.ReadOnRemedy(rows.Select(r => (DateTime?)r.CollectionTime).ToList(), kept, "oldest_returned_collection_time", "runs", null, filters)
                    : McpResponseBudget.RestRemedy(kept, rows.Count, McpResponseBudget.ShorterWindows, filters);
            }

            return McpResponseBudget.FitPrefix(rows.Count, pageCount =>
            {
            var pageRows = rows.Take(pageCount).ToList();
            var cut = pageCount < rows.Count;
            return McpHelpers.WithRunsReadSource(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                /* The span REQUESTED, and no longer the only span reported -- see the two timestamps. */
                hours_back = hours,
                /* #4966: where the run log starts, always present (false and null when the log covered the window). No
                   effective_hours_back: this payload carries a page `truncated`, and the census holds that key apart for the window floor. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5731: a collector RUN is a row a collector wrote. The log page also shows the collection loop's own
                   collection_cycle/SKIPPED rows (CollectionCycleSkip: a late cycle's skipped slots; filterable with
                   status = SKIPPED), which are not runs, so they are counted in skipped_cycle_rows and not here.
                   Every returned-time span field below describes the PAGE, cycle rows included. */
                run_count = pageRows.Count(r => r.CollectorName != CollectionCycleSkip.CollectorName),
                skipped_cycle_rows = pageRows.Count(r => r.CollectorName == CollectionCycleSkip.CollectorName),
                truncated = truncated || cut,
                /*
                    #3287, field-identical to Darling's twin: the span this PAGE covers, beside the span
                    requested. `hours_back = 24` next to `truncated = true` said the cap bit and then showed
                    the 24 hours as if that were the window -- an instrument reporting a span it did not
                    measure.

                    The _returned_ in these names is load-bearing (and the unqualified spellings are not
                    written out anywhere here, because a pin forbids them across this file and a correction
                    naming what it corrected would be the occurrence that defeats it). Under the DEFAULT
                    ordering the page is a contiguous slice of the window's tail, so its oldest row IS how
                    far back the read reached. Under a duration floor it is a cost-RANKED sample drawn from
                    the whole window, so its oldest row says how old the slowest runs happen to be and says
                    NOTHING about reach. The field names what it is and the description says which case is
                    which, rather than one number quietly meaning two things.

                    MIN and MAX over the rows, deliberately not rows[0] and rows[^1]: those are the same
                    thing only under time ordering, and the ranked page would report the wrong ends while
                    the time-ordered test kept passing.
                */
                /* #4966: where the page's rows stop describes the window it covers, so it prints like effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Min(r => r.CollectionTime)),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Max(r => r.CollectionTime)),
                /* Which ordering this page came back in, stated rather than left to be inferred from the
                   filters sent. Same two tokens as Darling's twin, from the shared constants. */
                order = min_duration_ms is null
                    ? McpHelpers.CollectionLogOrderNewestFirst
                    : McpHelpers.CollectionLogOrderSlowestFirst,
                /* Echoed back so the filters that produced this page are on the page: run_count and
                   truncated describe the MATCHING rows, and that sentence is unreadable without them. */
                collector_name = string.IsNullOrWhiteSpace(collector_name) ? null : collector_name.Trim(),
                min_duration_ms,
                /* #3869, key-identical to Darling's twin. Echoed in the STORED spelling rather than the
                   caller's, because the filter matched case-insensitively and a page echoing "error" beside
                   rows whose status field reads "ERROR" would invite a client to conclude the filter had not
                   applied. And spelled status_FILTER, unlike its two neighbours, because `status` is already
                   this tool's miss word on the other branch (McpHelpers.Status: empty / unavailable) -- one
                   key meaning two unrelated things by branch is the collision the name avoids. Each ROW
                   keeps its own `status`, where nothing collides. */
                status_filter = string.IsNullOrWhiteSpace(status) ? null : status.Trim().ToUpperInvariant(),
                runs_returned = pageCount,
                runs_total = matchingRuns,
                size_note = cut
                    ? $"{rows.Count - pageCount} of the {CountText.Plural(rows.Count, "run")} this read selected {(rows.Count - pageCount == 1 ? "was" : "were")} left off the end to keep this answer within about 32 KB. {RestOfTheRuns(pageCount)}"
                    : null,
                runs = runRows.Take(pageCount),
            }, McpHelpers.JsonOptions), pageRows.Select(r => r.ReadSource));
            }).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_collection_log", ex);
        }
    }

    /// <summary>
    /// The fleet-wide form of <see cref="GetCollectionLog"/> (#4199), Darling's twin exactly, merged across every enabled server with
    /// each row carrying its server.
    /// <para>#4966: no window-floor notice here, since the form names no server and has no single start to give.</para>
    /// </summary>
    private static async Task<string> GetCollectionLogFleetAsync(
        LocalDataService dataService,
        ServerManager serverManager,
        int hours_back,
        int limit,
        string? as_of,
        string? collector_name,
        double? min_duration_ms,
        string? status)
    {
        var invalidLimit = McpHelpers.ValidateTop(limit);
        if (invalidLimit != null) return invalidLimit;

        var invalidFloor = McpHelpers.ValidateMinMs(min_duration_ms, "min_duration_ms");
        if (invalidFloor != null) return invalidFloor;

        var invalidStatus = McpHelpers.ValidateChoice(
            status, EnumeratedCollectorDriver.CollectionLogStatuses, "status");
        if (invalidStatus != null) return invalidStatus;

        var anchorError = McpHelpers.ValidateUncappedWindow(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        try
        {
            var hours = hours_back;
            var serverIds = serverManager.GetEnabledServers()
                .Select(s => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s)))
                .ToList();

            var rows = await dataService.GetRecentCollectionLogFleetAsync(
                serverIds, hours, asOfUtc: windowEnd, maxRows: limit + 1,
                collectorName: collector_name, minDurationMs: min_duration_ms, status: status);
            var truncated = rows.Count > limit;
            if (truncated) rows = rows.Take(limit).ToList();
            /* #8571, Darling's twin: runs_total is the runs that matched the filters in the window across the enabled fleet, counted only when the over-fetch saw more than the limit. */
            long matchingRuns = rows.Count;
            if (truncated)
            {
                matchingRuns = Math.Max(rows.Count, await dataService.CountRecentCollectionLogFleetAsync(
                    serverIds, hours, asOfUtc: windowEnd, collectorName: collector_name, minDurationMs: min_duration_ms, status: status));
            }

            var filtered = !string.IsNullOrWhiteSpace(collector_name)
                || min_duration_ms is not null
                || !string.IsNullOrWhiteSpace(status);

            if (rows.Count == 0)
            {
                var everCollected = serverIds.Count > 0 && await dataService.HasAnyCollectionLogFleetAsync(serverIds);

                if (!everCollected)
                {
                    return McpHelpers.Status(
                        "unavailable",
                        "No collector runs have EVER been recorded for any enabled server. This is not an empty window, either no server is enabled yet, or collection has not run at all. Check that at least one server is enabled and that collection is running.");
                }

                if (filtered)
                {
                    return McpHelpers.Status(
                        "empty",
                        $"No collector runs fleet-wide {McpHelpers.InTheLast(CountText.Plural(hours, "hour"))} matched {McpHelpers.DescribeCollectionLogFilters(collector_name, min_duration_ms, status)}. This says nothing about the window as a whole: the filters were applied, so unfiltered runs may well exist. Drop them to see what the window holds.");
                }

                return McpHelpers.WatchedStatus(McpHelpers.Status(
                    "empty",
                    $"No collector runs recorded fleet-wide {McpHelpers.InTheLast(CountText.Plural(hours, "hour"))}. At least one enabled server has collected before, but no run is logged in this window, so nothing shows that any server was watched in it: widen hours_back to find the most recent runs.",
                    new { window_state = "not_held" }));
            }

            var result = rows.Select(r => new
            {
                server_name = r.ServerName,
                collector = r.CollectorName,
                collection_time = McpHelpers.FormatUtcInstant(r.CollectionTime),
                duration_ms = r.DurationMs,
                sql_duration_ms = r.SqlDurationMs,
                store_duration_ms = r.DuckDbDurationMs,
                rows_collected = r.RowsCollected,
                status = r.Status,
                error_message = CollectorHealthClassifier.RunError(r.Status, r.ErrorMessage),
                run_note = CollectorHealthClassifier.RunNote(r.Status, r.ErrorMessage),
            }).ToList();

            /* #6180: a large limit passes the shared response target, so the page is cut to the newest (or slowest) whole runs
               that fit, with the page fields describing what was served. */
            /* A page with a duration floor is ranked slowest first, so moving as_of to its oldest run would skip runs. */
            string RestOfTheRuns(int kept)
            {
                McpResponseBudget.ReadOnFilter[] filters = [new("server_name", i => rows[i].ServerName), new("collector_name", i => rows[i].CollectorName), new("status", i => rows[i].Status)];
                return min_duration_ms is null
                    ? McpResponseBudget.ReadOnRemedy(rows.Select(r => (DateTime?)r.CollectionTime).ToList(), kept, "oldest_returned_collection_time", "runs", null, filters)
                    : McpResponseBudget.RestRemedy(kept, rows.Count, McpResponseBudget.ShorterWindows, filters);
            }

            return McpResponseBudget.FitPrefix(rows.Count, pageCount =>
            {
            var pageRows = rows.Take(pageCount).ToList();
            var cut = pageCount < rows.Count;
            return McpHelpers.WithRunsReadSource(JsonSerializer.Serialize(new
            {
                scope = "fleet",
                hours_back = hours,
                /* #5731: collector runs only; the collection_cycle/SKIPPED rows the page also shows are counted apart. The returned-time span fields describe the page, cycle rows included. */
                run_count = pageRows.Count(r => r.CollectorName != CollectionCycleSkip.CollectorName),
                skipped_cycle_rows = pageRows.Count(r => r.CollectorName == CollectionCycleSkip.CollectorName),
                truncated = truncated || cut,
                /* #4966: where the page's rows stop describes the window it covers, so it prints like effective_start (UTC, with the Z), and so does the newest bound (#5015); the rows' own times stay as the store holds them. */
                oldest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Min(r => r.CollectionTime)),
                newest_returned_collection_time = McpHelpers.FormatEffectiveStart(pageRows.Max(r => r.CollectionTime)),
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
            }, McpHelpers.JsonOptions), pageRows.Select(r => r.ReadSource));
            }).Json;
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_collection_log", ex);
        }
    }

    [McpServerTool(Name = "get_current_waits_trend"), Description("Gets the two Current Waits series over time for a server: waiting-task total wait duration per wait type, and blocked-session counts per database, in time buckets. Each point is the figure of ONE collection averaged over every collection that ran in its bucket, a collection with nothing waiting or blocked counting as 0 (with the largest single collection as peak_* and the number of collections that ran as collection_count), so a wider bucket never reads as a bigger wait and a series seen in 1 of 60 collections reads about 1/60 of one seen in all 60. get_waiting_tasks answers 'what is waiting right now' and can never say whether it is worse than an hour ago: this is that question. Read the two series together: a wait-type spike with no blocked sessions is a resource wait, the same spike with them is contention." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetCurrentWaitsTrend(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 4. No upper bound (this read exists to look further back than the 168-hour reads allow); a negative or zero value is refused rather than read as its absolute value.")] [HoursBackLimit(HoursBackLimitAttribute.None)] int hours_back = 4,
        [Description("Limit the blocked-session series to one database. Omit for all databases. Sessions listed as (unknown database) have no name to filter on.")] string? database_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description(TrendBuckets.BucketMinutesDescription)] int? bucket_minutes = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* ValidateUncappedWindow, deliberately NOT ValidateWindow. These three reads have never capped
           hours_back, so routing them through the shared validator would impose the 168-hour ceiling every
           other read carries and take reach away from exactly the read whose premise is looking FURTHER back
           than the default. What they no longer do is Math.Abs() a negative span (#3541 A13): a window that
           ends before it starts is a caller error, and flipping the sign answered a different question with
           nothing to say so. Refused, with Darling's twin's words. */
        var anchorError = McpHelpers.ValidateUncappedWindow(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        /* An unusable width is refused before anything is read; the cap waits for the series count, as get_file_io_trend does. */
        var widthError = TrendBuckets.ValidateWidth(bucket_minutes);
        if (widthError != null) return widthError;

        try
        {
            var hours = hours_back;
            var filter = string.IsNullOrWhiteSpace(database_name) ? null : new[] { database_name };

            /* #7877: bucketed and sized as get_wait_trend is (TrendBuckets.WaitMaxPoints), for the wait types plus the databases the window holds.
               The desktop chart's readers (GetWaitingTaskTrendAsync, GetBlockedSessionTrendAsync) run the same statements and size their buckets for the chart. */
            var budget = TrendBudget.Mcp(TrendBuckets.WaitMaxPoints);
            var seriesCount = await dataService.CountCurrentWaitsSeriesAsync(resolved.ServerId, hours, asOfUtc: windowEnd, databaseNames: filter);
            var bucketError = TrendBuckets.Resolve(
                hours, bucket_minutes, Math.Max(1, seriesCount), budget, out var bucketMinutes,
                "Narrow hours_back, move as_of, or filter database_name to read this.");
            if (bucketError != null) return bucketError;
            var overTarget = TrendBuckets.PointsOverTarget(hours, bucketMinutes, Math.Max(1, seriesCount), budget.AutoFor(Math.Max(1, seriesCount)), bucket_minutes is not null);

            var waits = await dataService.GetCurrentWaitsWaitPointsAsync(resolved.ServerId, hours, asOfUtc: windowEnd, bucketMinutes: bucketMinutes);
            var blocked = await dataService.GetCurrentWaitsBlockedPointsAsync(resolved.ServerId, hours, asOfUtc: windowEnd, databaseNames: filter, bucketMinutes: bucketMinutes);

            if (waits.Count == 0 && blocked.Count == 0)
            {
                /*
                    Both empty is two facts, and the wrong one is the REASSURING one -- "nothing was
                    waiting" reads as all-clear and stops a caller looking. Same words as Darling's twin.
                */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "waiting_tasks", awsRdsKind: AwsRdsKind.None);
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the collector's newest run recorded a named precondition: say what to fix, before any window notice or healthy-empty message. */
                var precondition = await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "waiting_tasks", range: (windowEnd.AddHours(-hours_back), windowEnd));
                if (precondition != null)
                {
                    return precondition;
                }

                var everCollected = await dataService.HasAnyWaitingTaskSampleAsync(resolved.ServerId);

                /* #6453: no row EVER stored is not "unavailable" when the collector's own newest run completed clean: the
                   server was sampled and had nothing waiting, which collection health calls HEALTHY. Darling's twin. */
                var healthyEmpty = everCollected
                    ? null
                    : await McpRuntimePrecondition.HealthyEmptyMessageAsync(
                        dataService, resolved.ServerId, resolved.DisplayName, "waiting_tasks", "waiting-task samples", (windowEnd.AddHours(-hours), windowEnd));
                if (healthyEmpty != null)
                {
                    /* #7005: the window notice rides every empty answer of this tool. */
                    return await McpQueryTools.WithEmptyWindowNoticeAsync(McpHelpers.Status("empty", healthyEmpty), dataService, QueryWindowRelation.WaitingTasks, resolved.ServerId, windowEnd.AddHours(-hours), windowEnd, "waiting_tasks");
                }

                if (everCollected)
                {
                    /* #12940: the all-clear only for a window the store holds. #12959: a window before the first kept row names where the data starts. */
                    var windowStart = windowEnd.AddHours(-hours);
                    var notice = await McpQueryTools.EmptyWindowNoticeAsync(
                        dataService, QueryWindowRelation.WaitingTasks, resolved.ServerId, windowStart, windowEnd, "waiting_tasks");
                    return await McpQueryTools.WithEmptyWindowNoticeAsync(McpHelpers.Status(
                        "empty",
                        McpQueryTools.QuietWindowMessage(
                            notice,
                            factual: $"Nothing was waiting on {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours, "hour"))}",
                            coveredClaim: ". The collector HAS sampled this server, so this is a genuine all-clear for the window rather than missing data.")),
                        dataService, notice, resolved.ServerId, windowStart, windowEnd);
                }

                return await McpQueryTools.WithEmptyWindowNoticeAsync(McpHelpers.Status(
                        "unavailable",
                        $"No waiting-task samples have EVER been recorded for {resolved.DisplayName}, so this is NOT an all-clear: there is nothing to read. Check that collection is running for this server before concluding it was quiet."),
                    dataService, QueryWindowRelation.WaitingTasks, resolved.ServerId, windowEnd.AddHours(-hours), windowEnd, "waiting_tasks");
            }

            var head = new Dictionary<string, object?>
            {
                ["server"] = resolved.DisplayName,
                ["hours_back"] = hours,
                ["database_name"] = filter?[0],
            };
            /* One builder for both SKUs' envelope (TrendPayloads), so the keys and the meaning of each figure cannot drift. */
            return await McpQueryTools.WithDataWindowNoticeAsync(
                TrendPayloads.CurrentWaitsTrend(head, waits, blocked, bucketMinutes, bucket_minutes is not null, budget.AutoPoints, overTarget),
                dataService, QueryWindowRelation.WaitingTasks, resolved.ServerId, windowEnd.AddHours(-hours), windowEnd, "waiting_tasks");
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_current_waits_trend", ex);
        }
    }

    /// <summary>
    /// #4966: the one window notice of <c>get_blocking_stats</c>, which reads blocking (blocked process reports and DMV snapshots) and
    /// deadlocks. Within blocking the floor is the earlier of the two (<see cref="LocalDataService.EarlierCoverageFloor"/>), since either
    /// covering the window covers it. Across the two series it is the later (<see cref="LocalDataService.LaterCoverageFloor"/>): a series
    /// started inside the window has an empty head that reads as "none happened". A null probe gives way to the other floor. Each probe
    /// reads its series' window column. A data answer over 90 minutes or less starts no probe. An empty answer asks
    /// <see cref="JudgeBlockingStatsAsync"/> instead.
    /// </summary>
    private static Task<McpQueryTools.McpWindowNotice> BlockingStatsWindowNoticeAsync(
        LocalDataService dataService, int serverId, int hours, DateTime windowEnd)
    {
        var requestedStart = windowEnd.AddHours(-hours);
        return McpQueryTools.WindowNoticeAsync(
            async () => LocalDataService.LaterCoverageFloor(
                await dataService.GetQueryWindowFloorAsync(QueryWindowRelation.BlockedProcessReports, serverId, requestedStart, windowEnd),
                await dataService.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, serverId, requestedStart, windowEnd)),
            requestedStart, windowEnd, "blocked_process_report and deadlocks");
    }

    /// <summary>#12948: how much of the window each series of <c>get_blocking_stats</c> was watched. Either blocking collector can show blocking.</summary>
    private static async Task<(WatchVerdict Blocking, WatchVerdict Deadlocks)> JudgeBlockingStatsAsync(
        LocalDataService dataService, int serverId, int hours, DateTime windowEnd, bool overRows)
    {
        var start = windowEnd.AddHours(-hours);
        return (
            WatchVerdict.Either(
                await dataService.JudgeWatchedRangeAsync(serverId, "blocked_process_report", start, windowEnd, overRows: overRows),
                await dataService.JudgeWatchedRangeAsync(serverId, "dmv_blocking_snapshot", start, windowEnd, overRows: overRows)),
            await dataService.JudgeWatchedRangeAsync(serverId, "deadlocks", start, windowEnd, overRows: overRows));
    }

    /// <summary>The <c>windows</c> block of <c>get_blocking_stats</c>: the state of each series (#12948).</summary>
    private static object BlockingStatsWindows((WatchVerdict Blocking, WatchVerdict Deadlocks) watched) => new
    {
        blocking = new { state = watched.Blocking.State, note = watched.Blocking.Sentence },
        deadlocks = new { state = watched.Deadlocks.State, note = watched.Deadlocks.Sentence },
    };

    [McpServerTool(Name = "get_blocking_stats"), Description("Gets blocking SEVERITY over time for a server: per-minute blocking duration (event count, total, max and average wait) and per-minute deadlock severity (victim count plus total, max and average wait across every process in the graphs). Incident counts say how OFTEN; this says how BAD. Ten one-second blocks and one ten-minute block are the same count and are not the same problem. The source key names what answered: blocked-process-report, DMV snapshot for the minutes with no report for the chosen databases (judged per database on Azure SQL Database), or both, and count_note then says how." + McpHelpers.UtcStampsDescription)]
    public static async Task<string> GetBlockingStats(
        LocalDataService dataService,
        ServerManager serverManager,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history. Default 24. No upper bound (this read exists to look further back than the 168-hour reads allow); a negative or zero value is refused rather than read as its absolute value.")] [HoursBackLimit(HoursBackLimitAttribute.None)] int hours_back = 24,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Limit the blocking series to one database. Omit for all databases.")] string? database_name = null)
    {
        var (resolved, error) = ServerResolver.ResolveOrError(serverManager, server_name);
        if (error != null) return error;

        /* ValidateUncappedWindow, deliberately NOT ValidateWindow. These three reads have never capped
           hours_back, so routing them through the shared validator would impose the 168-hour ceiling every
           other read carries and take reach away from exactly the read whose premise is looking FURTHER back
           than the default. What they no longer do is Math.Abs() a negative span (#3541 A13): a window that
           ends before it starts is a caller error, and flipping the sign answered a different question with
           nothing to say so. Refused, with Darling's twin's words. */
        var anchorError = McpHelpers.ValidateUncappedWindow(hours_back, as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        try
        {
            var hours = hours_back;
            /* #5244: database_name appended LAST (H1). Only the BLOCKING series is limited: the deadlock
               series always covers every database (Darling's twin does the same), and every text
               that speaks of "blocking or deadlocks" says so. A blank is "no filter". */
            var database = string.IsNullOrWhiteSpace(database_name) ? null : database_name;
            var blocking = await dataService.GetBlockingDurationStatsAsync(
                resolved.ServerId, hours, databaseNames: database == null ? null : new[] { database }, asOfUtc: windowEnd);
            var deadlocks = await dataService.GetDeadlockSeverityStatsAsync(resolved.ServerId, hours, asOfUtc: windowEnd);

            if (blocking.Count == 0 && deadlocks.Count == 0)
            {
                /* The denominator is whether we LOOKED, not whether we ever FOUND anything: these are
                   edge tables, and a healthy server that never blocked has no rows to find. Same words
                   as Darling's twin. */
                var gated = await McpEngineCapability.NotCollectedStatusAsync(dataService, serverManager, resolved.ServerId, resolved.DisplayName, "blocked_process_report");
                if (gated != null)
                {
                    return gated;
                }

                /* #10212: the blocked-process-report collector's newest run recorded a named precondition: say what to fix, before any window notice or empty message. */
                var precondition = await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "blocked_process_report", range: (windowEnd.AddHours(-hours_back), windowEnd))
                    /* get_blocking_stats also reads the deadlocks collector, so its newest run is asked second. */
                    ?? await McpRuntimePrecondition.StatusAsync(dataService, resolved.ServerId, resolved.DisplayName, "deadlocks", range: (windowEnd.AddHours(-hours_back), windowEnd));
                if (precondition != null)
                {
                    return precondition;
                }

                var everRan =
                    await dataService.HasAnyBlockingCollectorRunAsync(resolved.ServerId)
                    || await dataService.HasAnyDeadlockCollectorRunAsync(resolved.ServerId);
                /* #12948: the claim needs both series watched to the end of the window. */
                var emptyWatched = await JudgeBlockingStatsAsync(dataService, resolved.ServerId, hours, windowEnd, overRows: false);
                var emptyNotice = McpQueryTools.WindowNotice(windowEnd.AddHours(-hours), windowEnd.AddHours(-hours), "blocked_process_report and deadlocks", emptyAnswer: true).Judged(WatchVerdict.Both(emptyWatched.Deadlocks, emptyWatched.Blocking), windowEnd);
                /* #8146: this read spans the blocked-process reports and the deadlocks, so the ring-buffer loss of either collector rides the empty answer's hints. */
                var emptyLoss = everRan ? RingBufferLossAnswer.Combine(
                    await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowEnd.AddHours(-hours), windowEnd),
                    await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, windowEnd.AddHours(-hours), windowEnd)) : null;
                var span = $"recorded for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours, "hour"))}";
                var chosen = database == null ? "" : McpDatabaseSelection.ForChosen(new[] { database });
                var emptyTail = emptyNotice.WindowTruncated && emptyLoss is { } cutLoss ? " Also, " + RingBufferLossAnswer.Claim(cutLoss) + "." : "";
                /* #13036: a half that was watched keeps its zero beside the half that was not. Darling's twin does the same. */
                var oneHalf = McpHelpers.OneHalfWatched($"No blocking{chosen} {span}", emptyWatched.Blocking, $"No deadlocks {span}", emptyWatched.Deadlocks);
                return RingBufferLossAnswer.AttachToHints(everRan
                    ? await McpQueryTools.OfflineInsteadOfEmptyAsync(dataService, resolved.ServerId, windowEnd, McpHelpers.Status(
                        "empty",
                        oneHalf is not null ? oneHalf + emptyTail : emptyNotice.QuietUnlessCut(
                            factual: database == null
                                ? $"No blocking or deadlocks {span}"
                                : $"No blocking{chosen} (and no deadlocks, which are not limited by database) {span}",
                            /* #8146: a lossy window keeps the runs but not the all-clear; the lost events were never read. */
                            coveredClaim: emptyLoss is not { } claimed
                                ? ". The blocking collectors have run successfully for this server, so there was no blocking or deadlock in this window."
                                : ". The blocking collectors have run successfully for this server, but " + RingBufferLossAnswer.Claim(claimed) + ".",
                            tail: emptyTail),
                        new
                        {
                            effective_start = emptyNotice.EffectiveStart,
                            effective_end = emptyNotice.EffectiveEnd,
                            window_truncated = emptyNotice.WindowTruncated,
                            window_state = emptyNotice.WindowState,
                            truncation_note = emptyNotice.TruncationNote,
                            windows = BlockingStatsWindows(emptyWatched),
                        }), windowEnd.AddHours(-hours))
                    : await McpQueryTools.AddedAfterRangeOrAnswerAsync(dataService, resolved.ServerId, windowEnd.AddHours(-hours), windowEnd, McpHelpers.Status(
                        "unavailable",
                        $"The blocking collectors have NEVER run successfully for {resolved.DisplayName}, so this is NOT a clean bill of health: nothing looked. Blocked-process reports need the XE session running, or the DMV blocking snapshot collector enabled; check those before concluding this server does not block.")),
                    emptyLoss);
            }

            var notice = await BlockingStatsWindowNoticeAsync(dataService, resolved.ServerId, hours, windowEnd);
            var watched = await JudgeBlockingStatsAsync(dataService, resolved.ServerId, hours, windowEnd, overRows: true);
            var source = BlockingWaits.Combine(blocking.Select(b => b.Source));

            /* #8146: the ring-buffer loss of the two collectors this read spans is a top-level key when there was any. */
            return RingBufferLossAnswer.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back = hours,
                /* #4966: where this server's blocking data starts for the window, always present (false and null when the
                   store covered it). ONE notice for the two series, from the later of the two series' floors. No
                   effective_hours_back, as on the other window-floor payloads. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #12948: an empty series beside a full one is a zero only where its own collector watched. */
                windows = BlockingStatsWindows(watched),
                /* #5244: the database the blocking series is limited to (the deadlock series never is); null for all.
                   After the three notice keys, as on Darling's twin. */
                database_name = database,
                /* #5244: which collector the blocking series came from (null when it has no rows): the blocked-process reports, or the
                   DMV snapshot for the minutes those have no rows for, or both (#13667, #14539). */
                source,
                count_note = source == BlockingWaits.MixedSource ? BlockingWaits.MixedCountNote(await dataService.SessionIdsPerDatabaseAsync(resolved.ServerId)) : null,
                /* Not limited to the chosen database: the deadlock series never is. */
                separately_monitored_note = PerformanceMonitorLite.Analysis.SeparatelyMonitoredScope.ListNote(resolved.ServerId),
                deadlock_scope_note = DeadlockScopeNote.ForAnswer(database != null, deadlocks.Count),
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
            }, McpHelpers.JsonOptions), RingBufferLossAnswer.Combine(
                await dataService.GetLossRunsInWindowAsync(resolved.ServerId, BlockedProcessReportCollector.Instance.Name, windowEnd.AddHours(-hours), windowEnd),
                await dataService.GetLossRunsInWindowAsync(resolved.ServerId, DeadlocksCollector.Instance.Name, windowEnd.AddHours(-hours), windowEnd)));
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("get_blocking_stats", ex);
        }
    }

    /// <summary>
    /// The product version string for <c>get_collection_health</c>'s <c>service</c> block: the assembly's informational version with the
    /// SemVer <c>+build</c> suffix stripped and the prerelease suffix kept, else the assembly version. Twin of Darling's
    /// <c>DarlingCliCommands.ProductVersion</c>. Not <c>VersionText.Normalize</c>, which collapses to Major.Minor.Build and would
    /// strip the nightly's prerelease stamp.
    /// </summary>
    internal static string ProductVersion()
    {
        var assembly = typeof(McpHealthTools).Assembly;
        var informational = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        if (!string.IsNullOrWhiteSpace(informational))
        {
            var plus = informational.IndexOf('+', StringComparison.Ordinal);
            return plus >= 0 ? informational[..plus] : informational;
        }

        return assembly.GetName().Version?.ToString() ?? "unknown";
    }
}
