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
/// The health-overview MCP tools: get_server_summary (Lite's per-server health), get_daily_summary (the Dashboard's rollup for one day) and
/// get_daily_summary_range (#2484, a span of days, drawn by the Performance Calendar). Stored reads through
/// <see cref="DarlingHealthReader"/>, with the daily reads using <c>DailyHealthBandCalculator</c> so an agent gets the calendar's verdict.
/// <para>The range is a sibling because the response shape is the contract (flat scalars against rows), defaults differ and
/// get_daily_summary ships on both SKUs. Both share <c>DailySummarySql.RangeSql</c>, so they agree about a day. The web server page draws
/// the tile from the range's anchor-day row (#3905).</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpHealthTools
{
    /// <summary>get_server_summary's description, VERBATIM Lite's (#3541 A10); the cross-SKU census pins them
    /// equal (so the PostgreSQL not_collected answer, #7159, is not named here: Lite has no PostgreSQL targets; the envelope itself says it). Names the three clocks the payload carries, because the payload used to carry one.</summary>
    internal const string ServerSummaryDescription =
        "Gets a quick health overview for a SQL Server instance: current CPU %, memory usage, recent blocking count, and deadlock count. Use this for a fast health check before drilling into specific areas. cpu_percent is the newest CPU snapshot and cpu_captured_at is its instant; memory_mb is the newest memory snapshot and memory_captured_at is its instant; last_collection is the newest collection of ANY collector for this server, NOT the age of the two figures above. cpu_percent is null, and cpu_captured_at with it, when the newest CPU snapshot is older than the freshness bound; memory_mb is still the newest memory snapshot at any age (48 hours with as_of). blocking_count and deadlock_count cover the counts_window_hours ending at as_of, else now. blocking_measured or deadlocks_measured false: that 0 was not watched.";

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_server_summary"), Description(ServerSummaryDescription)]
    public static async Task<string> GetServerSummary(
        NpgsqlDataSource postgres,
        [Description("Server name or display name. Optional if only one server is configured.")] string? server_name = null,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var asOfError = AsOfSnapshot.Resolve(as_of, out var asOfUtc);
        if (asOfError != null) return asOfError;

        /* #7159: every figure below comes from a SQL Server table, so a PostgreSQL target would read as measured zeros and Healthy days. */
        var postgresGate = await DarlingEngineCapability.PostgresTargetSqlServerReadStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "get_server_summary", cancellationToken);
        if (postgresGate != null) return postgresGate;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var summary = await DarlingHealthReader.GetServerSummaryAsync(postgres, resolved.ServerId, asOfUtc,
                /* The live registry, injected like get_fleet_overview's: an Azure master's counts skip the events of
                   databases monitored as their own targets. Null (tests) keeps the unscoped counts. */
                separatelyMonitored: registryState is null
                    ? null
                    : (serverId, ct) => DarlingWorker.AnalysisSeparatelyMonitoredDatabasesAsync(serverId, registryState.Read(), postgres, ct),
                logger: logger,
                cancellationToken: cancellationToken);
            if (summary.HasNoData)
                return AzureMasterFiguresReply.Attach(McpHelpers.Status(
                    "unavailable",
                    asOfUtc is { } at
                        ? AsOfSnapshot.NoneMessage("CPU, memory or collection", AsOfSnapshot.ServerSummaryLookback, at)
                        : $"No data available for {resolved.DisplayName}. The collector may not have run yet."), masterNote);

            var now = AsOfSnapshot.EndOrNow(asOfUtc);
            var watched = await DarlingFleetReader.ReadCardsWatchedAsync(
                postgres, [resolved.ServerId], new HashSet<int>(), now.AddHours(-DarlingHealthReader.ServerSummaryCountsWindowHours), now, now, cancellationToken, logger);

            return AzureMasterFiguresReply.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                cpu_percent = summary.CpuPercent,
                /* #3541 A10: each latest figure carries ITS OWN clock. last_collection below is the newest
                   collection of ANY collector — a live collection log beside a dead CPU collector made a
                   day-old cpu_percent read as current, because the only stamp on the payload was fresh. */
                cpu_captured_at = McpHelpers.FormatUtcInstant(summary.CpuCapturedAt),
                memory_mb = summary.MemoryMb,
                memory_captured_at = McpHelpers.FormatUtcInstant(summary.MemoryCapturedAt),
                blocking_count = summary.BlockingCount,
                /* #12948: a 0 is a measurement only when its collector watched the window to its end. */
                blocking_measured = summary.BlockingCount > 0 || CardWatchReader.BlockingWatched(watched, resolved.ServerId, isPostgres: false),
                deadlock_count = summary.DeadlockCount,
                deadlocks_measured = summary.DeadlockCount > 0 || CardWatchReader.DeadlocksWatched(watched, resolved.ServerId, isPostgres: false),
                counts_window_hours = DarlingHealthReader.ServerSummaryCountsWindowHours,
                last_collection = McpHelpers.FormatUtcInstant(summary.LastCollectionTime)
            }, McpHelpers.JsonOptions), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_server_summary", ex);
        }
    }

    /// <summary>#4925: the databases an Azure SQL Database master's daily summary leaves to their own targets, or null
    /// (no registry, not a master, nothing to skip, or a failed lookup: the day is then read unscoped).</summary>
    internal static async Task<IReadOnlyList<string>?> ResolveSeparatelyMonitoredAsync(
        NpgsqlDataSource postgres, int serverId, MonitoredServerRegistryState? registryState, ILogger? logger,
        CancellationToken cancellationToken)
    {
        if (registryState is null) return null;
        try
        {
            return await DarlingWorker.AnalysisSeparatelyMonitoredDatabasesAsync(
                serverId, registryState.Read(), postgres, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not resolve the separately monitored databases for server {ServerId} ({Message}); reading the daily summary unscoped",
                serverId, ex.Message);
            return null;
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_daily_summary"), Description("Gets one day's health band (Healthy/Warning/Critical/NoData), wait time (sec), top wait, unique queries, deadlocks, blocking, high-CPU samples, memory pressure, errors, alerts for summary_date (UTC day, default today). status unavailable: nothing collected that day. Before retention_horizon: same, data_state purged, zeros are absences, no verdict; past_horizon if a signal table still holds the day (band NoData, non-zero counts real). Inside retention the band stands on real zeros, but a quiet partly_watched or no_run_record day watched under an hour is NoData (see data_note). <<GUIDE>> Gets a daily health summary: overall composite health band (Healthy/Warning/Critical), total wait time, top wait type, unique query count (distinct statements with a stored row: a collection stores at most the top 200 by each ranking, so on a busy server this is a lower bound), deadlocks, blocking events, memory pressure (and severe memory pressure), high-CPU samples, collection errors, and actionable alert count for one day. Use this for a quick overview to decide which areas need investigation. reasons lists the lines that say why the day has its band (the desktop calendar's day detail) and drills names the drill-downs that fit the day (Deadlocks, Blocking, TopQueries). A day before the store's retention_horizon (the oldest day the shortest-lived signal table still holds) returns status=unavailable with data_state=purged rather than a health band: its per-signal counts would be COALESCEd zeros, not measurements, and a zero is only a measurement inside retention. A returned day carries data_state=collected (a verdict), partly_watched (the blocking or deadlock collector did not watch the whole day: its zero covers only the watched part, data_note says which, and a quiet day of which neither watched an hour has health_band=NoData), past_horizon (before the horizon but some signal table still holds rows - the purge has not reached it; health_band=NoData, non-zero counts real) or no_run_record (inside retention, no collector run recorded - banded on the counts as read, except that a quiet day of which nobody watched an hour is NoData; the collection-error share has no denominator). unique_queries is null (NOT 0) when the rollup tier that answers a day older than the raw window never materialized this server's day while the rollup's source still holds the day's rows - 'not carried at this tier', not 'no queries ran' - and days_missing names that day (empty otherwise); the service repairs such a day at its next start, and the band does not read this count.")]
    public static async Task<string> GetDailySummary(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Summary date, ISO-8601 yyyy-MM-dd ONLY (e.g. 2026-07-09), interpreted as a UTC day; any other spelling is refused rather than guessed at. Default is today.")] string? summary_date = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* #3541 A9: exact ISO-8601, refused otherwise — McpHelpers.ParseSummaryDate says why the general
           parse this replaced was the wrong tool in a file that already held as_of's strict allowlist. */
        var dateError = McpHelpers.ParseSummaryDate(summary_date, out var date);
        if (dateError != null) return dateError;

        /* #7159: every figure below comes from a SQL Server table, so a PostgreSQL target would read as measured zeros and Healthy days. */
        var postgresGate = await DarlingEngineCapability.PostgresTargetSqlServerReadStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "get_daily_summary", cancellationToken);
        if (postgresGate != null) return postgresGate;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            var separatelyMonitored = await ResolveSeparatelyMonitoredAsync(postgres, resolved.ServerId, registryState, logger, cancellationToken);
            var row = await DarlingHealthReader.GetDailySummaryAsync(
                postgres, resolved.ServerId, date, separatelyMonitored, logger, cancellationToken);

            /* #3541 A9: a day before the retention horizon is "unavailable" in the miss vocabulary's own
               sense — it existed and is not retrievable now — and it is told apart from a never-collected
               day because the two send a caller to different places (nowhere useful, versus collection
               health). What the spine still holds for it rides in the hints, named for what it is. */
            if (row.DataState == DailySummaryDataState.Purged)
                return AzureMasterFiguresReply.Attach(McpHelpers.Status(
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
                    }), masterNote);

            /* #7193: HasData is false only when the spine holds nothing for the day, no run and no signal row.
               That is a day the service was down or the server was not yet registered: nothing was observed, so
               "empty" (we looked and found nothing) was the wrong word. This server could have the day and does
               not, which is "unavailable", and it sends the caller to collection health. */
            if (!row.HasData)
                return AzureMasterFiguresReply.Attach(await DarlingServerOfflineNote.OrAddedAfterRangeAsync(postgres, resolved.ServerId, row.SummaryDate.Date, row.SummaryDate.Date.AddDays(1), McpHelpers.Status(
                    "unavailable",
                    $"No data collected for {resolved.DisplayName} on {row.SummaryDate:yyyy-MM-dd}. Nothing was collected that day, so this is a gap in collection, not a quiet day: check get_collection_health.",
                    new { summary_date = row.SummaryDate.ToString("yyyy-MM-dd"), overall_health = row.HealthBand.ToString() }), cancellationToken), masterNote);

            return AzureMasterFiguresReply.Attach(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                summary_date = row.SummaryDate.ToString("yyyy-MM-dd"),
                /* #3653 (A15/A16, one vocabulary): overall_health and health_band are the SAME band and now
                   carry the SAME spelling — the enum token (Healthy / Warning / Critical / NoData), which is
                   what every other band on the wire is spelled as (HealthSeverity, FleetHealthBand) and what
                   the web client builds its CSS classes from. overall_health used to publish the calculator's
                   human LABEL, and the two differed on exactly one value: "No Data" beside "NoData" in one
                   object. The label ("No Data") stays on the row type for the desktop viewers' tooltips; the
                   wire gets the token. overall_health is kept as a key because it is the older of the two
                   (the Dashboard's daily-summary column name) — removing it is a wire-shape change, not a
                   spelling. */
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
                /* #7028, additive: the blocking band's snapshot arm in ms, the Blocking Wait Time alert's own measure (the
                   largest total blocked wait of one DMV snapshot after the alert's persistence gate). */
                peak_snapshot_wait_ms = row.PeakSnapshotWaitMs,
                /* #3539 A2/A3, additive: the figures the band read that the counts alone cannot show — the
                   run total the error share is a share OF, and the blocking rate over the day's window (null
                   when the window was too short to normalise). The window is the row's own clamp against
                   its ReferenceUtc, so an anchored read rates against its as_of, not the process clock. */
                collection_runs = row.CollectionRuns,
                blocking_rate_per_hour = TrendPayloads.RoundRate(ServerHealthClassifier.BlockingRatePerHour(row.BlockingEvents, row.ToSignals().Window), 2), // #8572: 0.32255504310332606 otherwise
                /* #3653 A6, additive and trailing: the ONE key name the range tool spells the same way. A
                   unique_queries of null above means the rollup tier never carried this day for this server
                   (DarlingHealthReader.DailySummaryReadRow says what that is); this names the day so a caller
                   reading the null has the disclosure beside it rather than only in the description. Empty on
                   every carried day, which is every raw-tier day. */
                days_missing = row.UniqueQueries is null ? new[] { row.SummaryDate.ToString("yyyy-MM-dd") } : Array.Empty<string>(),
                /* #6294, additive and trailing: the Performance Calendar's day detail, built by the SAME shared
                   calculator the desktop viewers use, so the web's month calendar prints the viewer's own "why this
                   day is <band>" lines and offers the viewer's drill buttons without re-deriving either from the
                   counts. `drills` are DayDrillTarget names (Deadlocks, Blocking, TopQueries). */
                reasons = DailyHealthBandCalculator.BuildReasons(row.ToSignals(), row.MaxBlockDurationMs),
                drills = DailyHealthBandCalculator.AvailableDrills(row.ToSignals()).Select(target => target.ToString()),
            }, McpHelpers.JsonOptions), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_daily_summary", ex);
        }
    }

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_daily_summary_range"), Description("Gets one row per day over a span ending at as_of (default now), same per-day fields as get_daily_summary: health band, wait time (sec), queries, deadlocks, blocking, CPU, memory, errors, alerts. A day with ANY collection appears here even if quiet, so a gap is a COLLECTION gap. status unavailable: no collected day in range. partly_watched: a zero covers only the watched part; a quiet day watched under an hour is NoData. Before retention_horizon: data_state purged rows' zeros are absences; past_horizon rows are real but a zero may be either; both health_band NoData, never Healthy. <<GUIDE>> Gets the daily health summary for a SPAN of days rather than one: one row per collected day, each with its composite health band (Healthy/Warning/Critical), total wait time, top wait type, unique query count (distinct statements with a stored row: a collection stores at most the top 200 by each ranking, so on a busy server this is a lower bound), deadlocks, blocking events with the peak block wait, high-CPU samples, memory pressure, collection errors and actionable alert count. This is what the desktop viewer's Performance Calendar month grid draws, and it is the read to use when the question is WHICH day rather than how one day went - scan the bands, then call get_daily_summary for the day that stands out. A day on which anything at all was collected appears here even if every signal was quiet (that day is Healthy, not missing, once an hour of it was watched), so a gap in the returned days is a gap in COLLECTION - INSIDE RETENTION. The per-signal tables age out at the store's shortest retention while the collection log and alert log live longer, so retention_horizon is the oldest day every signal can still answer for; a returned day before it carries data_state=purged (no signal table holds it) or past_horizon (some still do - the purge has not reached it), health_band=NoData and a data_note, NEVER Healthy - a purged day's zeros are absences, and days_before_horizon counts both kinds. A day inside retention with no collector run recorded is data_state=no_run_record - it keeps its band (an alert-only day is Warning), with the caveat that the error share has no denominator, except that a quiet day of which nobody watched an hour is NoData. A day the blocking or deadlock collector did not watch whole is data_state=partly_watched: its zero covers only the watched part, data_note says which, and partly_watched_day_count counts such days. A span without one collected day answers status=unavailable. Purged and past_horizon rows carry no verdict. A window older than the raw query window answers unique_queries from a rollup tier; a day that tier never materialized for this server while the rollup's source still holds the day's rows carries unique_queries=null (NOT 0 - 'not carried at this tier', not 'no queries ran') and is listed in days_missing (empty when every day was carried); the service repairs such days at its next start, and the band does not read this count The reply is held to the 32,768-byte response budget, whole days only, so a wide days_back can return fewer days than asked for: the newest days are kept, day_count is how many it lists, budget_truncated says days were left out, and budget_note names the as_of and days_back that read the older ones." + McpHelpers.UtcDayDescription)]
    public static async Task<string> GetDailySummaryRange(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Days of history, ending on the anchor day (inclusive). Default 30; max 366 (a year).")] int days_back = 30,
        [Description(McpHelpers.AsOfDaysDescription)] string? as_of = null,
        MonitoredServerRegistryState? registryState = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
        => await GetDailySummaryRange(postgres, server_name, days_back, as_of, registryState, logger, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>
    /// get_daily_summary_range under an explicit <paramref name="responseByteBudget"/> (#8682): the MCP tool passes
    /// <see cref="McpResponseBudget.DefaultBytes"/> and keeps the newest days that fit, the web viewer's <c>/api/read</c> mirror passes null and
    /// keeps its whole span, because the Performance Calendar draws every day it asked for.
    /// </summary>
    internal static async Task<string> GetDailySummaryRange(
        NpgsqlDataSource postgres,
        string? server_name,
        int days_back,
        string? as_of,
        MonitoredServerRegistryState? registryState,
        ILogger? logger,
        int? responseByteBudget,
        CancellationToken cancellationToken)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        /* A year, not the calendar's month, because "how did last quarter look" is a real question — but
           bounded, because the aggregate underneath scans the RAW per-collection series for every signal
           except the query count (which routes to the rollup). The ceiling is SHARED with Lite so the two
           SKUs cannot accept different spans. */
        var daysError = McpHelpers.ValidateDaysBack(days_back, McpHelpers.MaxDailySummaryDaysBack);
        if (daysError != null) return daysError;

        /* The anchor is the ONLY source of "now" in this body — see AsOfWindowAnchorTests, which fails a tool
           that advertises as_of and then reads the process clock anyway. (That check is a source scan and
           the rule is absolute, so this comment cannot name the property either.) The resolver returns the
           present when the caller sent nothing, which is exactly the pre-anchor behaviour. */
        var anchorError = McpHelpers.ResolveAsOf(as_of, out var windowEnd);
        if (anchorError != null) return anchorError;

        /* #7159: every figure below comes from a SQL Server table, so a PostgreSQL target would read as measured zeros and Healthy days. */
        var postgresGate = await DarlingEngineCapability.PostgresTargetSqlServerReadStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "get_daily_summary_range", cancellationToken);
        if (postgresGate != null) return postgresGate;

        try
        {
            var masterNote = await AzureMasterFiguresReply.ReadAsync(postgres, resolved.ServerId, cancellationToken);
            /* Days, not hours: the anchor names a DAY here and only its UTC date is used, because the
               aggregate buckets on date_trunc('day', ...) and a half-day is not a row it can return. The
               range is half-open [from, to) over whole days, so `days_back` days ending ON the anchor day
               means the anchor day is the last one included rather than the first one excluded. */
            var lastDay = windowEnd.Date;
            var fromDate = lastDay.AddDays(-(days_back - 1));
            var toDate = lastDay.AddDays(1);
            ReadScope.NoteWindow(fromDate, toDate); // #5814: the whole days this range reads, ending on the anchor day

            /* The anchor is also the clock the still-forming day's window clamps against (#3525 review):
               a backdated as_of must clamp its own "today" against ITSELF, not the process clock. Only its date
               counts, so that means the end of its date (#7504). */
            /* #4232 ruling item 5: only a read "as of now" (no as_of given) uses the closed-day cache — a
               caller who pinned an explicit end time gets an unmemoized read of exactly that moment every time. */
            var separatelyMonitored = await ResolveSeparatelyMonitoredAsync(postgres, resolved.ServerId, registryState, logger, cancellationToken);
            var range = await DarlingHealthReader.GetDailySummaryRangeAsync(
                postgres, resolved.ServerId, fromDate, toDate, referenceUtc: McpHelpers.DayAnchorClock(as_of, windowEnd), asOfNow: as_of is null,
                separatelyMonitored: separatelyMonitored, logger: logger, cancellationToken: cancellationToken);
            var rows = range.Rows;

            if (rows.Count == 0)
            {
                /*
                    Zero DAYS is two facts. The aggregate's day spine is a UNION over nine sources and one of
                    them is the collection log, where ANY run marks the day collected — that is why a quiet
                    but monitored day comes back Healthy rather than absent. So a range with no rows at all
                    cannot be "the server was quiet"; it is either a range that predates this server's
                    history, or a server nothing has ever been collected for.

                    The denominator is therefore the DATA, probed on v_collection_log — the spine member that
                    guarantees a collected day appears at all. collection_log is PERIODIC: every collector run
                    writes a row whatever it found, so its presence is proof somebody looked, and unlike an
                    edge table it cannot report a healthy server as uncollected.
                */
                var everCollected = await DarlingDataReader.HasAnyCollectionLogAsync(postgres, resolved.ServerId, cancellationToken);
                return AzureMasterFiguresReply.Attach(await DarlingServerOfflineNote.OrAddedAfterRangeAsync(postgres, resolved.ServerId, fromDate, toDate, everCollected
                    ? McpHelpers.Status(
                        "unavailable",
                        $"No collected days for {resolved.DisplayName} between {fromDate:yyyy-MM-dd} and {lastDay:yyyy-MM-dd}. A day with ANY collection appears here even when every signal was quiet, so this range is outside what the store holds for this server rather than a stretch of quiet days: widen days_back, or move as_of.",
                        /* The web calendar still opens for a server that has days outside the range (#13018). */
                        new { from_date = fromDate.ToString("yyyy-MM-dd"), to_date = lastDay.ToString("yyyy-MM-dd"), collected_elsewhere = true })
                    : McpHelpers.Status(
                        "unavailable",
                        $"No collector runs have EVER been recorded for {resolved.DisplayName}, so the calendar is empty because nothing has been collected, not because those days were quiet. Check that the service is running and that the server is enabled for collection.",
                        new { from_date = fromDate.ToString("yyyy-MM-dd"), to_date = lastDay.ToString("yyyy-MM-dd") }), cancellationToken), masterNote);
            }

            /* #8682: the newest days that fit the response budget. A year of days is 100 KB and more, so days are left off
               the OLD end whole, never cut, and every count below is that of the days the reply kept. The caller's way to the
               rest is as_of at the day before the oldest day kept. */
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
                /* #3541 A9: the store's horizon (reader clock, effective retention — see the reader) and how
                   many returned days fall before it. */
                retention_horizon = range.RetentionHorizon.ToString("yyyy-MM-dd"),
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
                    data_note = DailySummaryRetention.Note(row.DataState, range.RetentionHorizon, row.SignalSourcesPresent, row.Watch),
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
                    peak_snapshot_wait_ms = row.PeakSnapshotWaitMs,
                    /* #3539 A2/A3, additive — see get_daily_summary's members of the same names. */
                    collection_runs = row.CollectionRuns,
                    blocking_rate_per_hour = TrendPayloads.RoundRate(ServerHealthClassifier.BlockingRatePerHour(row.BlockingEvents, row.ToSignals().Window), 2), // #8572: 0.32255504310332606 otherwise
                }),
                /* #3653 A6, additive and TRAILING: the days whose unique_queries above is null — the rollup
                   tier that answered this window never carried them for this server while its source still
                   holds their rows (DarlingHealthReader.DailySummaryRangeReadResult.DaysMissing derives the
                   list from the rows, so it cannot disagree with the nulls). Empty when every day was carried,
                   which is every raw-tier window. One key name, spelled the same on get_daily_summary. */
                days_missing = range.DaysMissing.Where(day => day >= shown[0].SummaryDate.Date).Select(day => day.ToString("yyyy-MM-dd")),
                /* #8682: the shared budget keys, spelled as every budgeted read spells them. */
                budget_truncated = cut,
                budget_note = cut
                    ? McpResponseBudget.PageCutNote(rows.Count, kept, "newest days first", "days",
                        $"The oldest {CountText.Plural(rows.Count - kept, "day")} {(rows.Count - kept == 1 ? "is" : "are")} not listed. Call again with as_of {beforeOldest:yyyy-MM-dd} and days_back {Math.Max(1, (beforeOldest - fromDate).Days + 1)} to read them.")
                    : null,
                partly_watched_day_count = shown.Count(row => row.DataState == DailySummaryDataState.PartlyWatched),
            }, McpHelpers.JsonOptions);
            }

            return AzureMasterFiguresReply.Attach(responseByteBudget is int budget ? McpResponseBudget.FitPrefix(rows.Count, Reply, AzureMasterFiguresReply.BudgetLess(masterNote, budget)).Json : Reply(rows.Count), masterNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_daily_summary_range", ex);
        }
    }
}
