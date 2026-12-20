/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The MCP surface for sampled PostgreSQL waits, paired with the <c>pg_wait_sampling</c> collector.
///
/// <para>
/// The stock-PostgreSQL answer to the question <c>get_pg_wait_stats</c> answers on Aurora, and #2629's
/// first entry because #2625 shipped a message that <b>points here</b>: a permanent-gap sentence now tells
/// a non-Aurora operator that <c>pg_wait_sampling</c> covers what Aurora's wait instrumentation cannot. On Aurora (#12055) it is
/// the only wait read that names a statement, from the service sampler arm, because <c>get_pg_wait_stats</c> is server-level there.
/// Until this tool existed that pointer led to a Windows-only WPF panel — so on a Linux host, and for any
/// agent anywhere, "why is this slow" had an answer that could not be read.
/// </para>
///
/// <para>
/// <b>It is a sampler, and the shape of the answer has to say so.</b> Aurora's
/// <c>aurora_stat_system_waits()</c> measures accumulated wait TIME; this extension counts how many
/// periodic samples caught a backend in each state. Multiplying samples by the profile period estimates
/// milliseconds and the reader does, but it is an estimate whose error grows as the event gets rarer, so
/// the sample count travels beside it rather than being converted away.
/// </para>
///
/// <para>
/// <b>CPU is a row here, not a missing one.</b> The collector maps a NULL event type to <c>CPU</c>/
/// <c>Running</c>, so a backend that was not waiting is counted rather than dropped — which makes the
/// share column answer "waiting or working?" before it answers "waiting on what?". A profile that is
/// mostly CPU and a profile that is mostly IO call for opposite next steps, and a wait-only view cannot
/// tell them apart.
/// </para>
///
/// <para>
/// <b>It discloses its INSTRUMENT (#3604).</b> Since the collector grew a service-side sampler arm for
/// targets without the extension, the same table holds two grains: the extension's 10 ms in-engine samples
/// and this service's one-second <c>pg_stat_activity</c> polls over a 30 s window each cycle. A count of 300
/// is three seconds of waiting under one and five minutes under the other, and <c>estimated_wait_ms</c> is
/// right on both only because each arm stores its own period. So every non-empty answer carries
/// <c>instrument</c> (<c>extension_sampled</c> or <c>service_sampled</c>, read from the collector's own
/// per-server state) and, on the service tier, the floor caveat in <see cref="PgWaitInstrument.ServiceSampledCaveat"/>
/// — the same disclose-the-instrument pattern <c>get_pg_plan_capture_readiness</c> established for plans.
/// </para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgWaitSamplingTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_wait_sampling"), Description("Gets sampled PostgreSQL wait events by query shape, PostgreSQL's counterpart to get_pg_wait_stats (Aurora only). Two instruments feed this read: instrument says extension_sampled (10ms profile) or service_sampled (a FLOOR that undercounts sub-second waits). Results are SAMPLE COUNTS, not measured durations: estimated_wait_ms = samples x period. event_type CPU means running, not waiting. THE PAGE IS BOUNDED BY limit: waits_returned/truncated. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_samples divides by total_samples, not the page sum. <<GUIDE>> Gets sampled PostgreSQL wait events attributed to query shapes, for any PostgreSQL target. This is the stock-PostgreSQL counterpart of get_pg_wait_stats, which reads an Aurora-only source. On Aurora get_pg_wait_stats is server-level and carries no statement, so this read is the by-statement source there: the service sampler arm runs on Aurora and the answer's instrument is service_sampled. The two reads are separate sources and are never added together. PostgreSQL wait history comes from up to THREE instruments, chosen once per target when the service connects (Aurora native > pg_wait_sampling extension > service sampler). Aurora native is read by get_pg_wait_stats, so this read has two, and the answer's instrument field says which one fed these rows: extension_sampled means the pg_wait_sampling extension's in-engine 10 ms profiler; service_sampled means this service polled pg_stat_activity once a second for a 30-second window every five minutes because the extension is not installed - a FLOOR, not parity, that under-counts waits shorter than a second and cannot see between windows (instrument_note spells out the limit and the one-step upgrade). Either way a sampler periodically records what each backend is doing, so results are sample COUNTS, and estimated_wait_ms is samples multiplied by that instrument's own period rather than a measured duration - treat a rare event's estimate as approximate. Rows with event_type CPU mean the backend was running, not waiting, so the profile answers 'waiting or working' as well as 'waiting on what'. queryid joins get_pg_top_queries; queryid 0 is work belonging to no statement, such as a background worker. query_text is the statement behind each queryid (a 400-character preview, query_text_truncated says it was cut, full_text: true returns it whole), null until the hourly capture reaches that queryid and always null for queryid 0 and a null queryid. A null queryid means the server does not report one (the service's own sampler on PostgreSQL below 14), which is not the 0 of no statement. backends counts the distinct backends behind a row: on the pg_wait_sampling extension it is every backend the profile has recorded for that wait since the profile last started, a running total that only rises until a reset and is not how many waited at once, and on the service's own sampler it is the peak in one capture of the window. On the service sampler a row's capture_time is that of the series' newest row in the window, which can be earlier than the window's last capture. The profile is cluster-wide and carries no database attribution by design. THE PAGE IS BOUNDED BY limit: waits_returned is how many rows you got, truncated says the window held more, and the rows are the most-sampled so the ones past the cap are rarer. SHARES ARE OF THE WINDOW, NOT OF THE PAGE: pct_of_samples' denominator is total_samples, the WHOLE window's differenced sample count across every (event type, event, query) series, computed in the same statement as the rows - so a three-row page does not sum to 100%, and the gap between returned_samples (what the page adds up to) and total_samples is the activity the cap left out; returned_pct_of_total is that ratio stated once. A read of the window that does not finish within the 30-second limit answers status timed_out with no waits: hints carry hours_back, window_start and window_end (the window tried) and timeout_seconds, and a smaller hours_back reads less. On an Aurora target source says which source answered: performance_insights (waits by tokenized statement with session_seconds, from AWS Performance Insights, which samples every second and is never added to the sampler; each row carries queryid, joining get_pg_top_queries, and calls and total_exec_ms from the statement stats, all null for a synthetic pi- id and for a statement the statement stats did not hold in the window) or sampler, and performance_insights then says why Performance Insights was not read (a missing pi:DescribeDimensionKeys grant, or Performance Insights off).")]
    public static async Task<string> GetPgWaitSampling(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of history to analyze. Default 24.")] int hours_back = 24,
        [Description("Maximum rows to return, most samples first. Default 20. This is what bounds the page - read truncated to know whether the window held more; the shares stay of the whole window whatever this is set to.")] int limit = 20,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Return each row's full query_text instead of a 400-character preview. Default false.")] bool full_text = false,
        ILogger? logger = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd);
        if (validation != null) return validation;
        validation = McpHelpers.ValidateTop(limit);
        if (validation != null) return validation;

        try
        {
            /* #12055: on an Aurora target Performance Insights samples every second, all the time, so when it holds a stored row in the window that is not the service's
               own (#12293) it answers and the sampler (one second in thirty) is not read. The two are never added. Every other window (Performance Insights off, a grant
               refused, a target that is not Aurora, or only the service's own statements stored) leaves the sampler's answer below, which then says what became of Performance Insights. */
            DarlingPgWaitSamplingReader.PgWaitInsightsPage insightsPage;
            try
            {
                insightsPage = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(
                    postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, limit + 1, cancellationToken);
            }
            catch (Exception ex) when (ReadOutcomeClassifier.Classify(ex, cancellationToken) == ReadOutcome.Timeout)
            {
                /* #12179 review, #11776: this read has the same deadline as the sampler's below, so it answers the same timed_out status, not the error. */
                return TimedOutAnswer(resolved.DisplayName, hours_back, windowEnd);
            }

            if (insightsPage.Rows.Count > 0)
            {
                /* #12179 review, #4966: Performance Insights answers on any row, so where ITS rows start in the window is said here: the collector may have started
                   inside the window, and its retention (14 days) is shorter than the sampler's (30). The sampler's rows are not merged in to fill the gap. A failed probe
                   costs the notice, never the rows. */
                var insightsStart = windowEnd.AddHours(-hours_back);
                var insightsNotice = await DarlingMcpWindowNotice.ReadForCollectorTableAsync(
                    postgres, "pg_wait_insights", resolved.ServerName, insightsStart, windowEnd, emptyAnswer: false, logger, cancellationToken);
                return BuildInsightsJson(resolved.DisplayName, hours_back, insightsPage, limit, full_text, insightsNotice);
            }

            var insightsNote = InsightsNote(await DarlingRuntimePrecondition.LatestStatusAsync(postgres, resolved.ServerId, "pg_wait_insights", cancellationToken));

            /* #3541 A7: the caller's limit + 1 as the fetch, the extra row as the observed truncation
               signal - and the window's sample count rides on the same statement, so the shares below
               have a denominator the cap cannot shrink. */
            DarlingPgWaitSamplingReader.PgWaitSamplingPage page;
            try
            {
                page = await DarlingPgWaitSamplingReader.GetPgWaitSamplingPageAsync(
                    postgres, resolved.ServerId, windowEnd.AddHours(-hours_back), windowEnd, limit + 1, cancellationToken);
            }
            catch (Exception ex) when (ReadOutcomeClassifier.Classify(ex, cancellationToken) == ReadOutcome.Timeout)
            {
                /* #11776: the window's read ran past the store read deadline. That is a timeout, not a failure and not an empty
                   window, so it answers with the status word the store reads use for a read their deadline stopped. */
                return TimedOutAnswer(resolved.DisplayName, hours_back, windowEnd);
            }

            /* #3604: which arm fed these rows, off the collector's own state. Read on the empty path too, so
               a service-tier target that is genuinely idle is told it is being sampled at the floor grain
               rather than left to wonder whether the extension tier was ever in play. */
            var instrument = await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(postgres, resolved.ServerId, cancellationToken);

            if (page.Rows.Count == 0)
            {
                /* Three distinct empty states, and only the last of them is "nothing happened". The
                   capability answer rules out a wrong-engine target; the precondition answer names an
                   extension that is not installed — which is the LIKELY one here, because
                   pg_wait_sampling needs shared_preload_libraries and a server restart, so an operator
                   who has not done that gets told what to do rather than shown a blank. */
                var bare = await DarlingEngineCapability.NotCollectedStatusAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_sampling", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(
                        postgres, resolved.ServerId, resolved.DisplayName, "pg_wait_sampling", cancellationToken);
                if (bare is not null)
                {
                    return bare;
                }

                /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
                   Rows are windowed on collection_time over [start, now], the probe's column. A data answer over 90 minutes or less starts
                   no probe; a failed probe costs the notice, never the rows. */
                var emptyStart = windowEnd.AddHours(-hours_back);
                var emptyNotice = await DarlingMcpWindowNotice.ReadForToolAsync(
                    postgres, "get_pg_wait_sampling", resolved.ServerName, emptyStart, windowEnd, emptyAnswer: true, logger, cancellationToken);

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd, McpHelpers.Status(
                        "empty",
                        McpHelpers.QuietUnlessCut(
                            emptyNotice.WindowTruncated, emptyNotice.EffectiveStart,
                            factual: $"No sampled waits for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. The "
                                + "figures here are per-interval deltas, so a single collection has nothing to "
                                + "difference against and the window fills on the second one",
                            coveredClaim: ". On a genuinely idle "
                                + "server this is the healthy state: the profiler samples backends, and an idle "
                                + "server has none to sample.",
                            tail: DescribeInstrumentForEmpty(instrument, windowTruncated: emptyNotice.WindowTruncated)),
                        emptyNotice.AsHints()), cancellationToken, emptyStart);
            }

            /* #4966: where the store's coverage of the window starts, probed on the web's own source for this read (WebDataStartNote).
               Rows are windowed on collection_time over [start, now], the probe's column. A data answer over 90 minutes or less starts
               no probe; a failed probe costs the notice, never the rows. */
            var windowStart = windowEnd.AddHours(-hours_back);
            var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
                postgres, "get_pg_wait_sampling", resolved.ServerName, windowStart, windowEnd, emptyAnswer: false, logger, cancellationToken);
            return BuildWaitSamplingJson(resolved.DisplayName, hours_back, page, limit, instrument, notice, full_text, insightsNote);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_wait_sampling", ex);
        }
    }

    /// <summary>
    /// #11776: the answer for a window whose read ran past <see cref="StorageCommandDeadlines.McpReadSeconds"/>. The status is
    /// <c>timed_out</c>, the word the store reads use for a read their deadline stopped, the message names the window that was tried
    /// and says the read of it did not finish within the limit (a lock or a busy store can stop it as well as a large window), and
    /// <c>hints</c> carries the window as data (<c>hours_back</c>, <c>window_start</c>, <c>window_end</c>, <c>timeout_seconds</c>).
    /// It carries no waits: a partial list would rank a page the read never finished.
    /// </summary>
    internal static string TimedOutAnswer(string serverName, int hoursBack, DateTime windowEndUtc)
    {
        var end = DateTime.SpecifyKind(windowEndUtc, DateTimeKind.Utc);
        var start = end.AddHours(-hoursBack);
        var startText = start.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        var endText = end.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        var seconds = StorageCommandDeadlines.McpReadSeconds.ToString(CultureInfo.InvariantCulture);
        return McpHelpers.Status(
            "timed_out",
            $"The read of the last {CountText.Plural(hoursBack, "hour")} ({startText} to {endText}) of sampled waits for {serverName} "
            + $"did not finish within get_pg_wait_sampling's {seconds}-second limit, so no waits are returned for it. "
            + "A smaller hours_back reads less.",
            new
            {
                hours_back = hoursBack,
                window_start = startText,
                window_end = endText,
                timeout_seconds = StorageCommandDeadlines.McpReadSeconds,
            });
    }

    /// <summary>
    /// #12055: what the sampler's answer says about Performance Insights when that read has no rows: the setup state its newest run recorded, or null when it
    /// recorded none (not an Aurora target, or no run yet), which claims nothing.
    /// </summary>
    internal static string? InsightsNote(string? latestStatus) => latestStatus switch
    {
        "PERMISSIONS" => "Performance Insights waits by statement are not read: the monitoring role lacks pi:DescribeDimensionKeys (a grant beside pi:GetResourceMetrics). These are the sampler's rows, one second in thirty.",
        "EXTENSION_MISSING" => "Performance Insights waits by statement are not read: Performance Insights is off on this instance. These are the sampler's rows, one second in thirty.",
        _ => null,
    };

    /// <summary>
    /// #12055: the Aurora answer from Performance Insights. Each row is one tokenized statement and one wait, with its load in session-seconds (average active
    /// sessions times seconds) and its share of the window's load. <c>statement_id</c> is Performance Insights' <c>db.sql_tokenized.id</c>, which is not the
    /// <c>queryid</c> of the sampler's rows. Each row's <c>queryid</c> is the engine's own id (<c>sql_db_id</c>) when it is a plain decimal, and its <c>calls</c> and
    /// <c>total_exec_ms</c> come from the statement stats of the same window (#12055).
    /// </summary>
    internal static string BuildInsightsJson(
        string serverName, int hoursBack, DarlingPgWaitSamplingReader.PgWaitInsightsPage page, int limit, bool fullText, McpWindowNotice? notice = null)
    {
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;
        var total = page.WindowTotalSessionSeconds;

        var json = JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            effective_start = notice?.EffectiveStart,
            window_truncated = notice?.WindowTruncated,
            truncation_note = notice?.TruncationNote,
            source = "performance_insights",
            waits_returned = rows.Count,
            truncated,
            order = "session_seconds_desc",
            total_session_seconds = Math.Round(total, 3),
            waits = rows.Select(r => new
            {
                statement_id = r.SqlId,
                /* #12055: the engine's own statement id (sql_db_id) when it is a plain decimal, as a string like every queryid on this surface, else null (a synthetic pi- id). */
                queryid = r.QueryId?.ToString(CultureInfo.InvariantCulture),
                /* #12055: the statement stats' calls and total execution ms over the same window, null when the stats hold no row for the queryid, never zero. */
                calls = r.Calls,
                total_exec_ms = r.TotalExecMs,
                statement = fullText ? r.SqlText : McpHelpers.TruncateStatement(r.SqlText, DarlingMcpPgStatementTools.QueryTextPreviewLength),
                event_type = r.EventType,
                wait_event = r.Event,
                session_seconds = Math.Round(r.SessionSeconds, 3),
                pct_of_load = total > 0 ? Math.Round(r.SessionSeconds / total * 100, 1) : 0,
            }).ToList(),
            note = "AWS Performance Insights samples the instance's active sessions every second, all the time, so this sees statements the service's 30-second sampler misses. "
                 + "session_seconds is average active sessions times the seconds of each collection window, summed over this read's window. "
                 + "The 25 busiest statements of each collection window are asked for, and the service's own among them (the wait sampler's sleep) is not kept: it is on neither the rows nor total_session_seconds. "
                 + "The statement is Performance Insights' tokenized text (literals removed) and "
                 + "statement_id is its db.sql_tokenized.id, which is not a queryid. queryid is the engine's own statement id when Performance Insights reports a plain decimal, and it is the queryid get_pg_top_queries and the sampler use, so rows join to get_pg_top_queries and get_pg_query_detail by it. "
                 + "calls and total_exec_ms are that statement's figures from the statement stats over this same window. A synthetic statement id (pi-...) has no queryid and no figures, and a statement the statement stats did not hold in the window shows no figures either: both are null, never zero. "
                 + "This read does not add the sampler's rows to these. "
                 + "When effective_start is later than the window asked for, Performance Insights rows cover only the time since then (the collector started inside the window, or its 14-day retention is shorter than the window), and the sampler's rows for the earlier time are not added.",
        }, McpHelpers.JsonOptions);
        return notice is null || notice.Value.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
    }

    /// <summary>The instrument token a response echoes (#3604, #7876): the recorded arm when this build knows it,
    /// otherwise <c>unknown</c> (no cycle has recorded one, or a future arm).</summary>
    internal static string InstrumentToken(DarlingPgWaitSamplingReader.WaitInstrumentState? instrument) =>
        instrument is not null && PgWaitInstrument.IsKnown(instrument.Instrument) ? instrument.Instrument : "unknown";

    /// <summary>
    /// The sentence the empty arm appends about the instrument (#3604): the service tier's floor caveat when
    /// that is what is sampling, nothing when the extension is (its idle answer needs no qualification), and a
    /// plain "not yet recorded" when no cycle has stated an arm.
    /// </summary>
    internal static string DescribeInstrumentForEmpty(
        DarlingPgWaitSamplingReader.WaitInstrumentState? instrument, bool windowTruncated = false)
    {
        if (instrument is null)
        {
            return " No collection cycle has recorded which wait instrument this server is on yet, so the "
                 + "first answer here will also say whether it is the extension's profiler or the service sampler.";
        }

        return string.Equals(instrument.Instrument, PgWaitInstrument.ServiceSampled, StringComparison.Ordinal)
            ? " This server is on the service_sampled tier (the pg_wait_sampling extension is not installed), "
              + (windowTruncated
                  ? "so an empty sample is measured over one-second polls in a 30-second window each cycle. "
                  : "so \"none to sample\" was measured over one-second polls in a 30-second window each cycle. ")
              + PgWaitInstrument.ServiceSampledCaveat
            : string.Empty;
    }

    /// <summary>
    /// The response body, split out so the WIRE SHAPE can be asserted without a live store.
    ///
    /// <para><b>The denominator is the window's, not the page's</b> (#3541 A7). <paramref name="page"/> carries
    /// <c>WindowTotalSamples</c> from the same statement as its rows, and every <c>pct_of_samples</c> divides by
    /// THAT. The previous shape divided by the sum of the rows fetched, so at <c>limit = 3</c> the three shares
    /// summed to 100% and "waiting or working?" was answered over three series rather than over the
    /// profile. The page's own sum still travels as <c>returned_samples</c>; the ratio of the two is
    /// <c>returned_pct_of_total</c>.</para>
    ///
    /// <para>The denominator is SAMPLES, not the estimate. Every row's estimate is the same count times the
    /// same period, so the two shares are arithmetically identical — and taking it from the count keeps
    /// the percentage anchored to what was actually observed.</para>
    /// </summary>
    internal static string BuildWaitSamplingJson(
        string serverName,
        int hoursBack,
        DarlingPgWaitSamplingReader.PgWaitSamplingPage page,
        int limit,
        DarlingPgWaitSamplingReader.WaitInstrumentState? instrument = null,
        McpWindowNotice? notice = null,
        bool fullText = false,
        string? insightsNote = null)
    {
        /* #3604: an unrecognised token is not echoed as an instrument - a future arm this build does not know
           reads as unknown, which is the honest word, rather than as a grain the caller might act on. */
        var instrumentToken = InstrumentToken(instrument);
        var serviceTier = string.Equals(instrumentToken, PgWaitInstrument.ServiceSampled, StringComparison.Ordinal);
        var extensionTier = string.Equals(instrumentToken, PgWaitInstrument.ExtensionSampled, StringComparison.Ordinal);
        var truncated = page.Rows.Count > limit;
        var rows = truncated ? page.Rows.Take(limit).ToList() : page.Rows;

        var windowTotalSamples = page.WindowTotalSamples;
        var returnedSamples = rows.Sum(r => r.SampleCount);
        var resetInWindow = rows.Any(r => r.CounterReset);

        var waits = rows.Select(r => new
        {
            event_type = r.EventType,
            wait_event = r.Event,
            /* String, like every other queryid on this surface: it is a signed 64-bit value and a
               JSON number would round it in any double-decoding parser, silently producing an id
               that joins to nothing. NULL (#6836) is a target that does not report a query id (PostgreSQL 10 to
               13 on the service sampler): "not reported", which must not read as the 0 of "no statement". */
            queryid = r.QueryId?.ToString(CultureInfo.InvariantCulture),
            /* #7428: the statement behind the id, a preview unless full_text, null until the hourly capture reaches
               that id (the same rules as get_pg_top_queries), and always null for queryid 0 and a null queryid. */
            query_text = fullText ? r.QueryText : McpHelpers.TruncateStatement(r.QueryText, DarlingMcpPgStatementTools.QueryTextPreviewLength),
            query_text_truncated = !fullText && r.QueryText != null && r.QueryText.Length > DarlingMcpPgStatementTools.QueryTextPreviewLength,
            samples = r.SampleCount,
            estimated_wait_ms = r.EstimatedWaitMs,
            backends = r.BackendCount,
            /* Of the WINDOW's samples, never of the page's — see the remarks. */
            pct_of_samples = windowTotalSamples > 0
                ? Math.Round((double)r.SampleCount / windowTotalSamples * 100, 1)
                : 0,
            /* Per row, because a reset is per series: one query's profile can be reset while another
               accumulated normally, and a single window-level flag would libel both. */
            counter_reset = r.CounterReset,
        })
        .ToList();

        var json = JsonSerializer.Serialize(new
        {
            server = serverName,
            hours_back = hoursBack,
            effective_start = notice?.EffectiveStart,
            window_truncated = notice?.WindowTruncated,
            truncation_note = notice?.TruncationNote,
            /* #3541 A3 dialect: the page described as a page. No time bounds — each row is one series
               differenced across the whole window, so there is no page reach to report, only a cap. */
            waits_returned = waits.Count,
            truncated,
            order = "samples_desc",
            /* #3604: the grain. Beside the page facts rather than buried in the note, because it changes what
               every number below means and a reader comparing two servers must see it first. */
            /* #12055: which source answered, and what became of the other one when this is not it. */
            source = "sampler",
            performance_insights = insightsNote,
            instrument = instrumentToken,
            instrument_recorded_at = instrument?.RecordedAtUtc,
            instrument_note = instrumentToken switch
            {
                PgWaitInstrument.ExtensionSampled =>
                    "The pg_wait_sampling extension's in-engine profiler: every backend sampled every "
                    + "profile_period (10 ms by default) and attributed to its queryid. The finest grain "
                    + "available on stock PostgreSQL.",
                PgWaitInstrument.ServiceSampled => PgWaitInstrument.ServiceSampledCaveat,
                _ => "No collection cycle has recorded which arm fed these rows (a store written before the "
                     + "service sampler existed, or a collector that has not completed a cycle since). Read "
                     + "estimated_wait_ms with that in mind: it is samples multiplied by the period the collector "
                     + "recorded for each row (10 ms under the extension's default, 1000 ms under the service "
                     + "sampler), and the rows do not carry the period itself.",
            },
            /* The WINDOW's samples, across every series — the denominator of every pct_of_samples above.
               NOT the sum of the rows; that is returned_samples. */
            total_samples = windowTotalSamples,
            returned_samples = returnedSamples,
            returned_pct_of_total = windowTotalSamples > 0
                ? Math.Round((double)returnedSamples / windowTotalSamples * 100, 1)
                : 0,
            note = "Sample COUNTS from a periodic profiler, not measured durations. estimated_wait_ms "
                 + "is samples multiplied by the sampling period and is approximate: most so for rare "
                 + "events. event_type CPU means the backend was running rather than waiting. "
                 + "total_samples is the WHOLE window's sample count across every series, computed in the "
                 + "same statement as the rows; each row's pct_of_samples divides by it, so the shares on a "
                 + "page do not sum to 100 unless the page is the whole window (truncated = false). "
                 + "returned_samples is what the rows returned add up to. "
                 + "queryid 0 is work belonging to no statement. A null queryid means the server does not "
                 + "report one (the service's own sampler on PostgreSQL below 14), which is not the 0 of no statement."
                 + (extensionTier
                     ? " " + PgWaitInstrument.ExtensionBackendsMeaning
                     : string.Empty)
                 + (serviceTier
                     ? " backends on this tier is the peak in one capture of the window, not "
                       + "since the profile started. The tally behind these counts is kept in the monitoring "
                       + "store's own collector_state and reloaded every cycle, so it SURVIVES a service restart; "
                       + "a series starts over only when the tally's 500-key cap evicted it as least-sampled and "
                       + "it was seen again, or when the target moved to the extension tier and back, and "
                       + "counter_reset reports either the same way it reports an extension reset."
                     : string.Empty)
                 + (resetInWindow
                     ? " At least one series was RESET inside this window, so its figures cover only "
                       + "the time since the reset."
                     : string.Empty),
            waits,
        }, McpHelpers.JsonOptions);
        return notice is null || notice.Value.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
    }
}
