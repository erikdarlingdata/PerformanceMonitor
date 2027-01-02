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
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// get_query_store_regressions (#2484): the viewer's Queries &gt; Query Store Regressions tab. Every other Query Store read answers "what is
/// expensive", this one "what got worse", which the first cannot show. A stored read over <see cref="DarlingQueryStoreRegressionReader"/>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpQueryStoreRegressionTools
{
    /// <summary>
    /// #4198: query_text is this tool's widest field: 50 rows with full Query Store text measured 211 KB at default arguments, the worst #4198
    /// offender (<see cref="McpResponseBudget"/>). Previewed to this length per row, with <c>full_text: true</c> to opt back in.
    /// </summary>
    private const int QueryTextPreviewLength = 240;

#pragma warning disable CA1068 // offset trails the token so positional callers stay as they are.
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_query_store_regressions"), Description("Finds queries whose Query Store performance got WORSE: recent window (hours_back) vs a fixed 7-day baseline before it. get_query_store_top ranks EXPENSIVE, this ranks CHANGED. Gated: average CPU regressed over 25%. Timeouts or errors that rose also qualify (regression_reason). duration_regression_percent and severity are null, not 0%, when their baseline is 0. additional_duration_ms is the ranking key. empty: no regression, or nothing yet in the baseline window. unavailable: no baseline exists yet. not_collected: this server's engine cannot run Query Store. <<GUIDE>> Finds queries whose Query Store performance got WORSE, by comparing each (database, query_id) group's per-execution cost inside a recent window against its baseline - a FIXED 7-day lookback ending at that window's start (before this it was every capture EVER collected before the window, so its cost tracked how much history the store still retained rather than the window asked for, and the comparison period silently grew on a server with more retention). baseline_start and baseline_end name the period the baseline asks for. cost_baseline_start and failure_baseline_start say where the cost baseline and the timeouts and errors baseline really start, effective_start is the later of the two, and truncation_note says how far back each comparison reaches, so read them to know what was compared. A store that starts inside the baseline holds only part of it, and one that starts at or after baseline_end has a baseline with no hours, so timeouts and errors are flagged on recent runs alone, and cost only against an interval that ran before baseline_end and was collected after it. A regression against something older than the baseline lookback is not caught. An empty answer carries hints.queries_without_baseline, the queries that ran in the window with no Regular run in the baseline (not compared on cost; get_query_store_top lists them by cost), and hints.databases_not_compared, the databases that ran in the window with no baseline at all; when no database that ran has one, the answer is unavailable. Returns baseline vs recent duration and CPU with the regression percent for each (logical reads are not reported), and beside them the Aborted (timeouts, cancels) and Exception (errors) runs of the same query: for each group the run count, the CPU and duration per execution, and the count per hour, for the baseline and the recent window (the two differ in length, so compare the per-hour figures), the execution-count-weighted extra duration (the ranking key: a 5 ms regression executed a million times outranks a 5-second one executed twice), the plan counts on both sides, and a duration-driven severity band. get_query_store_top answers what is EXPENSIVE; the most expensive query is usually the one that always was. This answers what CHANGED. Rows are kept where Regular average CPU regressed by more than 25% and the query added at least 1 s of CPU over the recent window (its recent runs times the rise in its CPU per run), so a few runs of a cheap query are not listed while one run of a job that got much more expensive is (regression_reason cost), or where the Aborted rate per hour (timeouts) or the Exception rate per hour (errors) in the recent window is at least twice the baseline's, or nonzero where the baseline had none, with at least 3 such runs in the recent window - so a query whose timeouts rose is listed even if its Regular CPU fell, and one 30 s timeout among a thousand fast runs, which barely moves an average, is not hidden. regression_reason is cost, timeouts, errors or a comma-separated combination. Failure-only rows are listed after the cost rows and take at most a third of the limit (more only if cost rows leave room), so a flood of errors cannot push the cost rows out; their severity is HIGH when the rate is at least five times the baseline's (or the baseline had none) and MEDIUM otherwise, never CRITICAL. Cost compares Regular runs only: the daily totals hold no other kind, and blending Aborted runs in would hide them. The Aborted and Exception figures are read live from the per-interval table (or the raw tier), not from the daily totals. A regression percent whose BASELINE side is 0 has no denominator and is returned as null, with the reason under undefined_percents - never as 0, which would read as no change when the truth is the largest possible one; compare the two absolute figures instead. The ranking key is the absolute, execution-weighted duration delta, which exists whether or not a ratio does, so a null percent never sorts as 0. severity is banded from the duration percent (CRITICAL over 100%, HIGH over 50%, MEDIUM over 25%, else LOW) and is null when that percent is. A cost row that added under 1 minute of duration over the window (additional_duration_ms) AND under 1 second per run (recent_duration_ms minus baseline_duration_ms) reads LOW whatever its percent, and stays listed. Both sides are WEIGHTED per execution (the summed cost divided by the summed executions, so a busy interval counts for what it ran; an older build averaged the interval averages instead, which is not the true cost per execution), over Regular executions only, and the baseline's closed days come from the per-day totals the analysis engine keeps (collect.plan_regression_daily), with the days at its edges read live, so a call no longer re-reads a week of Query Store rows. Reads the per-interval tables when they hold the window, and the raw tier otherwise; history_source says which served. Past the raw tier's retention the cost baseline is read from query_store_interval_latest (kept 15 days, so a full baseline at hours_back 168) and the timeouts and errors baseline from query_store_interval_wide (kept 10 days, so a shorter one), and each per-hour rate divides by the hours from its own start. Each row carries compiled_parameters (parameter name to the plan's ParameterCompiledValue text exactly as SQL Server writes it, such as (42) or N'abc', never converted) and compiled_parameters_plan_id, taken from the plan that (database, query_id) group ran under last in the recent window (a tie goes to the higher plan_id), so the query can be run with those values. compiled_parameters is null when that plan has no parameter list, is not stored or is withheld, or gives one parameter two values, and compiled_parameters_plan_id still names the plan then. A null compiled_parameters_plan_id means none of the group's recent runs carries a plan id. It is also null on every row when the recent-plan read failed, and then compiled_parameters_note says the read failed. A local variable of a procedure is in the query text's list but not in the plan's ParameterList, so it has no entry and no value. mcp.dataDetail applies: maskLiterals replaces the values, metadataOnly withholds them, and the names stay.")]
    public static Task<string> GetQueryStoreRegressions(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Size of the RECENT window, in hours back from now. Everything collected before it is the baseline. Default 24.")] int hours_back = 24,
        [Description("Limit to one database. Omit for all databases.")] string? database_name = null,
        [Description("Maximum rows to return, worst first. Default 30, sized to keep a default call under the shared response budget. Read truncated to know whether the window held more.")] int limit = 30,
        [Description("Return each row's full query text instead of a 240-character preview. Default false.")] bool full_text = false,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        ILogger? logger = null,
        CancellationToken cancellationToken = default,
        [Description("Rows to skip. Default 0. Take offset and limit together from budget_note: another pair can skip or repeat rows.")] int offset = 0)
#pragma warning restore CA1068
        => GetQueryStoreRegressions(
            postgres, server_name, hours_back, DatabaseFilter.One(database_name), limit, full_text, as_of, logger, cancellationToken,
            offset, McpResponseBudget.DefaultBytes);

    /// <summary>#11340: the truncation_note sentence for the intervals an as_of read counted from a snapshot collected after as_of.</summary>
    internal static string AsOfAfterEndNote(int count) => QueryStoreRegressionBaseline.AsOfAfterEndNote(count, "as_of");

    /// <summary>
    /// #5245: the get_query_store_regressions read over a list of databases. The echoed <c>database_name</c> (<see cref="DatabaseFilter.Describe"/>)
    /// and the three filtered empty answers (<c>EmptyAsync</c>) are list-aware. A null <paramref name="responseByteBudget"/> returns every
    /// row of the page (the web page); the MCP tool passes the response budget (#12930).
    /// </summary>
#pragma warning disable CA1068 // The two trailing parameters are optional, so the existing callers stay as they are.
    internal static async Task<string> GetQueryStoreRegressions(
        NpgsqlDataSource postgres,
        string? server_name,
        int hours_back,
        DatabaseFilter databaseFilter,
        int limit,
        bool full_text,
        string? as_of,
        ILogger? logger,
        CancellationToken cancellationToken,
        int offset = 0,
        int? responseByteBudget = null)
#pragma warning restore CA1068
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, out var windowEnd) ?? McpHelpers.ValidateTop(limit)
            ?? McpHelpers.ValidateOffset(offset, limit, "limit");
        if (validation != null) return validation;

        try
        {
            var end = windowEnd;
            var start = end.AddHours(-hours_back);
            /* #4195: the baseline's own fixed lookback, ending at the recent window's start - no longer
               "every retained row before it", whose cost tracked retention rather than the window asked for. */
            var baselineStart = start.AddDays(-DarlingQueryStoreRegressionReader.BaselineLookbackDays);

            /* #6654: with no database chosen the read leaves out the databases the server DROPPED (named by an earlier database_states
               snapshot, absent from the newest), as get_top_procedures_by_cpu does (#5633 item 4): their queries would otherwise fill the
               page. A named database is read as asked; an unknown set (no snapshot) leaves out nothing. The names ride the payload. */
            databaseFilter = await CurrentDatabaseScope.NarrowAsync(postgres, resolved.ServerId, databaseFilter,
                asOfUtc: string.IsNullOrWhiteSpace(as_of) ? null : windowEnd, windowStartUtc: baselineStart, logger: logger, cancellationToken: cancellationToken);
            var leftOut = DatabasesLeftOut.Distinct(databaseFilter.ExcludedNames);

            /*
                Over-fetch by one. Comparing the row count to the cap reports truncation for a server that
                happens to have exactly `limit` regressions and nothing more, which is a false positive in
                the one field whose whole reason for existing is that the cap should not have to be inferred.
            */
            /* #6750: where THIS server's query_store_stats start, probed once and ahead of the read. The notice below reports it as
               effective_start, and the read divides each per-hour rate by the hours from the later of it and the plan's start, on the
               raw path and the table path alike, so the two cannot name different instants. The store-wide chunk floor the raw row
               clamp reads is not a per-server fact. A probe that throws is not rethrown here: the notice reads the same faulted task
               and answers Unavailable, and the read keeps the plan's start. */
            var floorTask = ProbeDataStartAsync();
            async Task<DateTime?> ProbeDataStartAsync() =>
                await DarlingMcpWindowNotice.Probe(postgres, "query_store_stats", resolved.ServerName, baselineStart, end, cancellationToken);
            DateTime? dataStart = null;
            try
            {
                dataStart = await floorTask;
            }
            catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
            {
                logger?.LogDebug(ex, "#6750 the data-start probe of query_store_stats failed; the rates divide by the plan's start");
            }

            var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
                postgres, resolved.ServerId, start, end, databaseFilter, offset + limit + 1, baselineStart, dataStart, cancellationToken);
            var rows = read.Rows;
            var historySource = read.Source;
            /* #6750: where the table read reached below raw's floor, each arm started where its own table proved complete history, and
               the notice names those starts instead of raw's. */
            var tableSpans = read.Spans is { BelowRawFloor: true } s ? s : null;

            /* #4966: where this server's query_store_stats start, checked against the EARLIER of the two windows this tool
               compares: the baseline's start, not the recent window's. A store that began inside the baseline compares
               against a shorter baseline than baseline_start names, and nothing else on the payload says so. Read ahead of the
               empty answers, which carry it too: "no query regressed" over a baseline the store only partly holds is not a true
               negative. Unfiltered by database_name (the floor is a property of the table). */
            var notice = tableSpans is not null
                ? TableNotice(tableSpans, baselineStart, start)
                : await DarlingMcpWindowNotice.ReadAsync(
                () => floorTask,
                baselineStart, end, "query_store_stats",
                tail: null,
                emptyAnswer: rows.Count == 0, logger: logger, cancellationToken: cancellationToken,
                /* #6750: the closing sentence follows where the data starts. Before baseline_end the baseline holds part of its span,
                   at or after it the baseline is empty, and after baseline_end (the recent window's start) the recent window is cut too. Both paths divide
                   each per-hour rate by the hours from this server's data start (the windows CTE's hours-held start), the instant
                   effective_start reports, so the note says so on either path. The row filters keep the requested start. */
                tailFor: effectiveStart => QueryStoreRegressionRules.GapSentence(effectiveStart, baselineStart) + " " + QueryStoreRegressionRules.TailFor(effectiveStart, start),
                /* #11924: one slack for the 24 and 168 hour reads, live and as_of. */
                slack: QueryStoreRegressionRules.WindowFloorSlack);

            /* #11340: an as_of read takes the interval table for intervals collected at or before the end and raw for the rest. An interval
               collected after the end whose as-of snapshot raw no longer holds stands on its table row, so the note counts it. */
            if (read.AsOfAfterEnd > 0)
            {
                var afterEndNote = AsOfAfterEndNote(read.AsOfAfterEnd);
                notice = notice with { TruncationNote = string.IsNullOrEmpty(notice.TruncationNote) ? afterEndNote : notice.TruncationNote + " " + afterEndNote };
            }

            if (rows.Count == 0)
                /* #7167: the all-clear rung below is a true negative only while the server is being collected. */
                return await DarlingServerOfflineNote.EmptyAsync(
                    postgres, resolved.ServerId, resolved.DisplayName, end,
                    McpHelpers.WithDatabasesLeftOut(
                        await EmptyAsync(postgres, resolved.DisplayName, resolved.ServerId, start, end, baselineStart, hours_back, databaseFilter, notice, read, tableSpans, dataStart, !string.IsNullOrWhiteSpace(as_of), logger, cancellationToken), leftOut)!,
                    cancellationToken, start);

            /* #6750: always present. On the table path below raw's floor each arm's own start; otherwise both are the notice's effective_start. */
            var costBaselineStart = tableSpans is not null ? McpHelpers.FormatEffectiveStart(tableSpans.CostStart) : notice.EffectiveStart;
            var failureBaselineStart = tableSpans is not null ? McpHelpers.FormatEffectiveStart(tableSpans.FailureStart) : notice.EffectiveStart;

            if (offset > 0 && rows.Count <= offset)
                return McpHelpers.Status("empty", $"No query regressions past offset {offset}: the window holds {rows.Count}.");

            var fromOffset = rows.Skip(offset).ToList();
            var truncated = fromOffset.Count > limit;
            var shown = fromOffset.Take(limit).ToList();

            /* #10842: each shown row's compiled parameters, from the plan its group ran under last in the recent window. One store read for
               the page. A failed read costs the field, never the rows: the field is null and compiled_parameters_note says the read failed
               (#10848 review), so a null is not read as "the plan has no parameter list". */
            var (recentPlans, recentPlansFailed) = await ReadRecentPlansAsync(postgres, resolved.ServerId, shown, start, end, logger, cancellationToken);

            var json = JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                hours_back,
                /* The window floor, always present (false and null when the store covered the baseline). No effective_hours_back:
                   this payload carries a page `truncated`, and the census holds that key apart for the window floor, so the reach
                   is the instant. */
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                /* #5809: which tier answered, in get_query_store_top's words (interval_table or raw). */
                history_source = historySource,
                database_name = databaseFilter.Describe(),
                /*
                    Named so the caller cannot mistake which side is which. "baseline" is NOT a fixed
                    lookback: it is everything collected before the window, so a longer hours_back makes
                    the recent window bigger AND the baseline shorter.
                */
                recent_window_start = McpHelpers.FormatUtcInstant(start),
                recent_window_end = McpHelpers.FormatUtcInstant(end),
                /* #4195: a fixed lookback ending at recent_window_start, not "every capture ever collected
                   before it" - the baseline no longer grows with retention. */
                baseline_start = McpHelpers.FormatUtcInstant(baselineStart),
                baseline_end = McpHelpers.FormatUtcInstant(start),
                cost_baseline_start = costBaselineStart,
                failure_baseline_start = failureBaselineStart,
                baseline_is = tableSpans is not null
                    ? "Cost: Query Store Regular runs from cost_baseline_start to baseline_end. Timeouts and errors: Aborted and Exception runs from failure_baseline_start to baseline_end"
                    : $"Query Store captures from baseline_start to recent_window_start ({DarlingQueryStoreRegressionReader.BaselineLookbackDays} days)",
                gate = "Regular average CPU regressed by more than 25% and the rise in CPU per run times the recent runs added at least 1 s of CPU over the window (cost), or the recent Aborted (timeouts) or Exception (errors) rate per hour is at least twice the baseline's (or nonzero where the baseline had none) with at least 3 such runs",
                /* #6128: every regression that passed the gate, whatever limit asked for; returned_count is this page. */
                regression_count = Math.Max(rows[0].TotalCount, rows.Count),
                returned_count = shown.Count,
                truncated,
                regressions = shown.Select(r => RegressionRowJson(r, full_text, recentPlans)),
                /* #10848 review: why every row's compiled_parameters is null when the recent-plan read failed; null otherwise. */
                compiled_parameters_note = recentPlansFailed ? RecentPlanReadFailedNote : null,
                /* #6654: the dropped databases this read left out, in the words get_top_procedures_by_cpu uses. */
                databases_left_out = DatabasesLeftOut.Named(leftOut),
                databases_left_out_count = DatabasesLeftOut.Count(leftOut),
                databases_left_out_note = DatabasesLeftOut.Note(leftOut),
            }, McpHelpers.JsonOptions);

            /* A failed probe costs the notice, never the rows (see DarlingMcpWindowNotice.ReadAsync). */
            var reply = notice.IsUnavailable ? DarlingMcpWindowNotice.WithoutKeys(json) : json;
            /* #12930: the MCP page is held to the response budget, the last rows left off. */
            return responseByteBudget is int budget
                ? McpResponseBudget.CapOffsetReply(reply, "regressions", "worst first", "regressions", "limit", offset, McpResponseBudget.AsOfArgument(windowEnd),
                    (payload, kept, inScope) =>
                    {
                        payload["returned_count"] = kept;
                        payload["truncated"] = truncated || kept < inScope;
                    }, budget, "")
                : reply;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_query_store_regressions", ex);
        }
    }


    /// <summary>
    /// #4198: the reader's figures come off <c>AVG()</c> over microsecond integers and serialize with a long decimal tail, so they are rounded
    /// to 2 places at the JSON edge only.
    /// </summary>
    private static double Round(double value) => Math.Round(value, 2);

    /// <summary>
    /// The window-floor notice of a table read that reached below raw's floor (#6750). No raw probe: each arm was compared from where its own table
    /// proved complete history (<see cref="DarlingQueryStoreRegressionReader.RegressionSpans"/>), so <c>effective_start</c> is the later of the two
    /// (<see cref="DarlingMcpWindowNotice.Later"/>). <c>window_truncated</c> uses the shared ninety-minute slack. The note names each start (#4966)
    /// and the table that served it.
    /// </summary>
    internal static McpWindowNotice TableNotice(DarlingQueryStoreRegressionReader.RegressionSpans spans, DateTime baselineStart, DateTime baselineEnd)
    {
        var later = DarlingMcpWindowNotice.Later(spans.CostStart, spans.FailureStart)!.Value;
        var truncated = RawWindowFloor.IsTruncated(later, baselineStart, QueryStoreRegressionRules.WindowFloorSlack);
        var effective = RawWindowFloor.EffectiveStart(later, baselineStart);
        return new McpWindowNotice(McpHelpers.FormatEffectiveStart(effective), truncated,
            truncated ? TableNote(spans, baselineEnd) + " " + QueryStoreRegressionRules.GapSentence(effective, baselineStart) : null);
    }

    /// <summary>The note of <see cref="TableNotice"/>: which table served which arm, and from when.</summary>
    internal static string TableNote(DarlingQueryStoreRegressionReader.RegressionSpans spans, DateTime baselineEnd)
    {
        var cost = McpHelpers.FormatEffectiveStart(spans.CostStart);
        var failure = McpHelpers.FormatEffectiveStart(spans.FailureStart);
        /* #7729: no table names and no retention figures. The page prints this sentence, and a person cannot act on query_store_interval_wide: they need
           how far back each comparison reaches. */
        var note = "This range reaches past the detailed history this server keeps, so the baseline was read from its Query Store interval summaries, each from where it holds complete history. ";
        note += spans.CostFromLatest
            ? $"Cost (Regular runs) was compared from {cost}, and timeouts and errors from {failure}, each to the end of the baseline."
            : $"Cost, timeouts and errors were compared from {failure} to the end of the baseline.";
        if (DateTime.SpecifyKind(spans.FailureStart, DateTimeKind.Unspecified) >= DateTime.SpecifyKind(baselineEnd, DateTimeKind.Unspecified))
        {
            note += " That timeouts and errors baseline holds no hours, so timeouts and errors are flagged on recent runs alone.";
        }

        return note + " Each per-hour rate divides by the hours from its own start.";
    }

    private static double? Round(double? value) => value is null ? null : Math.Round(value.Value, 2);

    /// <summary>One regression row. The Regular figures are always there. Each of the Aborted and Exception groups always carries its
    /// counts, so a 0 reads as none; its CPU and duration per execution are left out of a side with no runs (there is no figure to
    /// show), and its runs per hour only on a row whose reason names it, where they are the figure the reason was judged on (#5506).</summary>
    private static Dictionary<string, object?> RegressionRowJson(
        DarlingQueryStoreRegressionReader.RegressionRow r, bool full_text,
        Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>? recentPlans = null)
    {
        var row = new Dictionary<string, object?>
        {
                ["database_name"] = r.DatabaseName,
                ["query_id"] = r.QueryId,
                /* Banded from the duration percent by the TVF's CASE, whose ELSE is 'LOW' — which for a
                   row with NO duration ratio is a verdict about a number that does not exist. Null there
                   (#3541 A12); the SQL's band is kept verbatim for the viewer it is shared with. */
                ["severity"] = r.DurationRegressionPercent is null && r.RegressionReason == "cost" ? null : r.Severity,
                /* #5506: why the row is listed: cost, timeouts, errors or a comma-separated combination. */
                ["regression_reason"] = r.RegressionReason,
                ["baseline_duration_ms"] = Round(r.BaselineDurationMs),
                ["recent_duration_ms"] = Round(r.RecentDurationMs),
                ["duration_regression_percent"] = Round(r.DurationRegressionPercent),
                ["baseline_cpu_ms"] = Round(r.BaselineCpuMs),
                ["recent_cpu_ms"] = Round(r.RecentCpuMs),
                ["cpu_regression_percent"] = Round(r.CpuRegressionPercent),
                /* Null percents, and why (#3541 A12): a 0 baseline has no ratio, and the reader used to
                   publish that as 0 — "no change" — for the row that changed the most. */
                ["undefined_percents"] = UndefinedPercentNotes(r),
                /* The ranking key, and the one number that says whether this regression MATTERS: a
                   5 ms regression executed a million times outranks a 5-second one executed twice. It is
                   an absolute delta, so it exists for every row and a null ratio never sorts as 0. */
                ["additional_duration_ms"] = Round(r.AdditionalDurationMs),
                ["baseline_exec_count"] = r.BaselineExecCount,
                ["recent_exec_count"] = r.RecentExecCount,
                /* A plan count that moved between the two sides is the first thing to check: a query
                   that regressed while gaining a plan is usually a plan-choice problem, not a data one. */
                ["baseline_plan_count"] = r.BaselinePlanCount,
                ["recent_plan_count"] = r.RecentPlanCount,
            ["baseline_regular_per_hour"] = Round(r.BaselineRegularPerHour),
            ["recent_regular_per_hour"] = Round(r.RecentRegularPerHour),
        };
        AddGroup(row, "aborted", r.Aborted, r.RegressionReason.Contains("timeouts", StringComparison.Ordinal));
        AddGroup(row, "exception", r.Exception, r.RegressionReason.Contains("errors", StringComparison.Ordinal));
        row["last_execution_time"] = McpHelpers.FormatUtcInstant(r.LastExecutionTime);
        row["query_text"] = full_text ? r.QueryTextSample : McpHelpers.TruncateStatement(r.QueryTextSample, QueryTextPreviewLength);
        row["query_text_truncated"] = !full_text && r.QueryTextSample.Length > QueryTextPreviewLength;
        /* #10861 item A: a group that HAS a recent plan names it whether or not values came out of it, so a null plan id means only "no
           plan for the group in reach of the window", never "a plan with no parameter list". */
        RecentQueryStorePlan? recent = null;
        var hasRecent = recentPlans is not null && recentPlans.TryGetValue((r.DatabaseName, r.QueryId), out recent);
        var compiled = hasRecent ? CompiledParameters(recent!) : null;
        row["compiled_parameters"] = compiled?.Values;
        row["compiled_parameters_plan_id"] = hasRecent ? recent!.PlanId : null;
        return row;
    }

    /// <summary>
    /// #10842: the compiled parameter values of a group's recent plan (<see cref="PlanInputComparison.CompiledValues"/>) as parameter name to
    /// <c>ParameterCompiledValue</c> text, with the plan's id. Null for a plan that is not stored, was withheld by the statement filter, has no
    /// parameter list, or gives one parameter two values. A procedure's local variable is not in <c>ParameterList</c>, so it has no entry.
    /// </summary>
    internal static (Dictionary<string, string?> Values, long PlanId)? CompiledParameters(RecentQueryStorePlan plan)
    {
        var values = PlanInputComparison.CompiledValues(plan.PlanXml);
        if (values is not { Count: > 0 })
            return null;
        return (values.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal), plan.PlanId);
    }

    /// <summary>
    /// #10848 review: the <c>compiled_parameters_note</c> of a call whose recent-plan read threw. No exception text: it goes to the log.
    /// Lite's twin emits the same key.
    /// </summary>
    internal const string RecentPlanReadFailedNote = "compiled_parameters is null on every row: the recent-plan read failed. See the service log.";

    /// <summary>The recent plans of the page's groups, or null with <c>Failed</c> set when the read threw (the rows still return).</summary>
    private static async Task<(Dictionary<(string DatabaseName, long QueryId), RecentQueryStorePlan>? Plans, bool Failed)> ReadRecentPlansAsync(
        NpgsqlDataSource postgres, int serverId, List<DarlingQueryStoreRegressionReader.RegressionRow> shown,
        DateTime start, DateTime end, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            return (await DarlingStoredPlanReader.ReadRecentQueryStorePlansAsync(
                postgres, serverId, shown.Select(r => (r.DatabaseName, r.QueryId, r.RecentPlanId)).ToList(), start, end, cancellationToken), false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "#10842 the recent-plan read failed; compiled_parameters is null on every row");
            return (null, true);
        }
    }

    private static void AddGroup(Dictionary<string, object?> row, string name, DarlingQueryStoreRegressionReader.RunGroup? g, bool reasonNamesIt)
    {
        row["baseline_" + name + "_count"] = g?.BaselineCount ?? 0;
        row["recent_" + name + "_count"] = g?.RecentCount ?? 0;
        if ((g?.BaselineCount ?? 0) > 0)
        {
            row["baseline_" + name + "_cpu_ms"] = Round(g!.BaselineCpuMs);
            row["baseline_" + name + "_duration_ms"] = Round(g.BaselineDurationMs);
        }
        if ((g?.RecentCount ?? 0) > 0)
        {
            row["recent_" + name + "_cpu_ms"] = Round(g!.RecentCpuMs);
            row["recent_" + name + "_duration_ms"] = Round(g.RecentDurationMs);
        }
        if (reasonNamesIt)
        {
            row["baseline_" + name + "_per_hour"] = Round(g?.BaselinePerHour);
            row["recent_" + name + "_per_hour"] = Round(g?.RecentPerHour);
        }
    }

    /// <summary>
    /// Which of a row's two regression percents are undefined, and why (#3541). Each divides through <c>NULLIF(baseline, 0)</c>, so a NULL means
    /// no denominator, not no change. Null when every percent is defined. Lite's twin builds the same sentences.
    /// </summary>
    private static List<string>? UndefinedPercentNotes(DarlingQueryStoreRegressionReader.RegressionRow r)
    {
        List<string>? notes = null;
        /* #5506: a row listed only for timeouts or errors can have no Regular runs on one side, so there is no cost comparison:
           say so once instead of calling a missing side a zero baseline. */
        if (r.BaselineExecCount == 0 || r.RecentExecCount == 0)
        {
            return r.DurationRegressionPercent is null || r.CpuRegressionPercent is null
                ? new List<string> { "duration_regression_percent and cpu_regression_percent are null: there are no Regular runs in the " + (r.BaselineExecCount == 0 ? "baseline" : "recent") + " window, so this row has no cost comparison; it is listed for regression_reason." }
                : null;
        }

        void Note(string field, string baseline, string recent)
            => (notes ??= new List<string>()).Add(
                $"{field} is null: no_baseline, {baseline} is 0, so the ratio has no denominator; this is NOT 0% change. Compare {baseline} to {recent} directly.");

        if (r.DurationRegressionPercent is null) Note("duration_regression_percent", "baseline_duration_ms", "recent_duration_ms");
        if (r.CpuRegressionPercent is null) Note("cpu_regression_percent", "baseline_cpu_ms", "recent_cpu_ms");
        return notes;
    }

    /// <summary>
    /// What zero regressions means, which is four different things and only one is good news. The dangerous one is a server whose whole
    /// collected history sits inside the requested window: it has no baseline, so "no regressions" would be a confident wrong answer.
    /// <para>#5015: with a <c>database_name</c> filter the same questions are asked of the filtered database alone, so only a database with both
    /// sides collected gets the all-clear.</para>
    /// </summary>
    private static async Task<string> EmptyAsync(
        NpgsqlDataSource postgres, string serverName, int serverId, DateTime start, DateTime end, DateTime baselineStart, int hours_back,
        DatabaseFilter databases, McpWindowNotice notice, DarlingQueryStoreRegressionReader.RegressionRead read, DarlingQueryStoreRegressionReader.RegressionSpans? tableSpans, DateTime? rawDataStart, bool replay, ILogger? logger, CancellationToken cancellationToken)
    {
        /* #10212: the engine gate first (permanent outranks fixable). The collector's newest run comes later, only where the window holds no
           measured answer: an all-clear or a missing side read from the window's rows is not replaced by today's run. Lite's twin does the same. */
        if (await DarlingEngineCapability.NotCollectedStatusAsync(postgres, serverId, serverName, "query_store", cancellationToken) is { } engineGap)
        {
            return engineGap;
        }

        /* #6750: when the table read reached below raw's floor, the two questions are asked of the table that served the cost arms, over
           the span it compared. Raw's probe would answer "no baseline" for a 168 hour read on a store whose raw tier keeps 4 days, while
           the per-interval table held the whole baseline. */
        Task<(bool HasBaseline, bool HasRecent)> CoverageAsync(DatabaseFilter filter) => tableSpans is not null
            ? DarlingQueryStoreRegressionReader.GetTableCoverageAsync(postgres, serverId, start, end, tableSpans, filter, cancellationToken)
            : DarlingQueryStoreRegressionReader.GetCoverageAsync(postgres, serverId, start, end, baselineStart, filter, cancellationToken);

        var (hasBaseline, hasRecent) = await CoverageAsync(DatabaseFilter.All);

        /* #6829: where the data the answer could read starts: the table path's later arm start, else this server's raw start. */
        var floor = tableSpans is not null ? DarlingMcpWindowNotice.Later(tableSpans.CostStart, tableSpans.FailureStart) : rawDataStart;

        if (!hasBaseline && !hasRecent)
        {
            /* #10212: the window holds no measured answer, so the collector's newest run speaks first: a named skip (Query Store off, a refused
               grant) is asked before the window notice or the healthy-empty message. Lite's twin. */
            if (await DarlingRuntimePrecondition.StatusAsync(postgres, serverId, serverName, "query_store", (baselineStart, end), cancellationToken) is { } precondition)
            {
                return precondition;
            }

            /* #6877: a window that ENDS before the kept data starts (an as_of replay) is not a server that has stored nothing yet: when
               the server was being collected before the window, its data was stored and aged out. Say that, with the window-floor hints,
               and leave out the first-interval answer, which describes the server now and not the window. */
            var beforeHistory = await RetentionCause.ForWindowAsync(postgres, serverId, baselineStart, end, floor, tableSpans is not null, cancellationToken);
            if (beforeHistory is { MonitoredBefore: true } aged)
            {
                /* The notice read above had no floor to report (the probe answers null for a window that ends before the data), so
                   the hints are built from the oldest row found here: effective_start is where the data starts. */
                return McpHelpers.Status("unavailable", aged.Message, DarlingMcpWindowNotice.Build(aged.Floor, baselineStart, "query_store_stats").AsHints());
            }

            if (await DarlingServerOfflineNote.AddedAfterRangeAsync(postgres, serverId, baselineStart, end, notice.AsHints(), cancellationToken) is { } addedLater)
            {
                return addedLater;
            }

            /* #12963: no later row is kept either, but the log shows that the window's runs stored some. Arms of the interval tables that both
               start at or after the window's end reached none of it, so their start is not the window's. */
            var reachedNothing = tableSpans is not null && tableSpans.CostStart >= end && tableSpans.FailureStart >= end;
            var windowNotice = reachedNothing ? DarlingMcpWindowNotice.Build(null, baselineStart, "query_store_stats", emptyAnswer: true) : notice;
            if (await DarlingMcpWindowNotice.NotHeldAsync(
                postgres, serverId, "query_store", baselineStart, end, () => Task.FromResult(windowNotice), "Query Store", "there is nothing to compare", cancellationToken) is { } notHeld)
            {
                return McpHelpers.Status("unavailable", notHeld.Finding, notHeld.Notice.AsHints());
            }

            /* #13018: the answers below are for a server that has stored nothing at all. One with history outside the range is told that. */
            if (await DarlingTrendReader.HasAnyQueryStoreHistoryAsync(postgres, serverId, cancellationToken))
            {
                return beforeHistory is { } early
                    ? McpHelpers.Status("unavailable", early.Message, DarlingMcpWindowNotice.Build(early.Floor, baselineStart, "query_store_stats").AsHints())
                    : McpHelpers.Status("unavailable", CollectorRuntimePrecondition.QueryStoreNothingInRangeMessage(serverName, baselineStart, end), notice.AsHints());
            }

            /* #6181: Query Store on, collector healthy, first interval not closed yet: say so instead of "may be OFF". */
            return (await DarlingRuntimePrecondition.QueryStoreFirstIntervalMessageAsync(postgres, serverId, serverName, databases, cancellationToken)
                    is { } firstInterval ? McpHelpers.Status("unavailable", firstInterval + (replay ? $" That is this server's state now, not as of {end:yyyy-MM-dd HH:mm}Z, the end of the requested window, which holds no Query Store sample." : "") + " There is nothing to compare yet, so this is not a report of zero regressions.") : null)
                /* #10212: query_store can finish a run with nothing to store, so a newest run that succeeded and a window with no rows is a true
                   negative: empty, as get_query_store_top answers it. Lite's twin. */
                ?? (!replay && await DarlingRuntimePrecondition.HealthyEmptyAsync(postgres, serverId, serverName, "query_store", "Query Store intervals", (baselineStart, end), cancellationToken)
                    is { } healthyEmpty ? healthyEmpty.Envelope() : null)
                ?? McpHelpers.Status(
                    "unavailable",
                    $"No Query Store data has EVER been collected for {serverName}, so this is NOT a report of zero regressions: there is nothing to compare. Query Store may be OFF on this server's databases, which get_query_store_health will say; otherwise check that collection is running for this server.");
        }

        if (!hasBaseline)
        {
            /* #6829: a server monitored since before the baseline window whose kept data starts after it has a baseline that retention
               dropped, not one that was never collected, so the two causes below would both be false. */
            var kept = await RetentionCause.ForServerAsync(postgres, serverId, baselineStart, start, floor, tableSpans is not null, cancellationToken);
            return McpHelpers.Status(
                "unavailable",
                $"{serverName} has no Query Store capture in the {DarlingQueryStoreRegressionReader.BaselineLookbackDays}-day baseline window before this window, so there is no baseline to compare against and no regression can be detected however badly one regressed. This is NOT a clean bill of health. "
                    + (kept ?? $"Either this server's whole collected history falls {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, or it has none older than the baseline lookback yet."),
                notice.AsHints());
        }

        if (!hasRecent)
        {
            return McpHelpers.Status(
                "empty",
                $"{serverName} has Query Store history from before this window but nothing collected {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so there is a recent side missing rather than nothing to report. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                notice.AsHints());
        }

        /* #5015: the probe above is the SERVER's, so it answers a database_name filter the same whether the database was
           compared or not, and only a database with BOTH sides collected can be the all-clear. The filter reads the same
           database the read was asked for, and the answer is decided from that pair with the server-wide answers' own
           statuses: neither side means the filter matched nothing, no baseline is the server-wide no-baseline answer and
           no capture in the window the server-wide missing-window answer, each naming the database. Lite's twin words
           it the same. */
        if (!databases.IsAll)
        {
            var (filteredBaseline, filteredRecent) = await CoverageAsync(databases);

            /* One name reads exactly as it always did. Two or more say "the chosen databases" where the one name stood
               (DatabaseFilter.Describe), and the singular database/its/that words go plural. */
            var one = databases.Names.Count == 1;
            var scope = one ? $"database_name '{databases.Names[0]}'" : DatabaseFilter.ManyDatabasesDescription;
            var that = one ? "that database" : "those databases";
            var thatPossessive = one ? "that database's" : "those databases'";

            if (!filteredBaseline && !filteredRecent)
            {
                return McpHelpers.Status(
                    "empty",
                    $"No Query Store capture on {serverName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))} or in the {DarlingQueryStoreRegressionReader.BaselineLookbackDays}-day baseline before it matched {scope}, so the filter matched nothing and this is NOT the all-clear: no query in {that} was compared. Check the database {(one ? "name" : "names")}, or drop the filter to read every database.",
                    notice.AsHints());
            }

            if (!filteredBaseline)
            {
                var keptSome = await RetentionCause.ForDatabaseAsync(postgres, serverId, baselineStart, start, floor, tableSpans is not null, one, cancellationToken);
                return McpHelpers.Status(
                    "unavailable",
                    $"{serverName} has no Query Store capture of {scope} in the {DarlingQueryStoreRegressionReader.BaselineLookbackDays}-day baseline window before this window, so there is no baseline for {that} to compare against and no regression of {(one ? "its" : "their")} queries can be detected however badly one regressed. This is NOT a clean bill of health: no query in {that} was compared. " + (keptSome ?? $"Either {thatPossessive} whole collected history falls {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, or {(one ? "it has" : "they have")} none older than the baseline lookback yet."),
                    notice.AsHints());
            }

            if (!filteredRecent)
            {
                return McpHelpers.Status(
                    "empty",
                    $"{serverName} has Query Store history of {scope} from before this window but nothing of {(one ? "it" : "them")} collected {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}, so {thatPossessive} recent side is missing rather than nothing to report, and this is NOT the all-clear: no query in {that} was compared. Widen hours_back, or check get_collection_health: a collector that stopped looks exactly like this.",
                    notice.AsHints());
            }
        }

        /* #14517: what the read left out, from the arms it compared. */
        var uncompared = await ReadUncomparedAsync(read, logger, cancellationToken);
        var ran = uncompared ?? [];
        var notCompared = ran.Where(d => !d.HasBaseline && d.QueriesWithoutBaseline > 0).Select(d => d.DatabaseName).ToList();
        var withoutBaseline = ran.Sum(d => d.QueriesWithoutBaseline);
        if (notCompared.Count > 0 && !ran.Any(d => d.HasBaseline))
        {
            return McpHelpers.Status("unavailable", QueryStoreRegressionRules.NothingComparedMessage(serverName, notCompared, withoutBaseline),
                UncomparedHints(notice, notCompared, withoutBaseline));
        }

        /* #12948: "no query regressed" is a claim about the recent window, so that is the range asked for. The answers above keep the data's own start. */
        if (!notice.IsUnavailable)
        {
            notice = notice.Judged(await DarlingMcpWindowNotice.JudgeQueryStoreAsync(postgres, serverId, start, end, heldElsewhere: tableSpans is not null, cancellationToken,
                tableSpans is null ? null : DarlingMcpWindowNotice.Later(tableSpans.CostStart, tableSpans.FailureStart)), end);
        }

        return McpHelpers.Status(
            "empty",
            notice.QuietUnlessCut(
                factual: $"No query on {serverName} regressed {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}. Both a baseline and this window were collected and no query's Regular average CPU is more than 25% worse than its baseline with at least 1 s of added CPU, and none of their timeouts or errors rose",
                coveredClaim: notCompared.Count > 0 ? QueryStoreRegressionRules.LimitedAllClearClaim : ": this is the all-clear for this read.",
                tail: (uncompared is null ? " " + UncomparedReadFailedNote : "")
                    + QueryStoreRegressionRules.AllClearTail(notCompared, withoutBaseline, DarlingQueryStoreRegressionReader.BaselineLookbackDays)),
            uncompared is null ? UncomparedHints(notice, null, null) : UncomparedHints(notice, notCompared, withoutBaseline));
    }

    /// <summary>#14517: the sentence and the <c>uncompared_note</c> hint of an all-clear whose second statement failed.</summary>
    internal const string UncomparedReadFailedNote = "Which queries and databases had no baseline could not be read, so some may not have been compared. See the service log.";

    /// <summary>What the read left out, or null when that statement failed or timed out (the main read's answer stands).</summary>
    private static async Task<List<DarlingQueryStoreRegressionReader.RanDatabase>?> ReadUncomparedAsync(
        DarlingQueryStoreRegressionReader.RegressionRead read, ILogger? logger, CancellationToken cancellationToken)
    {
        try
        {
            return await read.UncomparedAsync!(cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "#14517 the read of the queries without a baseline failed; the all-clear says so");
            return null;
        }
    }

    /// <summary>The window hints with what the read did not compare (#14517). Nulls mean that it could not be read.</summary>
    private static JsonObject UncomparedHints(McpWindowNotice notice, List<string>? notCompared, long? withoutBaseline)
    {
        var hints = JsonSerializer.SerializeToNode(notice.AsHints(), McpHelpers.JsonOptions) as JsonObject ?? new JsonObject();
        hints["queries_without_baseline"] = withoutBaseline;
        hints["databases_not_compared"] = JsonSerializer.SerializeToNode(notCompared, McpHelpers.JsonOptions);
        if (notCompared is null)
        {
            hints["uncompared_note"] = UncomparedReadFailedNote;
        }

        return hints;
    }
}
