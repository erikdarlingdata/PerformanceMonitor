/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Client;
using ModelContextProtocol.Protocol;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 2, the Darling speed budget: every served MCP read tool, called once on the first call of a fresh process against the
/// seeded 7-day store (<see cref="DarlingSpeedBudgetStore"/>, brought to the service's state by <see cref="DarlingSpeedBudgetState"/>).
/// The budget is <see cref="BudgetMs"/> milliseconds per first call. Pattern: <c>LiteFirstCallBudgetHarness</c>.
///
/// <para>The parent fact seeds once, lists the served tools with the writes off through the real <see cref="DarlingMcpHostService"/>,
/// resolves every run's arguments (and so reads every fact from the store) BEFORE the first cold step, so no child warms a page, then runs
/// one child process per tool: this same test executable, filtered to <see cref="ChildBodyName"/>. Before each child the parent runs the
/// shell command in <c>PM_FIRSTCALL_PG_RESTART</c> and waits until the store accepts connections, so the page cache and PostgreSQL's
/// buffers are cold. Unset, the report says WARM.</para>
///
/// <para>The child writes a <c>darling.json</c> (the store, the MCP host on a free loopback port, tokenless loopback), points
/// <c>DARLING_CONFIG</c> at it, starts the real host, does <c>initialize</c> and <c>tools/list</c>, and times ONE <c>tools/call</c> over
/// HTTP: the request, the binding, the filters, the tool and the serialized answer. The login is the store's owner, because a seed made by
/// the harness has no compose credential files for the mcp role; the report header says so.</para>
///
/// <para>The parent fails only when a child crashed or a served tool has a required parameter with no recipe. A call over the budget is a
/// MISS in the table and does not fail the fact: this pass reports. A HOLLOW answer (a no-data status word, every top-level array empty,
/// or a recipe fallback) is a seed gap unless <see cref="ExpectedEmpty"/> names the tool and why. It runs only when
/// <c>PM_TIMING_HARNESS</c> is <c>1</c>, and writes <c>darling-first-call-budget.json</c> and <c>.md</c> into <c>PM_TIMING_OUT</c>.</para>
///
/// <para>In the <c>darling-config-env</c> collection: the host reads <c>DARLING_CONFIG</c>, which is process-wide.</para>
/// </summary>
/* #1776 own-store: the pass seeds its own database on the DARLING_TEST_PG cluster (DarlingSpeedBudgetStore.SeedAsync) and drops it, so it shares no
   rows or relations with another live class. #11715 phase 2. */
[Collection("darling-config-env")]
public sealed class DarlingFirstCallBudgetHarness
{
    internal const double BudgetMs = 2000;
    private const string ChildBodyName = "FirstCallChildBody";
    private const string ToolEnv = "PM_FIRSTCALL_TOOL";
    internal const string StoreEnv = "PM_FIRSTCALL_STORE";
    private const string FactsEnv = "PM_FIRSTCALL_FACTS";
    internal const string ConfigEnv = "PM_FIRSTCALL_CONFIG";
    internal const string ResultEnv = "PM_FIRSTCALL_RESULT";
    private static readonly TimeSpan ChildLimit = TimeSpan.FromMinutes(3);
    private static readonly JsonSerializerOptions JsonOptions = new() { PropertyNameCaseInsensitive = true, WriteIndented = true };

    /// <summary>One run of one tool: <see cref="Label"/> is the tool, or <c>tool (7d)</c> for its 7-day run.</summary>
    internal sealed record Row(
        string Tool, string Label, double Ms, string Status, long Bytes, string? Error, string? Note, bool ArraysEmpty,
        List<string>? Fallbacks = null, DateTime? StartedUtc = null, DateTime? EndedUtc = null, List<string>? Jobs = null, string? Page = null,
        Row? Retry = null, List<string>? Autovacuum = null, DarlingFirstCallStatementCapture.Capture? Statements = null);

    /// <summary>One parameter of a served tool's input schema.</summary>
    internal sealed record Param(string Name, string Type, bool Required, string? FirstEnum, double? Maximum);

    /// <summary>One served tool: its name and parameters.</summary>
    internal sealed record ToolSpec(string Name, IReadOnlyList<Param> Params)
    {
        public Param? Find(string name) => Params.FirstOrDefault(p => p.Name == name);
    }

    /* ═══════════════════════════ what the pass knows about the tools ═══════════════════════════ */

    /// <summary>The coordinator's 18 slow tools (#11715): they run first, each with its default window and, where it takes a window, again over 7 days.</summary>
    internal static readonly string[] SlowTools =
    [
        "get_daily_summary_range", "get_query_fleet_summary", "get_headroom_projection", "get_finops", "get_top_procedures_by_cpu",
        "get_query_store_regressions", "get_query_store_hints", "get_query_store_top", "get_query_store_aborts", "get_forced_plans",
        "get_file_io_trend", "get_query_trend", "get_plan_xml", "get_fleet_overview", "analyze_server", "compare_analysis",
        "get_analysis_facts", "find_queries_by_text",
    ];

    /// <summary>
    /// Tools whose answer is empty or not data for a reason that is right for the seeded store (#11715), keyed by tool name with the reason.
    /// An answer from a tool not named here that has no data is a gap in the seed.
    /// </summary>
    internal static readonly Dictionary<string, string> ExpectedEmpty = new(StringComparer.Ordinal)
    {
        ["get_command_result"] = "a command row exists only after a write tool answered a command_id, and the seed makes none",
        ["get_compiles_after_evict"] = "a journal entry exists only after evict_cached_plan ran, and the seed makes none",
        ["get_custom_alert_rule"] = "a custom alert rule exists only after a write tool saved one, and the seed makes none",
        ["get_custom_view"] = "a saved view exists only after a write tool saved one, and the seed makes none",
        ["get_people"] = "people are added by a write tool or the web sign-in, and the seed makes none",
        ["list_custom_alert_rules"] = "custom alert rules are saved by a write tool, and the seed makes none",
        ["list_custom_views"] = "saved views are saved by a write tool, and the seed makes none",
        ["get_mute_rules"] = "mute rules are created by a write tool, and the seed makes none",
        ["list_alert_sources"] = "alert sources are added by a write tool, and the seed makes none",
        ["list_query_tag_rules"] = "query tag rules are saved by a write tool, and the seed makes none",
        ["list_investigation_requests"] = "an investigation request is raised by a write tool or an agent, and the seed makes none",
        ["get_investigation_evidence"] = "a request id comes only from list_investigation_requests, which is empty until a request is raised, so the lookup finds none",
        ["get_investigation_reports"] = "a report is submitted by an investigating agent through a write tool, and the seed makes none",
        ["wait_for_investigation_requests"] = "it waits for a request an agent or a write tool raises, and the seed makes none",
        ["get_change_windows"] = "a change window is declared by a write tool, and the seed makes none",
        ["get_agent_permissions"] = "an identity is marked by a write tool, and the seed makes none",
        ["get_agent_activity"] = "an identity is marked by a write tool, and the seed makes none",
        ["get_agent_permission_changes"] = "an identity is marked by a write tool, and the seed makes none",
        ["get_change_watches"] = "a change watch is set by a write tool, and the seed makes none",
        ["get_saved_perfcast_projections"] = "a projection is saved by a write tool, and the seed makes none",
        ["get_store_maintenance_readiness"] = "the healthy answer is empty: the verdict says the store is safe for maintenance, and the lists it would fill (a strong lock, a long transaction, a running vacuum, a replication slot holding WAL, a crashed job) have nothing to name on an idle store",
        ["get_identity_capacity_exclusions"] = "an exclusion is added by a write tool, and the seed makes none",
    };

    /// <summary>Which seeded server a tool is called for.</summary>
    internal static DarlingSeededServerKind ServerKindFor(string tool) =>
        tool.StartsWith("get_pg_", StringComparison.Ordinal) ? DarlingSeededServerKind.PostgreSql
        : tool.Contains("blocking", StringComparison.Ordinal) || tool.Contains("blocked", StringComparison.Ordinal) || tool.Contains("deadlock", StringComparison.Ordinal)
            ? DarlingSeededServerKind.Blocking
            : DarlingSeededServerKind.Busy;

    /* ═══════════════════════════ the answer, the hollow test, the report ═══════════════════════════ */

    /// <summary>What the report needs of an answer: its status word, and whether it has top-level arrays that are all empty.</summary>
    internal sealed record AnswerShape(string Status, bool ArraysEmpty, string? Message);

    /// <summary>Reads an answer's <c>status</c> (data when it has none), whether every top-level array in it is empty, and its <c>message</c>.</summary>
    internal static AnswerShape Analyze(string text, bool isError)
    {
        if (isError) return new AnswerShape("error", false, Truncate(text, 160));
        try
        {
            using var doc = JsonDocument.Parse(text);
            var root = doc.RootElement;
            if (root.ValueKind == JsonValueKind.Array) return new AnswerShape("data", root.GetArrayLength() == 0, null);
            if (root.ValueKind != JsonValueKind.Object) return new AnswerShape(root.ValueKind.ToString().ToLowerInvariant(), false, null);
            var status = root.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.String ? s.GetString()! : "data";
            var arrays = root.EnumerateObject().Where(p => p.Value.ValueKind == JsonValueKind.Array).ToList();
            var message = root.TryGetProperty("message", out var m) && m.ValueKind == JsonValueKind.String ? m.GetString() : null;
            return new AnswerShape(status, arrays.Count > 0 && arrays.All(p => p.Value.GetArrayLength() == 0), message);
        }
        catch (JsonException)
        {
            return new AnswerShape("text", false, null);
        }
    }

    /// <summary>
    /// The status words that say a read found nothing to time (#11715): the tools' own no-data words, from the empty-result guide in the server
    /// instructions. Any other status word (<c>findings</c>, <c>ok</c>, <c>deadlocks</c>, <c>table_bloat</c>, <c>text</c> for a plan) is the tool's own
    /// name for an answer with content, so it is not hollow on its status.
    /// </summary>
    internal static readonly HashSet<string> NoDataStatuses = new(StringComparer.Ordinal)
    {
        "empty", "unavailable", "not_collected", "precondition", "invalid", "error", "not_found",
    };

    /// <summary>
    /// Why a row's answer is hollow, or null when it is not (#11715): a no-data status (<see cref="NoDataStatuses"/>), every top-level array
    /// empty, or a recipe fallback (the seed lacked the value the argument was meant to be). A call that failed is a miss, not hollow.
    /// </summary>
    internal static string? HollowReason(Row r)
    {
        if (r.Status is "crashed" or "timeout" or "exception" || r.Error is not null) return null;
        var reasons = new List<string>();
        if (NoDataStatuses.Contains(r.Status)) reasons.Add("status " + r.Status);
        if (r.ArraysEmpty) reasons.Add("every top-level array is empty");
        if (r.Fallbacks is { Count: > 0 }) reasons.Add("recipe fallback for " + string.Join(", ", r.Fallbacks));
        return reasons.Count == 0 ? null : string.Join("; ", reasons);
    }

    /// <summary>
    /// True when a 7-day run was refused for its window (#11715): the answer is <c>invalid</c> and its message names a window parameter the
    /// tool takes (get_finops names <c>hours_back</c>, compare_analysis too). Such a tool has no 7-day form: its run is dropped from the timed
    /// rows and listed in the report. Judged on the tool's own message, before the harness adds its cap note. An <c>invalid</c> that names
    /// anything else is a bad recipe and stays a hollow row.
    /// </summary>
    internal static bool RefusesSevenDay(Row r, ToolSpec tool)
    {
        if (r.Status != "invalid" || string.IsNullOrEmpty(r.Note)) return false;
        var names = tool.Params.Select(p => p.Name).Where(n => n is "hours_back" or "days" || (n.Contains('_', StringComparison.Ordinal) && WindowPairs.Any(w => w.Start == n || w.End == n)));
        return names.Any(n => System.Text.RegularExpressions.Regex.IsMatch(r.Note, @"\b" + System.Text.RegularExpressions.Regex.Escape(n) + @"\b"));
    }

    /// <summary>The report's line on the Query Store read indexes at pass time (#11715): how many are valid, and the names of any that are not.</summary>
    internal static string IndexLine(IReadOnlyDictionary<string, bool> validity)
    {
        var notValid = validity.Where(v => !v.Value).Select(v => v.Key).ToList();
        return $"Query Store read indexes valid at pass time (pg_index.indisvalid): {validity.Count - notValid.Count} of {validity.Count}"
               + (notValid.Count == 0 ? "." : ". Not valid: " + string.Join(", ", notValid) + ".");
    }

    /// <summary>The report's measured split of the policy jobs step (#11715): the work, the scheduler's runs for all jobs together, and the total.</summary>
    internal static string? JobsTimings(IReadOnlyDictionary<string, TimeSpan> timings) =>
        timings.TryGetValue("policy_jobs_work", out var work) && timings.TryGetValue("policy_jobs_scheduled", out var scheduled)
            ? FormattableString.Invariant($"Took {work.TotalSeconds:0.0} s for the work and {scheduled.TotalSeconds:0.0} s for the scheduler's runs.")
            : null;

    /// <summary>One timing over the bar, or a call that failed (#11715). A row that is not a miss on its first timing is never re-timed.</summary>
    internal static bool MissedOnce(Row r) => r.Ms > BudgetMs || r.Status is "timeout" or "crashed" or "exception" || r.Error is not null;

    /// <summary>
    /// A miss is a row over the bar on its first timing AND on its one re-time (#11715): a single row can spike on a shared runner with no code change,
    /// a slow read is slow every time. A row with no re-time is judged on its first timing alone.
    /// </summary>
    internal static bool IsMiss(Row r) => MissedOnce(r) && (r.Retry is null || IsMiss(r.Retry));

    /// <summary>
    /// After the timed pass, times every row that missed once more (#11715), the same way it was timed the first time: <paramref name="again"/> returns a
    /// fresh cold call with the same arguments, or null for a row it has no call for. A row under the bar is never re-timed.
    /// </summary>
    internal static async Task<List<Row>> RetimeMissesAsync(IReadOnlyList<Row> rows, Func<Row, Task<Row>?> again)
    {
        var result = new List<Row>(rows.Count);
        foreach (var row in rows)
        {
            var retry = MissedOnce(row) ? again(row) : null;
            result.Add(retry is null ? row : row with { Retry = await retry });
        }

        return result;
    }

    /// <summary>The note a re-timed row carries: its first time stays in the row, and this says what the second time found.</summary>
    internal static string? RetryNote(Row r) => r.Retry is null ? null : string.Create(CultureInfo.InvariantCulture,
        $"over the bar on the first call, re-timed once: {r.Retry.Ms:0} ms{(IsMiss(r.Retry) ? ", a miss both times" : ", under the bar, not a miss")}");

    /// <summary>The markdown and JSON of a pass, in Lite's shape with the Darling additions (the warm/cold line, the scale, the 7-day rows, jobs that ran).</summary>
    internal static (string Markdown, string Json) BuildReport(
        IReadOnlyList<Row> rows, IReadOnlyList<string> noRecipe, IReadOnlyList<string> notServed, bool cold, double scale, string login,
        IReadOnlyList<string>? noSevenDay = null, string? indexLine = null, string? jobsTimings = null, string? statisticsLine = null)
    {
        var sorted = rows.OrderByDescending(r => r.Ms).ToList();
        var misses = sorted.Where(IsMiss).Select(r => r.Label).ToList();
        var hollow = sorted.Select(r => (r.Label, r.Tool, Reason: HollowReason(r))).Where(h => h.Reason is not null).ToList();
        var unexplained = hollow.Where(h => !ExpectedEmpty.ContainsKey(h.Tool)).Select(h => h.Label).ToList();
        var expected = hollow.Where(h => ExpectedEmpty.ContainsKey(h.Tool)).Select(h => h.Label).ToList();

        var text = new StringBuilder();
        text.AppendLine(string.Create(CultureInfo.InvariantCulture, $"First call of each served Darling MCP read tool, fresh process, seeded 7-day store at scale {scale}. Budget {BudgetMs:0} ms."));
        text.AppendLine();
        text.AppendLine(cold
            ? "COLD: the store was restarted before each call (PM_FIRSTCALL_PG_RESTART). The operating system's file cache may still be warm on a host that cannot drop it."
            : "WARM: PM_FIRSTCALL_PG_RESTART was not set, so no call started from a cold store.");
        text.AppendLine($"Store login: {login}.");
        if (indexLine is not null) text.AppendLine(indexLine);
        if (statisticsLine is not null) text.AppendLine(statisticsLine);
        text.AppendLine("Policy jobs: each TimescaleDB policy job ran once after the seed (CALL run_job for each, then one scheduler run for all together) and every scheduled job's next start was moved past the pass, so a restart finds none due (#11715)."
            + (jobsTimings is null ? "" : " " + jobsTimings));
        text.AppendLine();
        text.AppendLine($"Runs: {rows.Count}. Misses: {misses.Count}. Re-timed once because the first call missed: {rows.Count(r => r.Retry is not null)}. Hollow answers not explained by ExpectedEmpty: {unexplained.Count}. Hollow and expected: {expected.Count}. Tools with no recipe: {noRecipe.Count}.");
        var pageRows = rows.Where(r => r.Page is not null).ToList();
        if (pageRows.Count > 0)
            text.AppendLine($"Web page reads (#11715 phase 3, each read of the first open of the Overview, Wait Stats and Queries pages, over the Web host): {pageRows.Count}. Page misses: {pageRows.Count(IsMiss)}. Page rows are labelled with their page.");
        if (notServed.Count > 0) text.AppendLine("Named slow tools that are not served: " + string.Join(", ", notServed));
        if (noSevenDay is { Count: > 0 }) text.AppendLine("No 7-day form (the tool refuses the 7-day window, so it has one row): " + string.Join(", ", noSevenDay));
        if (unexplained.Count > 0) text.AppendLine("Hollow, a gap in the seed: " + string.Join(", ", unexplained));
        text.AppendLine();
        text.AppendLine("| Tool | ms | Budget | Status | Bytes | Note |");
        text.AppendLine("|---|---:|---|---|---:|---|");
        foreach (var r in sorted)
        {
            var notes = new List<string>();
            if (r.Error is not null) notes.Add(r.Error);
            if (HollowReason(r) is { } reason)
                notes.Add(ExpectedEmpty.TryGetValue(r.Tool, out var why) ? $"hollow, expected: {why}" : "HOLLOW: " + reason);
            if (r.Note is not null) notes.Add(r.Note);
            if (r.Jobs is { Count: > 0 }) notes.Add("TimescaleDB job ran during the call: " + string.Join(", ", r.Jobs));
            if (r.Autovacuum is { Count: > 0 }) notes.Add("autovacuum or autoanalyze finished during the call: " + string.Join(", ", r.Autovacuum));
            if (RetryNote(r) is { } retried) notes.Add(retried);
            text.AppendLine(string.Create(CultureInfo.InvariantCulture,
                $"| {r.Label} | {r.Ms:0} | {(IsMiss(r) ? "MISS" : "ok")} | {r.Status} | {r.Bytes} | {string.Join(". ", notes).Replace('|', '/').Replace('\n', ' ')} |"));
        }

        foreach (var n in noRecipe) text.AppendLine($"| {n} | | NO RECIPE | | | |");

        /* #11777: the statements behind each miss, first call and re-time. Only misses: the JSON carries the capture of every row. */
        foreach (var r in sorted.Where(IsMiss))
        {
            if (r.Statements is { } first)
            {
                text.AppendLine();
                text.Append(DarlingFirstCallStatementCapture.RenderMarkdown(r.Label, first));
            }

            if (r.Retry?.Statements is { } again)
            {
                text.AppendLine();
                text.Append(DarlingFirstCallStatementCapture.RenderMarkdown(r.Label + " (re-time)", again));
            }
        }

        var json = JsonSerializer.Serialize(new
        {
            budget_ms = BudgetMs,
            warm = !cold,
            scale,
            login,
            runs = rows.Count,
            misses = misses.Count,
            miss_runs = misses,
            hollow = unexplained.Count,
            hollow_runs = unexplained,
            hollow_expected = expected,
            no_recipe = noRecipe,
            not_served = notServed,
            no_seven_day_form = noSevenDay ?? [],
            rows = sorted.Select(r => new
            {
                r.Label, r.Tool, r.Page, ms = Math.Round(r.Ms, 1), r.Status, r.Bytes, r.Error, r.Note, miss = IsMiss(r), hollow = HollowReason(r),
                expected_empty = HollowReason(r) is not null && ExpectedEmpty.TryGetValue(r.Tool, out _) ? ExpectedEmpty[r.Tool] : null,
                r.Fallbacks, jobs = r.Jobs, autovacuum = r.Autovacuum, retry_ms = r.Retry is null ? (double?)null : Math.Round(r.Retry.Ms, 1), retry_status = r.Retry?.Status,
                statements = r.Statements, retry_statements = r.Retry?.Statements,
            }),
        }, JsonOptions);
        return (text.ToString(), json);
    }

    internal static string Truncate(string value, int max) => value.Length <= max ? value : value[..max];

    /* ═══════════════════════════ the parent ═══════════════════════════ */

    [Fact]
    public async Task EveryServedReadTool_FirstCallInAFreshProcess_IsTimedAgainstTheSeededStore()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Set PM_TIMING_HARNESS=1 to run the #11715 Darling first-call pass.");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.False(string.IsNullOrWhiteSpace(admin), "DARLING_TEST_PG names the PostgreSQL cluster the pass seeds into.");
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_SCALE") is { Length: > 0 } s ? s : "1.0", CultureInfo.InvariantCulture);
        var restart = Environment.GetEnvironmentVariable("PM_FIRSTCALL_PG_RESTART");
        var only = Environment.GetEnvironmentVariable("PM_FIRSTCALL_ONLY")?.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        var root = Path.Combine(Path.GetTempPath(), "pm-darling-firstcall-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(root);
        /* #11715: the seed's window ends when seeding starts and the pass runs after it (58 minutes of seeding and 33 of pass at scale 1.0). PM_FIRSTCALL_END_AGO_MIN
           ends a quick seed that many minutes before now, so a small run shows the same gap between the data and the clock. */
        var endAgoMinutes = double.Parse(Environment.GetEnvironmentVariable("PM_FIRSTCALL_END_AGO_MIN") is { Length: > 0 } ago ? ago : "0", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow.AddMinutes(-endAgoMinutes);
        var seedWatch = Stopwatch.StartNew();
        var state = new DarlingSpeedBudgetState();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin!, end, scale, state, ct);
        var phases = string.Join(", ", seeded.Timings.Concat(state.Timings).Select(t => FormattableString.Invariant($"{t.Key} {t.Value.TotalSeconds:0} s")));
        Console.WriteLine(FormattableString.Invariant($"Seeded {seeded.DatabaseName} at scale {scale} in {seedWatch.Elapsed.TotalSeconds:0} s: {phases}"));

        /* #11777: once, after the seed and before the first cold step. The store login here is the one that seeded it (the admin login, on its own database). It never fails the run: a store that cannot be read says why, and every row carries that. */
        var capture = await DarlingFirstCallStatementCapture.PrepareAsync(seeded.ConnectionString, ct);
        Console.WriteLine(capture.Ready ? "Statement capture: ready (pg_stat_statements, save off, track_planning on)." : "Statement capture: not ready, " + capture.Reason + ".");

        var passStartedUtc = DateTime.UtcNow;
        var bodySucceeded = false;
        try
        {
            var tools = await ListServedToolsAsync(seeded.ConnectionString, Path.Combine(root, "listing"), ct);
            Assert.True(tools.Count > 150, $"only {tools.Count} tools are served with the writes off: the listing is wrong");

            var plan = PlanRuns(tools, only);
            var notServed = SlowTools.Where(n => tools.All(t => t.Name != n) && (only is not { Length: > 0 } || only.Contains(n))).ToList();

            /* Every argument, and so every fact read from the store, is settled BEFORE the first cold step: no child then finds a page another read warmed. */
            var facts = new StoreFacts(seeded.ConnectionString);
            await facts.LoadAsync(ct);
            var work = new List<(ToolSpec Tool, string Label, Dictionary<string, JsonNode?> Args, List<string> Fallbacks, string? Note)>();
            var noRecipe = new List<string>();
            foreach (var (tool, sevenDay) in plan)
            {
                var server = seeded.Servers.FirstOrDefault(x => x.Kind == ServerKindFor(tool.Name)) ?? seeded.Servers.First(x => x.Kind == DarlingSeededServerKind.Busy);
                var resolved = await ResolveArgumentsAsync(tool, server, end, facts, ct);
                if (resolved.Missing.Count > 0)
                {
                    if (!sevenDay) noRecipe.Add($"{tool.Name}: {string.Join(", ", resolved.Missing)}");
                    continue;
                }

                string? note = null;
                if (sevenDay) note = SevenDayWindow(tool, resolved.Args, end);
                work.Add((tool, sevenDay ? tool.Name + " (7d)" : tool.Name, resolved.Args, resolved.Fallbacks, note));
            }

            var rows = new List<Row>();
            var noSevenDay = new List<string>();
            var topUp = new DarlingSpeedBudgetTopUp();
            var topUpTime = TimeSpan.Zero;
            /* #11715: the call of each row, kept to time again after the pass if the row misses: a fresh cold call with the same arguments. */
            var again = new Dictionary<string, Func<Task<Row>>>(StringComparer.Ordinal);
            foreach (var (tool, label, args, fallbacks, note) in work)
            {
                async Task<Row> TimeOnce()
                {
                    /* #11715: before the cold restart, so the copied pages are not warm for the call. */
                    var topUpWatch = Stopwatch.StartNew();
                    if (await topUp.TopUpIfDueAsync(seeded.ConnectionString, end, ct))
                    {
                        topUpTime += topUpWatch.Elapsed;
                        Console.WriteLine(FormattableString.Invariant($"Top-up {topUp.Runs} before {label} took {topUpWatch.Elapsed.TotalSeconds:0.0} s, {topUp.RowsWritten.Count} tables."));
                    }

                    return await RunCapturedCallAsync(restart, seeded.ConnectionString, capture,
                        () => RunChildAsync(tool.Name, label, args, fallbacks, seeded.ConnectionString, root, ct), ct);
                }

                var row = await TimeOnce();
                if (label.EndsWith(" (7d)", StringComparison.Ordinal) && RefusesSevenDay(row, tool))
                {
                    noSevenDay.Add(tool.Name);
                    continue;
                }

                row = row with { Note = note is null ? row.Note : (row.Note is null ? note : note + ". " + row.Note) };
                row = await WithBackgroundWorkAsync(seeded.ConnectionString, row, ct);
                rows.Add(row);
                again[label] = async () => await WithBackgroundWorkAsync(seeded.ConnectionString, await TimeOnce(), ct);
            }

            /* #11715 phase 3: the reads behind the first open of the Web pages, one cold start each, held to the same budget. */
            rows.AddRange(await DarlingFirstCallBudgetHarnessPages.RunAsync(seeded, end, restart, root, only, topUp, again, capture, ct));

            /* #11715: a row that missed is timed once more, and misses only if it misses both times. */
            var timed = await RetimeMissesAsync(rows, r => again.TryGetValue(r.Label, out var call) ? call() : null);
            rows.Clear();
            rows.AddRange(timed);

            var validity = await DarlingSpeedBudgetState.ReadQueryStoreIndexValidityAsync(seeded.ConnectionString, ct);
            var (markdown, json) = BuildReport(rows, noRecipe, notServed, cold: !string.IsNullOrWhiteSpace(restart), scale, "the store owner (no compose credential files in a seeded store)", noSevenDay,
                IndexLine(validity), JobsTimings(state.Timings), await StatisticsLineAsync(seeded.ConnectionString, passStartedUtc, ct));
            Console.WriteLine(markdown);
            if (Environment.GetEnvironmentVariable("PM_TIMING_OUT") is { Length: > 0 } outDir)
            {
                Directory.CreateDirectory(outDir);
                File.WriteAllText(Path.Combine(outDir, "darling-first-call-budget.md"), markdown);
                File.WriteAllText(Path.Combine(outDir, "darling-first-call-budget.json"), json);
            }

            var crashed = rows.Where(r => r.Status is "crashed" or "timeout").Select(r => $"{r.Label}: {r.Error}").ToArray();
            Assert.True(noRecipe.Count == 0, "a served tool has a required parameter with no recipe (add one to Recipes, keyed by the parameter name):" + Environment.NewLine + string.Join(Environment.NewLine, noRecipe));
            Assert.True(crashed.Length == 0, "a child process crashed or timed out:" + Environment.NewLine + string.Join(Environment.NewLine, crashed));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
            try { Directory.Delete(root, recursive: true); }
            catch (IOException) { /* best-effort cleanup of the temp folder */ }
            catch (UnauthorizedAccessException) { /* best-effort */ }
        }
    }

    /// <summary>The runs, in order: the slow tools first (each default, then 7-day where it takes a window), then every other tool by name.</summary>
    internal static List<(ToolSpec Tool, bool SevenDay)> PlanRuns(IReadOnlyList<ToolSpec> tools, string[]? only)
    {
        bool Wanted(string name) => only is not { Length: > 0 } || only.Contains(name, StringComparer.Ordinal);
        var runs = new List<(ToolSpec, bool)>();
        foreach (var name in SlowTools)
        {
            if (tools.FirstOrDefault(t => t.Name == name) is not { } tool || !Wanted(name)) continue;
            runs.Add((tool, false));
            if (TakesWindow(tool)) runs.Add((tool, true));
        }

        foreach (var tool in tools.Where(t => !SlowTools.Contains(t.Name) && Wanted(t.Name)).OrderBy(t => t.Name, StringComparer.Ordinal))
            runs.Add((tool, false));
        return runs;
    }

    /* ═══════════════════════════ the window ═══════════════════════════ */

    private static readonly (string Start, string End)[] WindowPairs =
        [("start_utc", "end_utc"), ("start_time", "end_time"), ("start", "end"), ("from_utc", "to_utc"), ("from", "to"), ("since", "until")];

    internal static bool TakesWindow(ToolSpec tool) =>
        tool.Find("hours_back") is not null || tool.Find("days") is not null || WindowPairs.Any(p => tool.Find(p.Start) is not null && tool.Find(p.End) is not null);

    /// <summary>
    /// Sets the 7-day window: <c>hours_back</c> 168 and <c>days</c> 7, each capped at the schema's maximum, and a start/end pair as the 7 days
    /// before <paramref name="end"/>. Returns a note when a cap applied.
    /// </summary>
    internal static string? SevenDayWindow(ToolSpec tool, Dictionary<string, JsonNode?> args, DateTime end)
    {
        string? note = null;
        if (tool.Find("hours_back") is { } hours)
        {
            var value = hours.Maximum is double max && max < 168 ? (long)max : 168;
            args["hours_back"] = JsonValue.Create(value);
            if (value < 168) note = $"hours_back capped at the schema maximum {value}";
        }

        if (tool.Find("days") is { } days)
        {
            var value = days.Maximum is double max && max < 7 ? (long)max : 7;
            args["days"] = JsonValue.Create(value);
            if (value < 7) note = (note is null ? "" : note + ". ") + $"days capped at the schema maximum {value}";
        }

        foreach (var (start, endName) in WindowPairs)
        {
            if (tool.Find(start) is null || tool.Find(endName) is null) continue;
            args[start] = JsonValue.Create(Stamp(end.AddDays(-7)));
            args[endName] = JsonValue.Create(Stamp(end));
        }

        return note;
    }

    internal static string Stamp(DateTime utc) => utc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    /* ═══════════════════════════ the recipes ═══════════════════════════ */

    /// <summary>Where a value came from, so a fallback shows in the report.</summary>
    internal sealed record Resolved(JsonNode? Value, bool Fallback);

    /// <summary>
    /// What a required parameter is filled with, keyed by the PARAMETER NAME: Lite's keys (<c>server_name</c>, <c>plan_xml</c>, <c>area</c>,
    /// <c>start_utc</c>, <c>end_utc</c>, <c>query</c>, and the hash, handle, id and name keys, which read the busiest value of the column
    /// of that name and fall back to Lite's fixed value), then the schema's first <c>enum</c> value, then the busiest value of the
    /// same-named column of the store (<c>McpEveryReadStore.ValueFor</c> does the same for the live tests), then an explicit value.
    /// A required parameter that none of these covers is returned as missing.
    /// </summary>
    internal static async Task<Resolved?> ResolveAsync(Param p, DarlingSeededServer server, DateTime end, StoreFacts facts, CancellationToken ct)
    {
        switch (p.Name)
        {
            case "server_name": return new Resolved(JsonValue.Create(server.ServerName), false);
            case "plan_xml": return PlanXml();
            case "start_utc": return new Resolved(JsonValue.Create(Stamp(end.AddHours(-4))), false);
            case "end_utc": return new Resolved(JsonValue.Create(Stamp(end)), false);
            case "query": return p.FirstEnum is null ? new Resolved(JsonValue.Create("memory"), false) : null;
        }

        /* Lite's area is tempdb; Darling's schema may name its own, so the enum wins when tempdb is not in it. */
        if (p.Name == "area" && p.FirstEnum is null) return new Resolved(JsonValue.Create("tempdb"), false);
        if (p.FirstEnum is not null) return new Resolved(Coerce(p.FirstEnum, p.Type), false);

        if (facts.HasColumn(p.Name))
        {
            var value = await facts.BusiestAsync(p.Name, server.ServerId, ct);
            if (value is not null && Coerce(value, p.Type) is { } coerced) return new Resolved(coerced, false);
            return new Resolved(Coerce(LiteFallbacks.GetValueOrDefault(p.Name) ?? TypeDefault(p.Type), p.Type), true);
        }

        if (Explicit.TryGetValue(p.Name, out var explicitValue)) return new Resolved(explicitValue(), false);
        return null;
    }

    /// <summary>Lite's fixed fallbacks, for the keys it shares with Darling.</summary>
    private static readonly Dictionary<string, string> LiteFallbacks = new(StringComparer.Ordinal)
    {
        ["query_hash"] = "0x0000000000000000",
        ["database_name"] = "master",
        ["plan_id"] = "1",
        ["plan_handle"] = "0x05000000000000000000000000000000000000000000000000",
        ["counter_name"] = "Batch Requests/sec",
        ["wait_type"] = "CXPACKET",
    };

    /// <summary>Values for a required parameter no table column carries and no enum fixes, keyed by parameter name.</summary>
    internal static readonly Dictionary<string, Func<JsonNode?>> Explicit = new(StringComparer.Ordinal)
    {
        /* A read that waits for something to happen is told not to. */
        ["timeout_seconds"] = () => JsonValue.Create(0),
        /* find_queries_by_text needs 3 characters or more: a word every statement of the seeded pool has. */
        ["pattern"] = () => JsonValue.Create("select"),
        /* The ids of rows only a write tool makes (a command, an eviction journal entry, a custom alert rule, a saved view): a lookup that finds none. */
        ["command_id"] = () => JsonValue.Create(1),
        ["journal_id"] = () => JsonValue.Create(1),
        ["rule_id"] = () => JsonValue.Create(1),
        ["view_id"] = () => JsonValue.Create(1),
        /* The composed-panel spec: one query_store_stats panel over the fleet, the shape the web composer sends. */
        ["spec"] = () => JsonValue.Create("{\"panel\":{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"},\"hours\":24}"),
    };

    /// <summary>A required parameter whose valid values depend on the tool (the name alone does not say), keyed by tool and parameter name.</summary>
    internal static readonly Dictionary<(string Tool, string Param), Func<JsonNode?>> ExplicitByTool = new()
    {
        [("get_finops", "view")] = () => JsonValue.Create("utilization"),
        [("get_finops_inventory", "view")] = () => JsonValue.Create("server_inventory"),
        /* #11715: the metric the trend reads from the seeded wait stats (the schema lists the names in its description, not in an enum). */
        [("get_server_trend", "metric")] = () => JsonValue.Create("total_waits"),
        /* get_query_repro_script builds its script from the stored text of one query hash. */
        [("get_query_repro_script", "kind")] = () => JsonValue.Create("query_hash"),
    };

    /// <summary>
    /// A well-formed rule definition for test_custom_alert_rule and backtest_custom_alert_rule (#11715): a literal in the validator's shape,
    /// since a rule is a JSON document, not a value the store holds. The metric reads the seeded wait stats.
    /// </summary>
    internal const string RuleDefinitionJson =
        "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":1},"
        + "\"predicate\":{\"op\":\"gt\",\"warnThreshold\":80,\"criticalThreshold\":95}}";

    private const string TimeFormat = "'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'";

    /// <summary>
    /// The arguments a tool needs beyond its required parameters, or in place of a required one the generic recipe can not make (#11715):
    /// optional parameters a tool answers with an <c>invalid</c> without (a filter, a table, a rule, a database), and the keys of one stored
    /// row for the plan tools, formatted the way the listing tool returns them. Values come from the seeded store through <paramref name="facts"/>,
    /// read before the first cold step. A fact the store lacks leaves the argument out and adds its name to <paramref name="fallbacks"/>.
    /// </summary>
    internal static async Task ToolSpecificArgumentsAsync(
        ToolSpec tool, DarlingSeededServer server, StoreFacts facts, Dictionary<string, JsonNode?> args, List<string> fallbacks, CancellationToken ct)
    {
        async Task<Dictionary<string, string?>?> Row(string key, string sql) => await facts.RowAsync(key, sql, server.ServerId, ct);
        void Set(string name, string? value)
        {
            if (value is null) { if (!fallbacks.Contains(name)) fallbacks.Add(name); return; }
            args[name] = Coerce(value, tool.Find(name)?.Type ?? "string");
            fallbacks.Remove(name);
        }

        switch (tool.Name)
        {
            case "test_custom_alert_rule":
            case "backtest_custom_alert_rule":
                args["definition"] = JsonValue.Create(RuleDefinitionJson);
                break;
            case "test_query_tag_rule":
                /* A draft of the one field that needs no tag and no pattern. */
                args["field"] = JsonValue.Create("text_tag");
                break;
            case "measure_store_table":
                /* A plain seeded table: the tool refuses a hypertable parent and names its chunks instead. */
                args["table"] = JsonValue.Create("collect.schema_objects");
                break;
            case "get_query_repro_script":
                Set("query_hash", await facts.BusiestAsync("query_hash", server.ServerId, ct));
                break;
            case "get_object_usage":
                Set("database_name", (await Row("object_usage_database",
                    "SELECT database_name FROM collect.index_object_stats WHERE server_id = @s AND database_name IS NOT NULL GROUP BY database_name ORDER BY count(*) DESC, database_name LIMIT 1"))?["database_name"]);
                break;
            case "find_schema_objects":
                Set("name_contains", (await Row("schema_object_name",
                    "SELECT object_name FROM collect.schema_objects WHERE server_id = @s AND valid_to IS NULL AND object_name IS NOT NULL ORDER BY object_name LIMIT 1"))?["object_name"]);
                break;
            case "get_active_query_plan_xml":
            {
                var row = await Row("active_plan",
                    $"SELECT to_char(collection_time, {TimeFormat}) AS collection_time, session_id::text AS session_id, COALESCE(request_id, 0)::text AS request_id "
                    + "FROM collect.query_snapshots WHERE server_id = @s AND query_plan IS NOT NULL ORDER BY collection_time DESC LIMIT 1");
                Set("collection_time", row?["collection_time"]);
                Set("session_id", row?["session_id"]);
                Set("request_id", row?["request_id"]);
                break;
            }
            case "get_blocking_plan_xml":
            {
                var row = await Row("blocking_plan",
                    $"SELECT to_char(event_time, {TimeFormat}) AS event_time, blocked_spid::text AS blocked_spid, blocking_spid::text AS blocking_spid, "
                    + "COALESCE(blocked_ecid, 0)::text AS blocked_ecid, COALESCE(blocking_ecid, 0)::text AS blocking_ecid "
                    + "FROM collect.blocked_process_reports WHERE server_id = @s AND blocked_query_plan_xml IS NOT NULL AND blocked_query_plan_xml <> '' ORDER BY collection_time DESC LIMIT 1");
                foreach (var name in new[] { "event_time", "blocked_spid", "blocking_spid", "blocked_ecid", "blocking_ecid" }) Set(name, row?[name]);
                break;
            }
            case "get_deadlock_plan_xml":
            {
                var row = await Row("deadlock_plan",
                    $"SELECT to_char(collection_time, {TimeFormat}) AS collection_time, to_char(deadlock_time, {TimeFormat}) AS deadlock_time, victim_process_id "
                    + "FROM collect.deadlocks WHERE server_id = @s AND victim_query_plan_xml IS NOT NULL AND victim_query_plan_xml <> '' ORDER BY collection_time DESC LIMIT 1");
                Set("collection_time", row?["collection_time"]);
                Set("deadlock_time", row?["deadlock_time"]);
                if (row?["victim_process_id"] is { } victim) args["victim_process_id"] = JsonValue.Create(victim);
                break;
            }
        }
    }

    private static string TypeDefault(string type) => type switch { "integer" or "number" => "1", "boolean" => "false", _ => "seed_missing" };

    private static JsonNode? Coerce(string value, string type) => type switch
    {
        "integer" => long.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var l) ? JsonValue.Create(l) : null,
        "number" => double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var d) ? JsonValue.Create(d) : null,
        "boolean" => bool.TryParse(value, out var b) ? JsonValue.Create(b) : null,
        _ => JsonValue.Create(value),
    };

    private static Resolved PlanXml()
    {
        var folder = Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans");
        var path = Path.Combine(folder, "key_lookup_plan.sqlplan");
        if (!File.Exists(path) && Directory.Exists(folder)) path = Directory.GetFiles(folder, "*.sqlplan").OrderBy(f => f, StringComparer.Ordinal).FirstOrDefault() ?? path;
        return File.Exists(path)
            ? new Resolved(JsonValue.Create(File.ReadAllText(path)), false)
            : new Resolved(JsonValue.Create("<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"/>"), true);
    }

    /// <summary>
    /// A tool's arguments: the server when it takes one, <c>timeout_seconds</c> 0 when it takes one, and every required parameter's recipe.
    /// <c>Missing</c> names the required parameters with no recipe; <c>Fallbacks</c> the ones filled with a fixed value because the store had none.
    /// </summary>
    internal static async Task<(Dictionary<string, JsonNode?> Args, List<string> Missing, List<string> Fallbacks)> ResolveArgumentsAsync(
        ToolSpec tool, DarlingSeededServer server, DateTime end, StoreFacts facts, CancellationToken ct)
    {
        var args = new Dictionary<string, JsonNode?>(StringComparer.Ordinal);
        var missing = new List<string>();
        var fallbacks = new List<string>();
        if (tool.Find("server_name") is not null) args["server_name"] = JsonValue.Create(server.ServerName);
        if (tool.Find("timeout_seconds") is not null) args["timeout_seconds"] = JsonValue.Create(0);
        /* #11715: a tool that takes a hash and a database (get_query_trend) reads one pair of query_stats, so the two come from one row. Resolved
           column by column, the busiest hash and the busiest database need not be a pair the table holds. */
        if (tool.Find("query_hash") is { Required: true } hashParam && tool.Find("database_name") is { Required: true } databaseParam
            && await facts.BusiestQueryPairAsync(server.ServerId, ct) is var (pairHash, pairDatabase))
        {
            args[hashParam.Name] = Coerce(pairHash, hashParam.Type);
            args[databaseParam.Name] = Coerce(pairDatabase, databaseParam.Type);
        }

        /* #11715: a tool that takes a query id and a database (the Query Store history and plan tools) reads one (database, query) of query_store_stats, so
           the two come from one row that has a stored plan. Resolved column by column, the busiest query id and the busiest database (of another table) need
           not be a pair the store holds, and the read answers with nothing for a pair it never saw. */
        if (tool.Find("query_id") is { Required: true } idParam && tool.Find("database_name") is { Required: true } nameParam
            && !args.ContainsKey(nameParam.Name) && await facts.BusiestQueryStorePairAsync(server.ServerId, ct) is { } storePair)
        {
            args[idParam.Name] = Coerce(storePair.QueryId, idParam.Type);
            args[nameParam.Name] = Coerce(storePair.Database, nameParam.Type);
        }

        foreach (var p in tool.Params.Where(p => p.Required))
        {
            if (args.ContainsKey(p.Name)) continue;
            var resolved = ExplicitByTool.TryGetValue((tool.Name, p.Name), out var forTool) ? new Resolved(forTool(), false) : await ResolveAsync(p, server, end, facts, ct);
            if (resolved is null)
            {
                missing.Add(p.Name);
                continue;
            }

            args[p.Name] = resolved.Value;
            if (resolved.Fallback) fallbacks.Add(p.Name);
        }

        await ToolSpecificArgumentsAsync(tool, server, facts, args, fallbacks, ct);
        missing.RemoveAll(args.ContainsKey);
        return (args, missing, fallbacks);
    }

    /// <summary>The store's collect columns and, per column, the busiest value, read once before any cold step.</summary>
    internal sealed class StoreFacts
    {
        private readonly string _connectionString;
        private readonly Dictionary<string, List<(string Table, bool HasServer)>> _columns = new(StringComparer.Ordinal);
        private readonly Dictionary<(string Column, int Server), string?> _values = new();

        public StoreFacts(string connectionString) =>
            _connectionString = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString;

        public bool HasColumn(string name) => _columns.ContainsKey(name);

        /// <summary>Reads the base tables of the collect schema and their columns, the tables of each column biggest first.</summary>
        public async Task LoadAsync(CancellationToken ct)
        {
            await using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync(ct);
            var found = new List<(string Table, string Column)>();
            var withServer = new HashSet<string>(StringComparer.Ordinal);
            await using (var command = new NpgsqlCommand(
                "SELECT c.table_name, c.column_name FROM information_schema.columns c JOIN information_schema.tables t "
                + "ON t.table_schema = c.table_schema AND t.table_name = c.table_name WHERE c.table_schema = 'collect' AND t.table_type = 'BASE TABLE'", connection))
            await using (var reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    found.Add((reader.GetString(0), reader.GetString(1)));
                    if (reader.GetString(1) == "server_id") withServer.Add(reader.GetString(0));
                }
            }

            var sizes = new Dictionary<string, long>(StringComparer.Ordinal);
            foreach (var table in found.Select(f => f.Table).Distinct(StringComparer.Ordinal))
                sizes[table] = await SizeAsync(connection, table, ct);
            foreach (var group in found.GroupBy(f => f.Column, StringComparer.Ordinal))
                _columns[group.Key] = group.Select(f => f.Table).OrderByDescending(t => sizes[t]).ThenBy(t => t, StringComparer.Ordinal).Select(t => (t, withServer.Contains(t))).ToList();
        }

        private static async Task<long> SizeAsync(NpgsqlConnection connection, string table, CancellationToken ct)
        {
            var name = "collect." + QuoteIdentifier(table);
            try
            {
                await using var command = new NpgsqlCommand($"SELECT COALESCE(hypertable_size('{name}'::regclass), pg_total_relation_size('{name}'::regclass))", connection);
                return Convert.ToInt64(await command.ExecuteScalarAsync(ct) ?? 0L, CultureInfo.InvariantCulture);
            }
            catch (PostgresException)
            {
                /* No TimescaleDB extension in this store: a plain relation size. */
                await using var command = new NpgsqlCommand($"SELECT pg_total_relation_size('{name}'::regclass)", connection);
                return Convert.ToInt64(await command.ExecuteScalarAsync(ct) ?? 0L, CultureInfo.InvariantCulture);
            }
        }

        /// <summary>The value the column holds most often among the first 20000 non-null rows of the biggest table that has it, for the server when the table is per server.</summary>
        public async Task<string?> BusiestAsync(string column, int serverId, CancellationToken ct)
        {
            if (_values.TryGetValue((column, serverId), out var cached)) return cached;
            string? value = null;
            await using var connection = new NpgsqlConnection(_connectionString);
            await connection.OpenAsync(ct);
            foreach (var (table, hasServer) in _columns[column])
            {
                var quoted = QuoteIdentifier(column);
                await using var command = new NpgsqlCommand(
                    $"SELECT v FROM (SELECT {quoted}::text AS v FROM collect.{QuoteIdentifier(table)} WHERE {quoted} IS NOT NULL" + (hasServer ? " AND server_id = @s" : "")
                    + " LIMIT 20000) x GROUP BY v ORDER BY count(*) DESC, v LIMIT 1", connection);
                if (hasServer) command.Parameters.AddWithValue("s", serverId);
                value = (string?)await command.ExecuteScalarAsync(ct);
                if (value is not null) break;
            }

            _values[(column, serverId)] = value;
            return value;
        }

        private readonly Dictionary<int, (string Hash, string Database)?> _pairs = new();

        /// <summary>
        /// The (query_hash, database_name) pair the most recent 20000 rows of <c>collect.query_stats</c> of the server hold most often, both from the same
        /// row, ties broken by the smaller hash and database, or null when the table holds no such row. Newest rows first, so the pair has history
        /// at the end of the seeded window whatever hour the seed ran at (#11715).
        /// </summary>
        public async Task<(string Hash, string Database)?> BusiestQueryPairAsync(int serverId, CancellationToken ct)
        {
            if (_pairs.TryGetValue(serverId, out var cached)) return cached;
            (string, string)? pair = null;
            try
            {
                await using var connection = new NpgsqlConnection(_connectionString);
                await connection.OpenAsync(ct);
                await using var command = new NpgsqlCommand(
                    "SELECT h, d FROM (SELECT query_hash::text AS h, database_name::text AS d FROM collect.query_stats "
                    + "WHERE server_id = @s AND query_hash IS NOT NULL AND database_name IS NOT NULL "
                    + "ORDER BY collection_time DESC, query_hash, database_name LIMIT 20000) x GROUP BY h, d ORDER BY count(*) DESC, h, d LIMIT 1", connection);
                command.Parameters.AddWithValue("s", serverId);
                await using var reader = await command.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct)) pair = (reader.GetString(0), reader.GetString(1));
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
            {
                /* A scratch store without query_stats: no pair, and the per-column path answers with its fallbacks. */
            }

            _pairs[serverId] = pair;
            return pair;
        }

        private readonly Dictionary<int, (string Database, string QueryId)?> _storePairs = new();

        /// <summary>
        /// The (database_name, query_id) pair the newest 20000 rows of <c>collect.query_store_stats</c> of the server hold most often, among the rows whose plan
        /// the plan map names, both from the same row, ties broken by the smaller database and id, or null when no row has one. Newest rows first, so the pair
        /// has history in the last day of the seeded window, and a stored plan, whatever hour the seed ran at (#11715).
        /// </summary>
        public async Task<(string Database, string QueryId)?> BusiestQueryStorePairAsync(int serverId, CancellationToken ct)
        {
            if (_storePairs.TryGetValue(serverId, out var cached)) return cached;
            (string, string)? pair = null;
            try
            {
                await using var connection = new NpgsqlConnection(_connectionString);
                await connection.OpenAsync(ct);
                await using var command = new NpgsqlCommand(
                    "SELECT d, q FROM (SELECT s.database_name::text AS d, s.query_id::text AS q FROM collect.query_store_stats s "
                    + "WHERE s.server_id = @s AND s.database_name IS NOT NULL AND s.query_id IS NOT NULL AND s.plan_id IS NOT NULL "
                    + "AND EXISTS (SELECT 1 FROM collect.query_store_plan_map m WHERE m.server_id = s.server_id AND m.database_name = s.database_name AND m.plan_id = s.plan_id) "
                    + "ORDER BY s.collection_time DESC, s.database_name, s.query_id LIMIT 20000) x GROUP BY d, q ORDER BY count(*) DESC, d, q LIMIT 1", connection);
                command.Parameters.AddWithValue("s", serverId);
                await using var reader = await command.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct)) pair = (reader.GetString(0), reader.GetString(1));
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
            {
                /* A scratch store without the Query Store tables: no pair, and the per-column path answers with its fallbacks. */
            }

            _storePairs[serverId] = pair;
            return pair;
        }

        private readonly Dictionary<(string Key, int Server), Dictionary<string, string?>?> _rows = new();

        /// <summary>
        /// The first row of <paramref name="sql"/> (one <c>@s</c> parameter, the server id) as column name to text, or null when it returns none or the
        /// relation is not there (a scratch store). Cached per key and server, so every row a run needs is read before the first cold step.
        /// </summary>
        public async Task<Dictionary<string, string?>?> RowAsync(string key, string sql, int serverId, CancellationToken ct)
        {
            if (_rows.TryGetValue((key, serverId), out var cached)) return cached;
            Dictionary<string, string?>? row = null;
            try
            {
                await using var connection = new NpgsqlConnection(_connectionString);
                await connection.OpenAsync(ct);
                await using var command = new NpgsqlCommand(sql, connection);
                command.Parameters.AddWithValue("s", serverId);
                await using var reader = await command.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct))
                {
                    row = new Dictionary<string, string?>(StringComparer.Ordinal);
                    for (var i = 0; i < reader.FieldCount; i++) row[reader.GetName(i)] = reader.IsDBNull(i) ? null : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture);
                }
            }
            catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
            {
                /* The relation or column is not in this store: no fact, and the report shows the fallback. */
            }

            _rows[(key, serverId)] = row;
            return row;
        }

        private static string QuoteIdentifier(string name) => "\"" + name.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
    }

    /* ═══════════════════════════ the host ═══════════════════════════ */

    /// <summary>
    /// The real <see cref="DarlingMcpHostService"/> over a store, started the way a container starts it (its config from <c>DARLING_CONFIG</c>),
    /// on a free loopback port with tokenless loopback, with a real MCP client over HTTP. A host built this way has no collector state, so
    /// the store-ready filter never waits (<c>McpStoreReadyFilter.StoreReadyFor</c>).
    /// </summary>
    private sealed class RunningHost : IAsyncDisposable
    {
        private readonly DarlingMcpHostService _host;
        private readonly string? _previousConfig;

        private RunningHost(DarlingMcpHostService host, McpClient client, string? previousConfig)
        {
            _host = host;
            Client = client;
            _previousConfig = previousConfig;
        }

        public McpClient Client { get; }

        public static async Task<RunningHost> StartAsync(string connectionString, string folder, CancellationToken ct)
        {
            Directory.CreateDirectory(folder);
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port;
            try { port = ((IPEndPoint)listener.LocalEndpoint).Port; }
            finally { listener.Stop(); }

            var configPath = Path.Combine(folder, "darling.json");
            File.WriteAllText(configPath, JsonSerializer.Serialize(new
            {
                postgres = new { managed = false, connectionString },
                mcp = new { enabled = true, port, allowTokenlessLoopback = true },
            }));
            var previous = Environment.GetEnvironmentVariable("DARLING_CONFIG");
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);

            var log = new CapturingTestLogger();
            var host = new DarlingMcpHostService(
                new ComposeStoreRolesLiveTests.TypedLogger<DarlingMcpHostService>(log), new McpRuntimeState(), new MonitoredServerRegistryState());
            try
            {
                await host.StartAsync(ct);
                await ComposeStoreRolesLiveTests.WaitUntilServingAsync(host, port, log, ct);

                var transport = new HttpClientTransport(new HttpClientTransportOptions { Endpoint = new Uri($"http://127.0.0.1:{port}/"), TransportMode = HttpTransportMode.StreamableHttp });
                var client = await McpClient.CreateAsync(transport, cancellationToken: ct);
                return new RunningHost(host, client, previous);
            }
            catch
            {
                await host.StopAsync(CancellationToken.None);
                host.Dispose();
                Environment.SetEnvironmentVariable("DARLING_CONFIG", previous);
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            await Client.DisposeAsync();
            await _host.StopAsync(CancellationToken.None);
            _host.Dispose();
            Environment.SetEnvironmentVariable("DARLING_CONFIG", _previousConfig);
        }
    }

    /// <summary>Starts the real host over the store and asks it for its tools, with the writes off: the names and each one's parameters.</summary>
    internal static async Task<List<ToolSpec>> ListServedToolsAsync(string connectionString, string folder, CancellationToken ct)
    {
        await using var running = await RunningHost.StartAsync(connectionString, folder, ct);
        var tools = new List<ToolSpec>();
        foreach (var tool in await running.Client.ListToolsAsync(cancellationToken: ct))
            tools.Add(new ToolSpec(tool.Name, ParamsOf(tool.JsonSchema)));
        return tools.OrderBy(t => t.Name, StringComparer.Ordinal).ToList();
    }

    internal static List<Param> ParamsOf(JsonElement schema)
    {
        var result = new List<Param>();
        if (schema.ValueKind != JsonValueKind.Object || !schema.TryGetProperty("properties", out var props) || props.ValueKind != JsonValueKind.Object) return result;
        var required = schema.TryGetProperty("required", out var names) && names.ValueKind == JsonValueKind.Array
            ? names.EnumerateArray().Select(n => n.GetString()!).ToHashSet(StringComparer.Ordinal)
            : [];
        foreach (var prop in props.EnumerateObject())
        {
            var type = "string";
            if (prop.Value.TryGetProperty("type", out var t))
                type = t.ValueKind == JsonValueKind.Array ? t.EnumerateArray().Select(x => x.GetString()).FirstOrDefault(x => x != "null") ?? "string" : t.GetString() ?? "string";
            string? firstEnum = null;
            if (prop.Value.TryGetProperty("enum", out var e) && e.ValueKind == JsonValueKind.Array && e.GetArrayLength() > 0)
                firstEnum = e.EnumerateArray().First().ToString();
            double? maximum = prop.Value.TryGetProperty("maximum", out var m) && m.ValueKind == JsonValueKind.Number ? m.GetDouble() : null;
            result.Add(new Param(prop.Name, type, required.Contains(prop.Name), firstEnum, maximum));
        }

        return result;
    }

    /* ═══════════════════════════ the cold step, the child, the jobs ═══════════════════════════ */

    /// <summary>
    /// Runs the shell command in <c>PM_FIRSTCALL_PG_RESTART</c> and waits until the store accepts connections. Does nothing when it is unset
    /// (the report then says WARM). The command runs in <c>bash</c> (Git Bash on Windows) or <c>sh</c>. A restart that leaves a server running
    /// must not hand it this process's output pipes: on Windows a child inherits every inheritable handle, and a server that holds the pipe of
    /// the process that started this run keeps that run's output from ever ending. Start it through <c>Start-Process</c> in a hidden window
    /// (the way the test rig does).
    /// </summary>
    internal static async Task RunColdStepAsync(string? command, string connectionString, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(command)) return;
        var psi = new ProcessStartInfo
        {
            FileName = OperatingSystem.IsWindows() ? "bash" : "/bin/sh",
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add(command);
        using (var process = Process.Start(psi)!)
        {
            var output = process.StandardOutput.ReadToEndAsync(ct);
            var errors = process.StandardError.ReadToEndAsync(ct);
            await process.WaitForExitAsync(ct);
            if (process.ExitCode != 0) Assert.Fail($"PM_FIRSTCALL_PG_RESTART exited {process.ExitCode}: {Truncate(await output + await errors, 400)}");
        }

        var unpooled = new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false, Timeout = 5 }.ConnectionString;
        var deadline = DateTime.UtcNow.AddMinutes(3);
        while (true)
        {
            try
            {
                await using var connection = new NpgsqlConnection(unpooled);
                await connection.OpenAsync(ct);
                await using var probe = new NpgsqlCommand("SELECT 1", connection);
                await probe.ExecuteScalarAsync(ct);
                return;
            }
            catch (Exception ex) when (ex is NpgsqlException or SocketException or IOException or TimeoutException && DateTime.UtcNow < deadline)
            {
                await Task.Delay(500, ct);
            }
        }
    }

    /// <summary>
    /// One timed call and the statements behind it (#11777). A cold run restarts the store first, and the restart empties the counters
    /// (<see cref="DarlingFirstCallStatementCapture.PrepareAsync"/> turned the save off). A warm run empties them with a reset BEFORE the call.
    /// Nothing of the capture runs between the cold step and the call, and the read runs here in the parent after the child has exited (or was
    /// stopped at its time limit), so it is outside the child's stopwatch and sees none of the next call's statements: the next call starts with
    /// its own restart or reset. A call that timed out is read too. <paramref name="runChild"/> is the child run, MCP tool or Web page.
    /// </summary>
    internal static async Task<Row> RunCapturedCallAsync(
        string? restart, string store, DarlingFirstCallStatementCapture.Readiness prepared, Func<Task<Row>> runChild, CancellationToken ct)
    {
        var reason = prepared.Reason;
        if (!string.IsNullOrWhiteSpace(restart))
            await RunColdStepAsync(restart, store, ct);
        else if (prepared.Ready && await DarlingFirstCallStatementCapture.ResetAsync(store, ct) is { Ready: false } notReset)
            reason = notReset.Reason;

        var row = await runChild();
        var statements = prepared.Ready && reason is null
            ? await DarlingFirstCallStatementCapture.ReadAsync(store, DarlingFirstCallStatementCapture.DefaultTop, ct)
            : DarlingFirstCallStatementCapture.Capture.NotCaptured(reason ?? "not ready");
        return row with { Statements = statements };
    }

    /// <summary><paramref name="childMethod"/> and <paramref name="extraEnv"/> let the Web page reads (#11715 phase 3) start their own child body in this same executable.</summary>
    internal static async Task<Row> RunChildAsync(
        string tool, string label, Dictionary<string, JsonNode?> args, List<string> fallbacks, string store, string root, CancellationToken ct,
        string? childMethod = null, IReadOnlyDictionary<string, string>? extraEnv = null)
    {
        var key = string.Concat(label.Replace(' ', '_').Replace("(", "").Replace(")", "").Select(c => Array.IndexOf(Path.GetInvalidFileNameChars(), c) >= 0 ? '_' : c));
        var factsFile = Path.Combine(root, "facts-" + key + ".json");
        var resultFile = Path.Combine(root, "result-" + key + ".json");
        var configDir = Path.Combine(root, "config-" + key);
        File.WriteAllText(factsFile, JsonSerializer.Serialize(new { tool, label, args, fallbacks }, JsonOptions));

        var host = Environment.ProcessPath!;
        var psi = new ProcessStartInfo { FileName = host, RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false, CreateNoWindow = true };
        if (string.Equals(Path.GetFileNameWithoutExtension(host), "dotnet", StringComparison.OrdinalIgnoreCase))
            psi.ArgumentList.Add(typeof(DarlingFirstCallBudgetHarness).Assembly.Location);
        psi.ArgumentList.Add("-method");
        psi.ArgumentList.Add(childMethod ?? "*" + nameof(DarlingFirstCallBudgetHarness) + "." + ChildBodyName);
        psi.Environment["PM_TIMING_HARNESS"] = "1";
        psi.Environment[ToolEnv] = tool;
        psi.Environment[StoreEnv] = store;
        psi.Environment[FactsEnv] = factsFile;
        psi.Environment[ConfigEnv] = configDir;
        psi.Environment[ResultEnv] = resultFile;
        if (extraEnv is not null)
            foreach (var (name, value) in extraEnv) psi.Environment[name] = value;

        using var child = Process.Start(psi)!;
        var stdout = child.StandardOutput.ReadToEndAsync(CancellationToken.None);
        var stderr = child.StandardError.ReadToEndAsync(CancellationToken.None);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(ChildLimit);
        try
        {
            await child.WaitForExitAsync(limit.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            child.Kill(true);
            return new Row(tool, label, ChildLimit.TotalMilliseconds, "timeout", 0, $"the call did not answer in {ChildLimit.TotalMinutes:0} minutes and the child was stopped", null, false);
        }

        var output = await stdout + await stderr;
        if (!File.Exists(resultFile))
        {
            var tail = string.Join(" | ", output.Split('\n').Select(l => l.Trim()).Where(l => l.Length > 0).TakeLast(6));
            return new Row(tool, label, 0, "crashed", 0, $"no result file, exit {child.ExitCode}: {Truncate(tail, 400)}", null, false);
        }

        return JsonSerializer.Deserialize<Row>(await File.ReadAllTextAsync(resultFile, ct), JsonOptions)!;
    }

    /// <summary>
    /// The TimescaleDB jobs that ran while the call was in flight (#11715): a restart wakes the policy jobs, so a miss with a job in its note
    /// may be that job's I/O and not the read. A store without the extension has none.
    /// </summary>
    internal static async Task<List<string>?> JobsDuringAsync(string store, Row row, CancellationToken ct)
    {
        if (row.StartedUtc is not { } started || row.EndedUtc is not { } ended) return null;
        try
        {
            await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(store) { Pooling = false }.ConnectionString);
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand(
                "SELECT j.proc_name || COALESCE(' on ' || j.hypertable_name, '') FROM timescaledb_information.job_stats s JOIN timescaledb_information.jobs j ON j.job_id = s.job_id "
                + "WHERE s.last_run_started_at <= @e AND (s.last_run_started_at >= @s OR s.last_successful_finish >= @s) ORDER BY 1", connection);
            command.Parameters.AddWithValue("s", DateTime.SpecifyKind(started, DateTimeKind.Utc));
            command.Parameters.AddWithValue("e", DateTime.SpecifyKind(ended, DateTimeKind.Utc));
            var jobs = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) jobs.Add(reader.GetString(0));
            return jobs.Count == 0 ? null : jobs;
        }
        catch (PostgresException)
        {
            return null;
        }
    }

    /// <summary>
    /// What autovacuum did across the pass and what it had left to do at its end (#11715): the tables it vacuumed or analyzed since the pass began, and the tables
    /// with changes the statistics have not seen. The seed ends in VACUUM (ANALYZE), so a change after it comes from the top-ups between calls.
    /// </summary>
    internal static async Task<string?> StatisticsLineAsync(string store, DateTime sinceUtc, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(store) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            @"SELECT count(*) FILTER (WHERE last_autovacuum >= @s), count(*) FILTER (WHERE last_autoanalyze >= @s),
                     count(*) FILTER (WHERE n_mod_since_analyze > 0), count(*) FILTER (WHERE n_ins_since_vacuum > 0),
                     coalesce(max(n_mod_since_analyze), 0), coalesce(max(n_ins_since_vacuum), 0)
              FROM pg_stat_user_tables", connection);
        command.Parameters.AddWithValue("s", DateTime.SpecifyKind(sinceUtc, DateTimeKind.Utc));
        await using var reader = await command.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;
        return string.Create(CultureInfo.InvariantCulture,
            $"Autovacuum since the pass began: {reader.GetInt64(0)} tables vacuumed, {reader.GetInt64(1)} analyzed. At the end {reader.GetInt64(2)} tables hold rows changed since their last analyze (most: {reader.GetInt64(4)}) and {reader.GetInt64(3)} hold rows inserted since their last vacuum (most: {reader.GetInt64(5)}).");
    }

    /// <summary>A timed row with the background work that overlapped its call (#11715): the TimescaleDB jobs and the autovacuum or autoanalyze runs that finished in it.</summary>
    internal static async Task<Row> WithBackgroundWorkAsync(string store, Row row, CancellationToken ct) =>
        row with { Jobs = await JobsDuringAsync(store, row, ct), Autovacuum = await AutovacuumDuringAsync(store, row, ct) };

    /// <summary>
    /// The tables autovacuum or autoanalyze finished on while the call was in flight (#11715): a restart wakes the autovacuum launcher, and a top-up
    /// leaves a table with rows the statistics have not seen. A run that began before the call and ended inside it counts, one that is still running does not.
    /// </summary>
    internal static async Task<List<string>?> AutovacuumDuringAsync(string store, Row row, CancellationToken ct)
    {
        if (row.StartedUtc is not { } started || row.EndedUtc is not { } ended) return null;
        await using var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(store) { Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            "SELECT schemaname || '.' || relname || CASE WHEN last_autoanalyze BETWEEN @s AND @e THEN ' (analyze)' ELSE ' (vacuum)' END FROM pg_stat_user_tables "
            + "WHERE last_autovacuum BETWEEN @s AND @e OR last_autoanalyze BETWEEN @s AND @e ORDER BY 1", connection);
        command.Parameters.AddWithValue("s", DateTime.SpecifyKind(started, DateTimeKind.Utc));
        command.Parameters.AddWithValue("e", DateTime.SpecifyKind(ended, DateTimeKind.Utc));
        var tables = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) tables.Add(reader.GetString(0));
        return tables.Count == 0 ? null : tables;
    }

    /// <summary>The body each child process runs. A normal run skips it: nothing sets <see cref="ToolEnv"/>.</summary>
    [Fact]
    public async Task FirstCallChildBody()
    {
        var tool = Environment.GetEnvironmentVariable(ToolEnv);
        Assert.SkipWhen(string.IsNullOrEmpty(tool), "runs only as the child of the #11715 Darling first-call pass");
        var resultFile = Environment.GetEnvironmentVariable(ResultEnv)!;
        var ct = TestContext.Current.CancellationToken;

        Row row;
        try
        {
            row = await TimeOneCallAsync(tool!, ct);
        }
        catch (Exception ex)
        {
            row = new Row(tool!, tool!, 0, "crashed", 0, Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400), null, false);
        }

        await File.WriteAllTextAsync(resultFile, JsonSerializer.Serialize(row, JsonOptions), ct);
    }

    private static async Task<Row> TimeOneCallAsync(string tool, CancellationToken ct)
    {
        var store = Environment.GetEnvironmentVariable(StoreEnv)!;
        var configDir = Environment.GetEnvironmentVariable(ConfigEnv)!;
        using var facts = JsonDocument.Parse(await File.ReadAllTextAsync(Environment.GetEnvironmentVariable(FactsEnv)!, ct));
        var label = facts.RootElement.GetProperty("label").GetString()!;
        var fallbacks = facts.RootElement.GetProperty("fallbacks").EnumerateArray().Select(f => f.GetString()!).ToList();
        var args = facts.RootElement.GetProperty("args").EnumerateObject().ToDictionary(p => p.Name, p => (object?)p.Value.Clone(), StringComparer.Ordinal);

        await using var running = await RunningHost.StartAsync(store, configDir, ct);
        /* initialize ran in CreateAsync, and tools/list is the client's own check that the tool is served. */
        _ = (await running.Client.ListToolsAsync(cancellationToken: ct)).FirstOrDefault(t => t.Name == tool)
            ?? throw new InvalidOperationException($"{tool} is not served by the host");

        var startedUtc = DateTime.UtcNow;
        var watch = Stopwatch.StartNew();
        CallToolResult? result = null;
        string? error = null;
        try
        {
            result = await running.Client.CallToolAsync(tool, args, cancellationToken: ct);
        }
        catch (Exception ex)
        {
            error = Truncate(ex.GetType().Name + ": " + ex.Message.Split('\n')[0], 400);
        }

        watch.Stop();
        var endedUtc = DateTime.UtcNow;
        if (result is null) return new Row(tool, label, watch.Elapsed.TotalMilliseconds, "exception", 0, error, null, false, fallbacks, startedUtc, endedUtc);

        var text = string.Concat(result.Content.OfType<TextContentBlock>().Select(b => b.Text));
        var shape = Analyze(text, result.IsError == true);
        return new Row(tool, label, watch.Elapsed.TotalMilliseconds, shape.Status, Encoding.UTF8.GetByteCount(text), null, shape.Message is null ? null : Truncate(shape.Message, 160),
            shape.ArraysEmpty, fallbacks, startedUtc, endedUtc);
    }

    /* ═══════════════════════════ tests of the pass itself ═══════════════════════════ */

    [Theory]
    [InlineData("{\"status\":\"data\",\"rows\":[{\"a\":1}]}", "data", false)]
    [InlineData("{\"rows\":[{\"a\":1}],\"notes\":[]}", "data", false)]
    [InlineData("{\"rows\":[],\"notes\":[]}", "data", true)]
    [InlineData("{\"status\":\"empty\",\"message\":\"nothing there\"}", "empty", false)]
    [InlineData("{\"status\":\"not_collected\",\"message\":\"no collector\",\"rows\":[]}", "not_collected", true)]
    [InlineData("[]", "data", true)]
    [InlineData("plain words", "text", false)]
    public void AnAnswer_IsReadForItsStatusAndForArraysThatAreAllEmpty(string answer, string status, bool arraysEmpty)
    {
        var shape = Analyze(answer, isError: false);
        Assert.Equal(status, shape.Status);
        Assert.Equal(arraysEmpty, shape.ArraysEmpty);
    }

    [Fact]
    public void ARowIsHollowForItsStatusItsEmptyArraysOrItsFallback_AndAFailedCallIsAMissNotHollow()
    {
        Row Make(string status, bool empty = false, List<string>? fallbacks = null, string? error = null, double ms = 100) =>
            new("get_x", "get_x", ms, status, 10, error, null, empty, fallbacks);

        Assert.Null(HollowReason(Make("data")));
        Assert.Equal("status empty", HollowReason(Make("empty")));
        Assert.Equal("every top-level array is empty", HollowReason(Make("data", empty: true)));
        Assert.Equal("recipe fallback for query_hash", HollowReason(Make("data", fallbacks: ["query_hash"])));
        Assert.Equal("status precondition; every top-level array is empty", HollowReason(Make("precondition", empty: true)));
        Assert.Null(HollowReason(Make("exception", error: "TimeoutException")));

        /* #11715: a tool that answers with its own status word has content, and only the no-data words are hollow. */
        foreach (var own in new[] { "findings", "text", "ok", "deadlocks", "blocking_sampled", "session_states", "table_bloat", "index_usage", "wait_trend" })
            Assert.Null(HollowReason(Make(own)));
        Assert.Equal("every top-level array is empty", HollowReason(Make("deadlocks", empty: true)));
        foreach (var noData in new[] { "empty", "unavailable", "not_collected", "precondition", "invalid", "error", "not_found" })
            Assert.Equal("status " + noData, HollowReason(Make(noData)));
        Assert.True(IsMiss(Make("exception", error: "TimeoutException")));
        Assert.True(IsMiss(Make("data", ms: 2001)));
        Assert.False(IsMiss(Make("data", ms: 2000)));
    }

    [Fact]
    public void TheReport_NamesMissesHollowAnswersTheSevenDayRowsAndWhetherTheStoreWasCold()
    {
        var rows = new List<Row>
        {
            new("get_a", "get_a", 2500, "data", 100, null, null, false, Jobs: ["policy_refresh_continuous_aggregate on hourly"]),
            new("get_a", "get_a (7d)", 900, "data", 100, null, "hours_back capped at the schema maximum 24", false),
            new("get_b", "get_b", 50, "empty", 20, null, "nothing", false),
            new("get_c", "get_c", 60, "data", 5, null, null, true),
            new("get_e", "get_e", 70, "findings", 300, null, null, false),
        };
        var (cold, coldJson) = BuildReport(rows, ["get_d: custom_name"], ["get_gone"], cold: true, 0.01, "owner", ["get_f", "get_g"]);
        var (warm, _) = BuildReport(rows, [], [], cold: false, 0.01, "owner");

        Assert.Contains("COLD:", cold, StringComparison.Ordinal);
        Assert.Contains("WARM:", warm, StringComparison.Ordinal);
        Assert.Contains("| get_a | 2500 | MISS |", cold, StringComparison.Ordinal);
        Assert.Contains("| get_a (7d) | 900 | ok |", cold, StringComparison.Ordinal);
        Assert.Contains("TimescaleDB job ran during the call: policy_refresh_continuous_aggregate on hourly", cold, StringComparison.Ordinal);
        Assert.Contains("| get_d: custom_name | | NO RECIPE |", cold, StringComparison.Ordinal);
        Assert.Contains("Named slow tools that are not served: get_gone", cold, StringComparison.Ordinal);
        Assert.Contains("No 7-day form (the tool refuses the 7-day window, so it has one row): get_f, get_g", cold, StringComparison.Ordinal);
        Assert.DoesNotContain("No 7-day form", warm, StringComparison.Ordinal);
        Assert.Contains("Hollow, a gap in the seed: get_c, get_b", cold, StringComparison.Ordinal);
        Assert.DoesNotContain("get_e, ", cold.Split('\n').First(l => l.StartsWith("Hollow, a gap", StringComparison.Ordinal)), StringComparison.Ordinal);

        using var doc = JsonDocument.Parse(coldJson);
        Assert.Equal(5, doc.RootElement.GetProperty("runs").GetInt32());
        Assert.Equal(1, doc.RootElement.GetProperty("misses").GetInt32());
        Assert.Equal(2, doc.RootElement.GetProperty("hollow").GetInt32());
        Assert.False(doc.RootElement.GetProperty("warm").GetBoolean());
    }

    /// <summary>#11777: the JSON carries the statements of every row and of each re-time, and the Markdown prints them only for a row that missed.</summary>
    [Fact]
    public void TheReport_CarriesTheStatementsOfEveryRowInJson_AndPrintsThemOnlyForAMiss()
    {
        static DarlingFirstCallStatementCapture.Capture Seen(string query) => new(true, null,
            new DarlingFirstCallStatementCapture.Totals(1, 2, 0.5, 3.5, 4, 5),
            [new DarlingFirstCallStatementCapture.StatementRow(7, 2, 0.5, 3.5, 9, 4, 5, query)]);

        var slow = new Row("get_slow", "get_slow", 2500, "data", 10, null, null, false, Statements: Seen("SELECT slow_first"),
            Retry: new Row("get_slow", "get_slow", 2600, "data", 10, null, null, false, Statements: Seen("SELECT slow_retry")));
        var spiked = new Row("get_spiked", "get_spiked", 2500, "data", 10, null, null, false, Statements: Seen("SELECT spiked_first"),
            Retry: new Row("get_spiked", "get_spiked", 100, "data", 10, null, null, false, Statements: Seen("SELECT spiked_retry")));
        var fast = new Row("get_fast", "get_fast", 50, "data", 10, null, null, false, Statements: Seen("SELECT fast_one"));
        var (markdown, json) = BuildReport([slow, spiked, fast], [], [], cold: true, 0.01, "owner");

        Assert.Contains("SELECT slow_first", markdown, StringComparison.Ordinal);
        Assert.Contains("SELECT slow_retry", markdown, StringComparison.Ordinal);
        Assert.DoesNotContain("SELECT spiked_first", markdown, StringComparison.Ordinal);
        Assert.DoesNotContain("SELECT fast_one", markdown, StringComparison.Ordinal);

        using var doc = JsonDocument.Parse(json);
        var byLabel = doc.RootElement.GetProperty("rows").EnumerateArray().ToDictionary(r => r.GetProperty("Label").GetString()!);
        Assert.Equal("SELECT fast_one", byLabel["get_fast"].GetProperty("statements").GetProperty("top")[0].GetProperty("query").GetString());
        Assert.Equal(JsonValueKind.Null, byLabel["get_fast"].GetProperty("retry_statements").ValueKind);
        Assert.Equal("SELECT spiked_retry", byLabel["get_spiked"].GetProperty("retry_statements").GetProperty("top")[0].GetProperty("query").GetString());
        Assert.True(byLabel["get_slow"].GetProperty("statements").GetProperty("captured").GetBoolean());
    }

    /// <summary>#11715: one row can spike on a shared runner, so a miss must be over the bar on its first call and on its one re-time. Rows under the bar are never re-timed.</summary>
    [Fact]
    public async Task ARowThatMissedOnceAndPassedItsRetime_IsNotAMiss_AndARowThatMissedTwiceIs()
    {
        var rows = new List<Row>
        {
            new("get_spike", "get_spike", 3600, "data", 100, null, null, false),
            new("get_slow", "get_slow", 2900, "data", 100, null, null, false),
            new("get_fast", "get_fast", 40, "data", 100, null, null, false),
            new("get_crash", "get_crash", 2100, "data", 100, null, null, false),
        };
        var asked = new List<string>();
        var retimed = await RetimeMissesAsync(rows, r =>
        {
            asked.Add(r.Label);
            return Task.FromResult(r.Label switch
            {
                "get_spike" => r with { Ms = 480 },
                "get_slow" => r with { Ms = 2700 },
                _ => r with { Ms = 0, Status = "crashed", Error = "no result file" },
            });
        });

        Assert.Equal(["get_spike", "get_slow", "get_crash"], asked);
        Assert.Equal(new[] { false, true, false, true }, retimed.Select(IsMiss).ToArray());
        Assert.Null(retimed.Single(r => r.Label == "get_fast").Retry);
        Assert.Equal(3600, retimed.Single(r => r.Label == "get_spike").Ms);

        var (markdown, json) = BuildReport(retimed, [], [], cold: true, 0.01, "owner");
        Assert.Contains("| get_spike | 3600 | ok |", markdown, StringComparison.Ordinal);
        Assert.Contains("| get_slow | 2900 | MISS |", markdown, StringComparison.Ordinal);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(2, doc.RootElement.GetProperty("misses").GetInt32());
        var spike = doc.RootElement.GetProperty("rows").EnumerateArray().Single(r => r.GetProperty("Label").GetString() == "get_spike");
        Assert.False(spike.GetProperty("miss").GetBoolean());
        Assert.Equal(3600, spike.GetProperty("ms").GetDouble());
        Assert.Equal(480, spike.GetProperty("retry_ms").GetDouble());
        Assert.Equal(JsonValueKind.Null, doc.RootElement.GetProperty("rows").EnumerateArray().Single(r => r.GetProperty("Label").GetString() == "get_fast").GetProperty("retry_ms").ValueKind);
    }

    [Fact]
    public void ASevenDayRunTheToolRefusesForItsWindow_HasNoSevenDayForm_AndAnyOtherInvalidIsStillAHollowRow()
    {
        var finops = new ToolSpec("get_finops", [new Param("view", "string", true, null, null), new Param("hours_back", "integer", false, null, null)]);
        var compare = new ToolSpec("compare_analysis", [new Param("hours_back", "integer", false, null, null), new Param("days", "integer", false, null, null)]);
        Row Make(string status, string? note) => new("t", "t (7d)", 100, status, 20, null, note, false);

        Assert.True(RefusesSevenDay(Make("invalid", "Invalid hours_back value '168': view utilization reads a fixed 24-hour window. Omit it or pass 24."), finops));
        Assert.True(RefusesSevenDay(Make("invalid", "hours_back 168 leaves no room for a baseline window."), compare));
        /* An invalid that names another parameter is a bad recipe, and an answer with a status that is not invalid is no refusal. */
        Assert.False(RefusesSevenDay(Make("invalid", "database_name is required: the window read is per database."), finops));
        Assert.False(RefusesSevenDay(Make("invalid", "days_back is not a window parameter here"), compare));
        Assert.False(RefusesSevenDay(Make("empty", "hours_back has nothing"), finops));
        Assert.False(RefusesSevenDay(Make("invalid", null), finops));
        /* A tool without the named parameter has no window to refuse. */
        Assert.False(RefusesSevenDay(Make("invalid", "hours_back is refused"), new ToolSpec("t", [new Param("limit", "integer", false, null, null)])));
    }

    [Fact]
    public async Task TheRuleTheTagRuleAndTheTableRecipes_AreWellFormedInputsTheToolsAccept()
    {
        var (rule, error) = CustomAlertRuleDefinition.TryParse(RuleDefinitionJson);
        Assert.Null(error);
        Assert.NotNull(rule);

        /* None of these three reads a fact, so the facts object never connects. */
        var facts = new StoreFacts("Host=unused");
        var server = new DarlingSeededServer(1, "seeded-busy", DarlingSeededServerKind.Busy, 1.0);
        foreach (var name in new[] { "test_custom_alert_rule", "backtest_custom_alert_rule", "test_query_tag_rule", "measure_store_table" })
        {
            var args = new Dictionary<string, JsonNode?>();
            var fallbacks = new List<string>();
            await ToolSpecificArgumentsAsync(new ToolSpec(name, []), server, facts, args, fallbacks, TestContext.Current.CancellationToken);
            Assert.NotEmpty(args);
            Assert.Empty(fallbacks);
        }
    }

    [Fact]
    public void ASevenDayRun_CapsHoursBackAndDaysAtTheSchemaMaximumAndSetsAStartEndPair()
    {
        var tool = new ToolSpec("get_t", [
            new Param("hours_back", "integer", false, null, 72), new Param("days", "integer", false, null, null),
            new Param("start_utc", "string", false, null, null), new Param("end_utc", "string", false, null, null)]);
        var args = new Dictionary<string, JsonNode?>();
        var end = new DateTime(2026, 5, 10, 12, 0, 0, DateTimeKind.Utc);
        var note = SevenDayWindow(tool, args, end);

        Assert.Equal(72L, args["hours_back"]!.GetValue<long>());
        Assert.Equal(7L, args["days"]!.GetValue<long>());
        Assert.Equal("2026-05-03T12:00:00Z", args["start_utc"]!.GetValue<string>());
        Assert.Equal("2026-05-10T12:00:00Z", args["end_utc"]!.GetValue<string>());
        Assert.Equal("hours_back capped at the schema maximum 72", note);
        Assert.True(TakesWindow(tool));
        Assert.False(TakesWindow(new ToolSpec("get_u", [new Param("limit", "integer", false, null, null)])));
        Assert.Equal(DarlingSeededServerKind.PostgreSql, ServerKindFor("get_pg_wait_sampling"));
        Assert.Equal(DarlingSeededServerKind.Blocking, ServerKindFor("get_deadlocks"));
        Assert.Equal(DarlingSeededServerKind.Busy, ServerKindFor("get_top_queries"));
    }

    /// <summary>
    /// A host is up when it has bound the port itself, not when something accepts a connection there (#12070). The harness picks a free port
    /// by binding port 0 and releasing it, so another test process can take that port in the gap, and a connect probe then called the host
    /// up while a foreign listener held the port. This holds a listener on a port and asks about a host that never started: it is not serving.
    /// </summary>
    [Fact]
    public async Task AForeignListenerOnThePort_IsNotTheHostServing()
    {
        var ct = TestContext.Current.CancellationToken;
        var foreign = new TcpListener(IPAddress.Loopback, 0);
        foreign.Start();
        try
        {
            var port = ((IPEndPoint)foreign.LocalEndpoint).Port;
            var log = new CapturingTestLogger();
            using var host = new DarlingMcpHostService(
                new ComposeStoreRolesLiveTests.TypedLogger<DarlingMcpHostService>(log), new McpRuntimeState(), new MonitoredServerRegistryState());

            using (var probe = new TcpClient())
            {
                await probe.ConnectAsync("127.0.0.1", port, ct);
                Assert.True(probe.Connected, "the foreign listener accepts a connection, as the old readiness probe saw");
            }

            Assert.False(ComposeStoreRolesLiveTests.IsServingOn(host, port));
        }
        finally
        {
            foreign.Stop();
        }
    }

    /// <summary>
    /// Every required parameter of every served read tool gets a value (#11715): the real host lists its tools over a migrated store and each
    /// required parameter is resolved by the same recipes the pass uses, so a tool added with a parameter name no recipe covers fails here,
    /// not at the end of a half-hour seed. A column of that name in the store, or an enum, or an explicit value, is a recipe.
    /// </summary>
    [Fact]
    public async Task EveryRequiredParameterOfEveryServedReadTool_HasARecipe()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(cs), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live first-call recipe check.");
        var ct = TestContext.Current.CancellationToken;
        /* #1776 own-store: the class mints its own database, so it shares no rows with another class; the dispose drops it. */
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var root = Directory.CreateTempSubdirectory("darling-firstcall-recipes-");
        try
        {
            var tools = await ListServedToolsAsync(scratch.ConnectionString, root.FullName, ct);
            Assert.True(tools.Count > 150, $"only {tools.Count} tools are served with the writes off");

            var facts = new StoreFacts(scratch.ConnectionString);
            await facts.LoadAsync(ct);
            var server = new DarlingSeededServer(1, "seeded-busy", DarlingSeededServerKind.Busy, 1.0);
            var end = DateTime.UtcNow;
            var missing = new List<string>();
            foreach (var tool in tools)
            {
                var resolved = await ResolveArgumentsAsync(tool, server, end, facts, ct);
                missing.AddRange(resolved.Missing.Select(m => $"{tool.Name}: {m}"));
            }

            Assert.True(missing.Count == 0, "required parameters with no recipe:" + Environment.NewLine + string.Join(Environment.NewLine, missing));

            var slow = SlowTools.Where(n => tools.Any(t => t.Name == n)).ToList();
            Assert.True(slow.Count >= 10, "fewer than 10 of the 18 named slow tools are served: " + string.Join(", ", slow));
        }
        finally
        {
            try { root.Delete(recursive: true); }
            catch (IOException) { /* best-effort */ }
            catch (UnauthorizedAccessException) { /* best-effort */ }
        }
    }
}
