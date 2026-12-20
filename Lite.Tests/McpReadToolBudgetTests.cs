/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using ModelContextProtocol.Server;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4198 part 2, Lite's twin of Darling's <c>Darling.Tests.McpReadToolBudgetLiveTests</c>. Enumerates every
/// <c>[McpServerTool]</c> method on every <c>[McpServerToolType]</c> class in the Lite service assembly BY
/// REFLECTION (<see cref="AllToolMethods"/>) so a brand-new tool inherits this test with no line changing here,
/// excludes the same surface #4198 excluded on Darling (write tools, <c>analyze_*</c>, <c>compare_*</c>,
/// <c>audit_config</c> -- see <see cref="IsExcluded"/> and <see cref="WriteToolRoster"/>), binds each remaining
/// tool's parameters generically (<see cref="BindArgs"/>: its DI services, <c>server_name</c> at the seeded
/// server, everything else at its declared default) and asserts the UTF-8 reply is under
/// <see cref="McpResponseBudget.DefaultBytes"/> -- unless the tool is named in <see cref="ExemptOffenders"/>,
/// today's #4198 backlog. A fix lands by deleting its row: an exempt tool that now fits fails this test until
/// its row is gone, and a tool that is NOT exempt and goes over fails it too.
///
/// <para><b>Why a roster, not a heuristic, for write tools.</b> Lite serves 90 MCP tools and none of their
/// names is add_servers/create_*/update_*/delete_*/remove_server/set_*_enabled -- Lite has no server-onboarding,
/// custom-view, custom-alert-rule or notification-route MCP surface at all. Checked against every tool name in
/// the assembly (not just a grep for a mutating verb): the only tool outside <c>get_*</c>/<c>list_servers</c>/
/// <c>analyze_*</c>/<c>compare_*</c>/<c>audit_config</c> is <c>mute_analysis_finding</c> and its undo
/// <c>unmute_analysis_finding</c>, so those two are the whole write surface. <see cref="WriteToolRoster"/> stays an exact, hand-maintained list regardless, so a new write
/// tool has to be added to it on purpose, or this test will actually invoke it.</para>
///
/// <para><b>The fixture</b> is DuckDB only -- no live rig, no Postgres, no fleet simulation (Lite has no
/// <c>get_fleet_overview</c>). One busy server carries query-store regressions with ~4 KB of text each
/// (baseline interval past the default 24h recent window, then a stepped-up regressed interval -- the #4198
/// field offender and Darling's #1 measured tool, same shape <c>QueryStoreRegressionsBudgetTests</c> already
/// proves against this schema), 30 multi-process deadlock graphs, 30 blocked-process reports with report XML,
/// 10 DMV-sourced blocking snapshots, every SQL Server collector's worth of collection-log history with mixed
/// SUCCESS/ERROR rows so nothing compacts away, plan-correction recommendations across several databases,
/// a page of long query completions, and one daily snapshot of 120 tables' index and object stats (#8655: more
/// tables than <c>get_table_index_sizes</c>' 100-table page holds, each row carrying the growth note a single
/// snapshot gives it) -- the same eight tables Darling's twin seeds, using the exact column
/// lists <c>McpPageContractTests</c>, <c>QueryStoreRegressionsBudgetTests</c> and <c>QueryStoreTopBudgetTests</c>
/// already prove against Lite's DuckDB schema (generated from the same engine-neutral collector catalog
/// Darling's Postgres schema is, per <c>DuckDbSchemaGenerator</c>'s own remarks).</para>
///
/// <para><b>Known gaps.</b> A tool whose required parameter has no default and is not one of the DI services
/// below gets a placeholder (0/false/null) instead -- it likely answers empty/not-found and passes trivially,
/// because this fixture does not seed its backing rows/state. DMV query stats (<c>get_query_heatmap</c>/
/// <c>get_top_queries_by_cpu</c>/<c>get_top_procedures_by_cpu</c>, backed by <c>query_stats</c>), analysis
/// findings (<c>get_analysis_findings</c>), and every single-row drill-down (<c>get_plan_xml</c>, ...) are in
/// this bucket, matching Darling's twin's own gaps for the same tables; each run's GAPS output (and the PR
/// body) names exactly which.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class McpReadToolBudgetTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    internal const string ServerName = "mcp-read-tool-budget-4198";

    private const int DbCount = 4;
    private const int QueriesPerDb = 10;
    private const int DeadlockRows = 30;
    private const int BlockedRows = 30;
    private const int DmvBlockingRows = 10;
    private const int CollectionLogSamplesPerCollector = 10;
    private const int PlanCorrectionRows = 30;
    private const int LongQueryRows = 20;
    private const int TableRows = 120;

    /// <summary>#12167: how many collectors write a did-not-look note today (the AWS API collectors on a host that is not an RDS endpoint).</summary>
    private const int DidNotLookCollectors = 7;

    /// <summary>#12167: how many of those also hold an older failed run and an older denied run, the shape of Darling's pg_log_events (throws on a missing log-hash key before it checks the host), pg_deadlocks and pg_plan_capture (run their file-read route on any connect where the Aurora probe fails, so they can also be denied before the grant is made). Lite has no such collector: its three rows are SQL Server collectors that stand in for that shape.</summary>
    private const int DidNotLookCollectorsWithAFailedRun = 3;

    /// <summary>The text of the older failed run on a mixed row.</summary>
    private const string FailedRunText = "Login failed for user 'darling_monitor'.";

    /// <summary>The text of the older denied run on a mixed row: a SQL Server permission sentence, because the three mixed rows are SQL Server collectors here. The failed run is newer, so this text stays out of the reply.</summary>
    private const string DeniedRunText = "VIEW SERVER STATE permission was denied";

    /// <summary>A did-not-look note about as long as the longest one a collector writes, built from the shared words so the gate that reads it matches.</summary>
    private static readonly string DidNotLookNote =
        "this target is not the kind of host this collector reads from, so no request was made to its source and no capture was attempted - "
        + CollectorHealthClassifier.DidNotLookNoteWords;

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    private long _nextId = -1;
    private DuckDBConnection? _seedConn;

    public McpReadToolBudgetTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-mcpbudget-" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

        _dataService = new LocalDataService(_duckDb);
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { if (Directory.Exists(_configDir)) Directory.Delete(_configDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    /// <summary>
    /// The write surface #4198 excludes from its measurement, same reasoning as Darling's twin: invoking a
    /// write tool during a "measure every read tool" pass would mutate the fixture instead of just reading it.
    /// See the class remarks for how this was confirmed to be the whole write surface.
    /// </summary>
    private static readonly HashSet<string> WriteToolRoster = new(StringComparer.Ordinal)
    {
        "mute_analysis_finding",
        "unmute_analysis_finding",
    };

    /// <summary>
    /// #4198's per-tool backlog, measured on THIS fixture: name -&gt; bytes at the time the row was added. A
    /// row is removed by whichever lane fixes that tool's defaults; the test fails if a listed tool now fits
    /// (a stale exemption hiding a real fix) as loudly as it fails for a new, un-exempted offender.
    ///
    /// <para>Empty since get_collection_health's per-field cut (the last #4198 row on this list, like Darling's
    /// twin): its old ~30-field fallback shape used to keep every field on every row this fixture's mixed
    /// SUCCESS/ERROR collectors could not compact away, and now the rows that need a look carry the leaner
    /// partial_detail shape instead.</para>
    /// </summary>
    private static readonly Dictionary<string, int> ExemptOffenders = new(StringComparer.Ordinal)
    {
    };

    [Fact]
    public async Task EveryReadToolAnswersUnderTheDefaultBudget_UnlessListedAsA4198Offender()
    {
        await SeedAsync();

        var analysisService = new AnalysisService(_duckDb) { MinimumDataHours = 0 };
        var catalog = new McpToolGuideCatalog();

        var measured = new List<(string Name, int Bytes)>();
        var gaps = new List<string>();

        foreach (var (name, method) in ReadToolMethods())
        {
            var args = BindArgs(method, _dataService, _serverManager, analysisService, catalog, gaps, name);
            string json;
            try
            {
                json = await InvokeAsync(method, args);
            }
            catch (Exception ex)
            {
                var inner = (ex as TargetInvocationException)?.InnerException ?? ex;
                gaps.Add($"{name}: threw {inner.GetType().Name}: {inner.Message.Split('\n')[0]}");
                continue;
            }

            measured.Add((name, Encoding.UTF8.GetByteCount(json)));
        }

        var report = string.Join(Environment.NewLine, measured.OrderByDescending(m => m.Bytes).Select(m =>
            $"{m.Name}: {m.Bytes:N0} B{(ExemptOffenders.ContainsKey(m.Name) ? " (exempt, #4198 per-tool lane)" : m.Bytes > McpResponseBudget.DefaultBytes ? " OVER" : "")}"));
        TestContext.Current.TestOutputHelper?.WriteLine(report);
        if (gaps.Count > 0)
            TestContext.Current.TestOutputHelper?.WriteLine("GAPS (no usable default; passes trivially):" + Environment.NewLine + string.Join(Environment.NewLine, gaps));

        var overBudget = measured
            .Where(m => m.Bytes > McpResponseBudget.DefaultBytes && !ExemptOffenders.ContainsKey(m.Name))
            .Select(m => $"{m.Name}: {m.Bytes:N0} B")
            .ToArray();
        var staleExemptions = ExemptOffenders.Keys
            .Where(name => measured.Any(m => m.Name == name && m.Bytes <= McpResponseBudget.DefaultBytes))
            .ToArray();
        var missingExemptTools = ExemptOffenders.Keys.Where(name => measured.All(m => m.Name != name)).ToArray();

        /* 90 tools total, minus the two mute tools, five analyze_*, compare_analysis and audit_config = 81
           read tools attempted; a tool with no usable default throws and lands in gaps, not measured, so the
           floor is set under 81 rather than at it. */
        /* An empty store answers every tool in a few hundred bytes and would pass the budget vacuously. The
           seed is ~DbCount x QueriesPerDb x 2 query-store rows, so the largest answer must be well over a
           small floor if the seeded rows are visible to the tools. */
        Assert.True(measured.Max(m => m.Bytes) > 2_000, "the largest tool answer is tiny -- the seed is not visible to the tools, so the budget check is vacuous");
        Assert.True(measured.Count > 60, $"only {measured.Count} read tools were measured -- reflection likely under-enumerated the service assembly");
        Assert.True(overBudget.Length == 0,
            "over the #4198 default budget and not in ExemptOffenders:" + Environment.NewLine + string.Join(Environment.NewLine, overBudget) +
            Environment.NewLine + "GAPS:" + Environment.NewLine + string.Join(Environment.NewLine, gaps));
        Assert.True(staleExemptions.Length == 0,
            "exempt tools that now fit the budget -- remove their ExemptOffenders row:" + Environment.NewLine + string.Join(Environment.NewLine, staleExemptions));
        Assert.True(missingExemptTools.Length == 0,
            "ExemptOffenders names a tool that was not measured (renamed, or newly excluded):" + Environment.NewLine + string.Join(Environment.NewLine, missingExemptTools));

        var allNames = AllToolMethods().Select(x => x.Name).ToHashSet(StringComparer.Ordinal);
        Assert.All(WriteToolRoster, w => Assert.Contains(w, allNames));
    }

    /// <summary>The event and snapshot reads whose page a caller can ask to be longer than the budget holds: the read, the array
    /// its rows are in, and the key that counts them.</summary>
    private static readonly (string Tool, string Rows, string Count)[] WidePageReads =
    {
        ("get_deadlocks", "deadlocks", "deadlocks_returned"),
        ("get_blocked_process_reports", "reports", "reports_returned"),
        ("get_long_query_completions", "completions", "completions_returned"),
        ("get_plan_corrections", "recommendations", "recommendations_returned"),
        ("get_active_queries", "queries", "snapshots_returned"),
    };

    /// <summary>
    /// A caller who asks one of <see cref="WidePageReads"/> for more rows than the response budget holds gets the rows that fit,
    /// whole, and is told: the answer is within <see cref="McpResponseBudget.DefaultBytes"/>, <c>budget_truncated</c> and
    /// <c>truncated</c> are true, <c>budget_note</c> says how many fit, and the count beside the rows is the count of the rows kept.
    /// </summary>
    [Fact]
    public async Task AnEventPageAskedForPastTheBudget_KeepsTheWholeRowsThatFit_AndSaysSo()
    {
        const int seeded = 150;
        await SeedWidePagesAsync(seeded);

        var analysisService = new AnalysisService(_duckDb) { MinimumDataHours = 0 };
        var catalog = new McpToolGuideCatalog();
        var methods = ReadToolMethods().ToDictionary(t => t.Name, t => t.Method, StringComparer.Ordinal);
        var findings = new List<string>();

        foreach (var (tool, rowsKey, countKey) in WidePageReads)
        {
            var args = BindArgs(methods[tool], _dataService, _serverManager, analysisService, catalog, new List<string>(), tool,
                new Dictionary<string, object?> { ["limit"] = McpHelpers.MaxTop });
            var json = await InvokeAsync(methods[tool], args);
            var head = json[..Math.Min(json.Length, 300)];
            if (McpHelpers.IsErrorEnvelope(json))
            {
                findings.Add($"{tool}: answered an error: {head}");
                continue;
            }

            using var document = JsonDocument.Parse(json);
            var root = document.RootElement;
            if (!root.TryGetProperty(rowsKey, out var rows) || rows.ValueKind != JsonValueKind.Array)
            {
                findings.Add($"{tool}: answered no {rowsKey}: {head}");
                continue;
            }

            var kept = rows.GetArrayLength();
            var bytes = Encoding.UTF8.GetByteCount(json);
            if (bytes > McpResponseBudget.DefaultBytes)
                findings.Add($"{tool}: limit {McpHelpers.MaxTop} answered {bytes:N0} bytes ({kept} rows), over the {McpResponseBudget.DefaultBytes:N0}-byte response budget");
            if (kept < 1 || kept >= seeded)
                findings.Add($"{tool}: {kept} of the {seeded} seeded rows came back; a cut page holds at least one and not all of them");
            if (!root.TryGetProperty("budget_truncated", out var budgetCut) || budgetCut.ValueKind != JsonValueKind.True)
                findings.Add($"{tool}: budget_truncated is not true on a page the budget cut");
            if (!root.TryGetProperty("truncated", out var cut) || cut.ValueKind != JsonValueKind.True)
                findings.Add($"{tool}: truncated is not true on a page that left rows out");
            if (!root.TryGetProperty("budget_note", out var note) || note.ValueKind != JsonValueKind.String
                || !note.GetString()!.Contains($"only {kept} fit the {McpResponseBudget.DefaultBytes:#,0}-byte response budget", StringComparison.Ordinal))
                findings.Add($"{tool}: budget_note does not say that {kept} rows fit the response budget");
            if (!root.TryGetProperty(countKey, out var count) || count.ValueKind != JsonValueKind.Number || count.GetInt32() != kept)
                findings.Add($"{tool}: {countKey} is not the {kept} rows the page kept");
        }

        Assert.True(findings.Count == 0, $"{findings.Count} finding(s):" + Environment.NewLine + string.Join(Environment.NewLine, findings));
    }

    /// <summary><paramref name="rowCount"/> wide rows, inside the last hour, in each table a read of <see cref="WidePageReads"/> lists.</summary>
    private async Task SeedWidePagesAsync(int rowCount)
    {
        var now = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-1));
        var seedConn = await SeedConnectionAsync();
        using var batch = new SeedBatch(_duckDb, seedConn);
        for (var i = 0; i < rowCount; i++)
        {
            var t = Naive(now.AddSeconds(-20 * i));
            var db = $"TenantDb{i % DbCount:00}";
            var xml = "<deadlock><victim-list><victimProcess id=\"process" + i + "a\"/></victim-list><process-list>" +
                "<process id=\"process" + i + "a\" lockMode=\"X\"><inputbuf>" + PadBlock(300) + "</inputbuf></process>" +
                "<process id=\"process" + i + "b\" lockMode=\"S\"><inputbuf>" + PadBlock(300) + "</inputbuf></process></process-list></deadlock>";
            await ExecAsync(
                "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                _nextId--, t, _serverId, ServerName, t, "process" + i + "a", "UPDATE dbo.Orders SET Note = N'" + PadBlock(1500) + "' WHERE OrderId = " + i, xml);
            await ExecAsync(
                @"INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, database_name,
     blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, blocked_process_report_xml, contentious_object)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                _nextId--, t, _serverId, ServerName, t, db, 50 + i, 1150 + i, 4000L + i, "X",
                "UPDATE dbo.Orders SET Note = N'" + PadBlock(1200) + "' WHERE OrderId = " + i,
                "SELECT * FROM dbo.Orders WHERE Note = N'" + PadBlock(1200) + "' AND OrderId = " + i,
                "<blocked-process-report><blocked-process><process spid=\"" + (50 + i) + "\"/></blocked-process><blocking-process><process spid=\"" + (1150 + i) + "\"/></blocking-process></blocked-process-report>",
                db + ".dbo.Orders");
            await ExecAsync(
                @"INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name, recommendation_name, recommendation_state, score)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                _nextId--, t, _serverId, ServerName, db, "PR_" + i + "_" + PadBlock(300), i % 3 == 0 ? "Active" : "Superseded", 40 + (i % 50));
            await ExecAsync(
                @"INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, duration_microseconds, statement_text)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                _nextId--, t, _serverId, ServerName, t, "sql_batch_completed", db,
                (long)(i + 1) * 500_000, "EXEC dbo.usp_NightlyReconcile_" + i + " " + PadBlock(1500));
            await ExecAsync(@"
INSERT INTO query_snapshots
    (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id,
     wait_type, cpu_time_ms, total_elapsed_time_ms, program_name)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                _nextId--, t, _serverId, ServerName, 100 + i, db, "SELECT " + i + " /* " + PadBlock(1500) + " */", "running", 0,
                null, 1000L + i, 2000L + i, "MyOrderService.Worker");
        }

        batch.Commit();
    }

    /// <summary>
    /// #5748: the worst case for get_collection_health must keep its headroom as collectors are added. Every collector needs a
    /// look, so no row compacts: the worst case for the number of non-compact rows. Three rows also hold an older failed run and
    /// an older denied run; they are SQL Server collectors here, so the denial is a SQL Server sentence. A partial row omits every
    /// key whose value is null, false or 0, so a collector costs few bytes and the 75% line (24,576 B), the ruling's target, holds.
    /// The fixture does not widen a row further: a long error text, a recovered note, or a denial on the other rows is not seeded
    /// here. Lite's twin of Darling's CollectionHealthPayloadBudgetLiveTests.WorstCase_EveryCollectorNeedsALook_AnswersUnder75PercentOfTheBudget.
    /// </summary>
    [Fact]
    public async Task CollectionHealthWorstCaseAnswersUnder75PercentOfTheBudget()
    {
        await SeedAsync();

        var json = await McpHealthTools.GetCollectionHealth(_dataService, _serverManager);
        var bytes = Encoding.UTF8.GetByteCount(json);
        var breakdown = CollectionHealthBreakdown(json);
        TestContext.Current.TestOutputHelper?.WriteLine(breakdown);

        /* The fixture only measures the did-not-look rows if the read carried their notes. */
        using var worstCaseDoc = JsonDocument.Parse(json);
        var notedRows = worstCaseDoc.RootElement.GetProperty("collectors").EnumerateArray()
            .Count(r => r.TryGetProperty("last_note", out var lastNote) && lastNote.GetString() == DidNotLookNote);
        Assert.True(notedRows == DidNotLookCollectors, $"{DidNotLookCollectors} rows should carry the did-not-look note, {notedRows} do.");

        /* The rows with a failed run are mixed: each also reports its errors and its last denied run. */
        var mixedRows = worstCaseDoc.RootElement.GetProperty("collectors").EnumerateArray()
            .Where(r => r.TryGetProperty("last_note", out var lastNote) && lastNote.GetString() == DidNotLookNote
                && r.TryGetProperty("errors", out var errors) && errors.GetInt64() > 0)
            .ToArray();
        Assert.True(mixedRows.Length == DidNotLookCollectorsWithAFailedRun, $"{DidNotLookCollectorsWithAFailedRun} rows should carry the note and errors, {mixedRows.Length} do.");
        var deniedMixedRows = mixedRows.Count(r => r.TryGetProperty("last_denied_at", out _));
        Assert.True(deniedMixedRows == DidNotLookCollectorsWithAFailedRun, $"{DidNotLookCollectorsWithAFailedRun} mixed rows should carry last_denied_at, {deniedMixedRows} do.");

        Assert.True(bytes <= McpResponseBudget.DefaultBytes * 3 / 4,
            $"get_collection_health's worst case answered {bytes:N0} B, over 75% of the {McpResponseBudget.DefaultBytes:N0} B budget (#5748). " + breakdown);
    }

    /// <summary>#12204: a made-up error text longer than the 500-character preview, so a failing row is as wide as a partial row gets.</summary>
    private static readonly string LongFailedRunText = string.Concat(Enumerable.Repeat("a made up failure sentence with plain words ", 14));

    /// <summary>
    /// #12204: every SQL Server collector, by need. The collector that sorts first is healthy and compacts. The collector that sorts last and
    /// every other collector but four hold failing runs with <paramref name="failedText"/> (three of them also a denied run, and all of them a
    /// did-not-look note on the seven longest names), and those four only carry the did-not-look note. Returns the names of each group.
    /// </summary>
    private async Task<(HashSet<string> Failing, HashSet<string> NeedsLook, HashSet<string> Healthy)> SeedByNeedAsync(string failedText)
    {
        var now = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-1));
        var ordered = CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer)
            .Select(d => d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();
        var healthy = ordered[0];
        var failingLast = ordered[^1];
        var others = ordered.Skip(1).SkipLast(1).OrderByDescending(n => n.Length).ThenBy(n => n, StringComparer.Ordinal).ToArray();

        var seedConn = await SeedConnectionAsync();
        using var batch = new SeedBatch(_duckDb, seedConn);
        var failing = new HashSet<string>(StringComparer.Ordinal) { failingLast };
        var needsLook = new HashSet<string>(StringComparer.Ordinal);
        for (var rank = 0; rank < others.Length; rank++)
        {
            var didNotLook = rank < DidNotLookCollectors;
            var canFail = !didNotLook || rank < DidNotLookCollectorsWithAFailedRun;
            (canFail ? failing : needsLook).Add(others[rank]);
            await SeedRunsAsync(others[rank], didNotLook, canFail, failedText, now);
        }

        await SeedRunsAsync(failingLast, didNotLook: false, canFail: true, failedText, now);
        for (var i = 0; i < 6; i++)
            await InsertCollectionLogRunAsync(healthy, Naive(now.AddHours(-i * 24 - 1)), "SUCCESS", 100.0 + i * 15, null, 50 + i * 5);

        batch.Commit();
        return (failing, needsLook, new HashSet<string>(StringComparer.Ordinal) { healthy });
    }

    /// <summary>The worst-case seed of one collector (#5748, #12167): ten runs five minutes apart, an ERROR run on the first and the seventh unless the collector only did not look.</summary>
    private async Task SeedRunsAsync(string collector, bool didNotLook, bool canFail, string failedText, DateTime now)
    {
        for (var s = 0; s < CollectionLogSamplesPerCollector; s++)
        {
            var failed = canFail && s % 6 == 0 && !(didNotLook && s == 0);
            var denied = didNotLook && canFail && s == 7;
            await InsertCollectionLogRunAsync(collector, Naive(now.AddMinutes(-5 * s)), failed ? "ERROR" : denied ? "PERMISSIONS" : "SUCCESS", 100.0 + s,
                failed ? failedText : denied ? DeniedRunText : didNotLook ? DidNotLookNote : null,
                failed || denied ? null : didNotLook ? 0 : 50 + s);
        }
    }

    private Task InsertCollectionLogRunAsync(string collector, DateTime time, string status, double durationMs, string? error, int? rows) =>
        ExecAsync(
            @"INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
            _nextId--, _serverId, ServerName, collector, time, durationMs, status, error, rows, 80.0, 20.0);

    /// <summary>
    /// #12204: a reply over the budget keeps the rows that need a look and names the rows it leaves off. Every collector but one holds failing
    /// runs with a long error text, so the reply is over 32,768 B and is cut. The collector that sorts first is healthy and the one that sorts
    /// last is failing. The reply stays inside the budget, says it was cut, counts and names every row once, and leaves a healthy row off before
    /// any row that needs a look.
    /// </summary>
    [Fact]
    public async Task CollectionHealthOverTheBudget_KeepsTheRowsThatNeedALook_AndNamesTheRowsLeftOff()
    {
        var (failing, needsLook, healthy) = await SeedByNeedAsync(LongFailedRunText);

        var json = await McpHealthTools.GetCollectionHealth(_dataService, _serverManager);
        var bytes = Encoding.UTF8.GetByteCount(json);
        TestContext.Current.TestOutputHelper?.WriteLine($"over-budget get_collection_health: {bytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"a cut reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.True(root.GetProperty("truncated").GetBoolean(), "the seeded store is over the budget, so the reply must say it was cut.");

        var kept = root.GetProperty("collectors").EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();
        var omitted = root.GetProperty("collectors_omitted").EnumerateArray().Select(n => n.GetString()!).ToArray();
        TestContext.Current.TestOutputHelper?.WriteLine($"kept {kept.Length}, left off {omitted.Length}, total {root.GetProperty("collectors_total").GetInt32()}.");

        Assert.NotEmpty(omitted);
        Assert.Equal(kept.Length, root.GetProperty("collectors_returned").GetInt32());
        Assert.Equal(root.GetProperty("collectors_total").GetInt32(), root.GetProperty("collectors_returned").GetInt32() + omitted.Length);
        Assert.Equal(failing.Count + needsLook.Count + healthy.Count, kept.Length + omitted.Length);
        Assert.Empty(kept.Intersect(omitted, StringComparer.Ordinal));
        Assert.Equal(omitted.Length, omitted.Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(JsonValueKind.String, root.GetProperty("size_note").ValueKind);

        /* The healthy row that sorts first goes before every row that needs a look. A row with a failing run is left off only once every row
           that does not fail is gone, and a row that needs a look only once every healthy row is gone. */
        Assert.Contains(healthy.Single(), omitted);
        Assert.DoesNotContain(kept, n => healthy.Contains(n));
        Assert.True(!omitted.Any(failing.Contains) || kept.All(failing.Contains),
            "a row with a failing run is left off while a row that does not fail is kept.");
        Assert.True(!omitted.Any(needsLook.Contains) || !kept.Any(healthy.Contains),
            "a row that needs a look is left off while a healthy row is kept.");
    }

    /// <summary>
    /// #12204: a full_detail reply is over the budget on any store this width, and its cut uses the same need, read from each row's state: the
    /// rows that need a look stay and only healthy rows are left off, though they sort first and last and the rows that need a look sort in between.
    /// </summary>
    [Fact]
    public async Task CollectionHealthFullDetailOverTheBudget_LeavesOffOnlyHealthyRows_AndNamesThem()
    {
        var now = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-1));
        var sqlServerCollectors = CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer)
            .Select(d => d.Name)
            .ToArray();

        /* Four collectors that need a look and that sort in the middle and late: a failing band, a denial a later success did not clear,
           a missing session and a zero-row snapshot that is not an event collector. Every other collector is healthy and compacts. */
        var needsLook = new[] { "wait_stats", "query_store_health", "plan_cache_stats", "database_scoped_config" };
        Assert.All(needsLook, name => Assert.Contains(name, sqlServerCollectors));

        var seedConn = await SeedConnectionAsync();
        using (var batch = new SeedBatch(_duckDb, seedConn))
        {
            foreach (var name in sqlServerCollectors)
            {
                switch (name)
                {
                    case "wait_stats":
                        for (var i = 0; i < 5; i++)
                            await InsertCollectionLogRunAsync(name, Naive(now.AddHours(-i * 6)), "ERROR", 120, FailedRunText, null);
                        break;

                    case "query_store_health":
                        await InsertCollectionLogRunAsync(name, Naive(now.AddDays(-6)), "PERMISSIONS", 50, DeniedRunText, null);
                        for (var i = 0; i < 4; i++)
                            await InsertCollectionLogRunAsync(name, Naive(now.AddHours(-i * 12)), "SUCCESS", 60, null, 12);
                        break;

                    case "plan_cache_stats":
                        for (var i = 0; i < 2; i++)
                            await InsertCollectionLogRunAsync(name, Naive(now.AddDays(-1).AddHours(-i)), "SESSION_MISSING", 40, null, null);
                        for (var i = 0; i < 6; i++)
                            await InsertCollectionLogRunAsync(name, Naive(now.AddHours(-i * 24 - 1)), "SUCCESS", 100 + i * 15, null, 50 + i * 5);
                        break;

                    case "database_scoped_config":
                        for (var i = 0; i < 8; i++)
                            await InsertCollectionLogRunAsync(name, Naive(now.AddHours(-i * 18)), "SUCCESS", 30, null, 0);
                        break;

                    default:
                        for (var i = 0; i < 6; i++)
                            await InsertCollectionLogRunAsync(name, Naive(now.AddHours(-i * 24 - 1)), "SUCCESS", 100 + i * 15, null, 50 + i * 5);
                        break;
                }
            }

            batch.Commit();
        }

        var json = await McpHealthTools.GetCollectionHealth(_dataService, _serverManager, full_detail: true);
        var bytes = Encoding.UTF8.GetByteCount(json);
        TestContext.Current.TestOutputHelper?.WriteLine($"over-budget full_detail get_collection_health: {bytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"a cut reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.True(root.GetProperty("truncated").GetBoolean(), "full_detail on this store is over the budget, so the reply must say it was cut.");
        var kept = root.GetProperty("collectors").EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();
        var omitted = root.GetProperty("collectors_omitted").EnumerateArray().Select(n => n.GetString()!).ToArray();

        Assert.NotEmpty(omitted);
        Assert.Equal(kept.Length, root.GetProperty("collectors_returned").GetInt32());
        Assert.Equal(sqlServerCollectors.Length, kept.Length + omitted.Length);
        Assert.Empty(kept.Intersect(omitted, StringComparer.Ordinal));
        Assert.All(needsLook, name => Assert.Contains(name, kept));
        Assert.Empty(omitted.Intersect(needsLook, StringComparer.Ordinal));
    }

    /// <summary>
    /// #12204: a reply that fits carries no <c>collectors_omitted</c>, says it was not cut, and lists its rows in collector-name order, the
    /// order the store reads them in, with the healthy row that sorts first in its place at the head.
    /// </summary>
    [Fact]
    public async Task CollectionHealthThatFits_HasNoOmittedNames_AndKeepsNameOrder()
    {
        var (failing, needsLook, healthy) = await SeedByNeedAsync(FailedRunText);

        /* The store's own collector-name order, from the same table the read orders in. */
        var storeOrder = new List<string>();
        using (var readLock = _duckDb.AcquireReadLock())
        {
            var conn = await SeedConnectionAsync();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT DISTINCT collector_name FROM collection_log WHERE server_id = $1 ORDER BY collector_name";
            cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
            using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                storeOrder.Add(reader.GetString(0));
        }

        var json = await McpHealthTools.GetCollectionHealth(_dataService, _serverManager);
        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.False(root.GetProperty("truncated").GetBoolean());
        Assert.False(root.TryGetProperty("collectors_omitted", out _), "a reply that fits names no rows left off.");
        Assert.Equal(root.GetProperty("collectors_total").GetInt32(), root.GetProperty("collectors_returned").GetInt32());
        Assert.Equal(failing.Count + needsLook.Count + healthy.Count, root.GetProperty("collectors_total").GetInt32());

        var rows = root.GetProperty("collectors").EnumerateArray().ToArray();
        Assert.Equal(storeOrder.ToArray(), rows.Select(r => r.GetProperty("collector").GetString()!).ToArray());
        Assert.Equal(healthy.Single(), rows[0].GetProperty("collector").GetString());
        Assert.True(rows.Single(r => healthy.Contains(r.GetProperty("collector").GetString()!)).TryGetProperty("compact", out _),
            "the seeded healthy collector compacts, so it is a row of the healthy group.");
    }

    /// <summary>#12214: how many collectors fail with a long error text in the cut-order fixtures: few enough that those rows fit the budget on their own, with room left for some of the rows after them.</summary>
    private const int FailingRowsBeforeTheCut = 26;

    /// <summary>#12214: how one collector's runs are seeded for the cut-order tests.</summary>
    private enum CutRole
    {
        /// <summary>Succeeds with rows stored: the row compacts.</summary>
        Healthy,

        /// <summary>Fails with a long error text.</summary>
        Failing,

        /// <summary>Succeeds with nothing stored and a did-not-look note.</summary>
        DidNotLook,

        /// <summary>Succeeds with nothing stored and no note: a zero the finding explains when the collector's zero is its normal answer (#9086).</summary>
        ExplainedZero,

        /// <summary>Succeeded days ago and has not run since: a band other than HEALTHY with no error and no denial.</summary>
        Stopped,
    }

    private static string[] SqlServerCollectorNames() =>
        CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer)
            .Select(d => d.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

    /// <summary>The seed of one collector in a cut-order fixture (#12214).</summary>
    private async Task SeedRoleAsync(string collector, CutRole role, DateTime now)
    {
        switch (role)
        {
            case CutRole.Failing:
                await SeedRunsAsync(collector, didNotLook: false, canFail: true, LongFailedRunText, now);
                break;

            case CutRole.DidNotLook:
                await SeedRunsAsync(collector, didNotLook: true, canFail: false, LongFailedRunText, now);
                break;

            case CutRole.ExplainedZero:
                for (var s = 0; s < CollectionLogSamplesPerCollector; s++)
                    await InsertCollectionLogRunAsync(collector, Naive(now.AddMinutes(-5 * s)), "SUCCESS", 100.0 + s, null, 0);
                break;

            case CutRole.Stopped:
                for (var i = 0; i < 6; i++)
                    await InsertCollectionLogRunAsync(collector, Naive(now.AddDays(-5).AddMinutes(-5 * i)), "SUCCESS", 100.0 + i * 15, null, 50 + i * 5);
                break;

            case CutRole.Healthy:
                for (var i = 0; i < 6; i++)
                    await InsertCollectionLogRunAsync(collector, Naive(now.AddHours(-i * 24 - 1)), "SUCCESS", 100.0 + i * 15, null, 50 + i * 5);
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(role), role, null);
        }
    }

    /// <summary>#12214: the rank a row seeded as <paramref name="role"/> has, which is the group the fixture stands for.</summary>
    private static int ExpectedCutRank(CutRole role) => role switch
    {
        CutRole.Healthy => McpResponseBudget.CutHealthy,
        CutRole.Failing => McpResponseBudget.CutFailing,
        CutRole.DidNotLook => McpResponseBudget.CutNeedsLook,
        CutRole.ExplainedZero => McpResponseBudget.CutExplainedZero,
        CutRole.Stopped => McpResponseBudget.CutNotHealthy,
        _ => throw new ArgumentOutOfRangeException(nameof(role), role, null),
    };

    /// <summary>#12214: seeds <paramref name="roles"/> (collector, role), checks that every seeded row ranks as its role says, then reads the reply, which must be over the budget and cut. Returns the names of the rows kept and the rows left off.</summary>
    private async Task<(string[] Kept, string[] Omitted)> SeedAndReadCutReplyAsync(IEnumerable<(string Collector, CutRole Role)> roles)
    {
        var now = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-1));
        var seedConn = await SeedConnectionAsync();
        using (var batch = new SeedBatch(_duckDb, seedConn))
        {
            foreach (var (collector, role) in roles)
                await SeedRoleAsync(collector, role, now);
            batch.Commit();
        }

        /* The cut order is only the one under test when each row is in the state its role names, so the tool's own rank of each seeded row is checked first. */
        var seeded = await _dataService.GetCollectionHealthAsync(_serverId);
        foreach (var (collector, role) in roles)
        {
            var actual = McpHealthTools.CollectionHealthCutRank(seeded.Single(r => string.Equals(r.CollectorName, collector, StringComparison.Ordinal)));
            Assert.True(actual == ExpectedCutRank(role), $"{collector} is seeded as {role} and ranks {actual}, not {ExpectedCutRank(role)}.");
        }

        var json = await McpHealthTools.GetCollectionHealth(_dataService, _serverManager);
        var bytes = Encoding.UTF8.GetByteCount(json);
        TestContext.Current.TestOutputHelper?.WriteLine($"over-budget get_collection_health: {bytes:N0} bytes, budget {McpResponseBudget.DefaultBytes:N0}.");
        Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"a cut reply is {bytes:N0} bytes, over the {McpResponseBudget.DefaultBytes:N0}-byte budget.");

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.True(root.GetProperty("truncated").GetBoolean(), "the seeded store is over the budget, so the reply must say it was cut.");
        var kept = root.GetProperty("collectors").EnumerateArray().Select(r => r.GetProperty("collector").GetString()!).ToArray();
        var omitted = root.GetProperty("collectors_omitted").EnumerateArray().Select(n => n.GetString()!).ToArray();
        Assert.Equal(roles.Count(), kept.Length + omitted.Length);
        return (kept, omitted);
    }

    /// <summary>
    /// #12214: over the budget, a zero the finding explains (#9086) is left off before a did-not-look row, whatever their names. The explained
    /// zeros are the catalog's collectors whose zero is their normal answer, and the first of them sorts before most of the did-not-look rows,
    /// which take the latest names, so a cut by name alone would keep it and leave a later did-not-look row off. The first row is healthy and the
    /// next rows fail with a long error text and fit the budget on their own. The cut reaches the did-not-look rows, and by then every explained
    /// zero is gone.
    /// </summary>
    [Fact]
    public async Task CollectionHealthOverTheBudget_LeavesOffExplainedZerosBeforeDidNotLookRows_WhateverTheirNames()
    {
        var ordered = SqlServerCollectorNames();
        var healthy = ordered[0];
        var explainedZero = ordered.Skip(1)
            .Where(n => CollectorHealthClassifier.IsZeroNormalCollector(n) && !CollectorHealthClassifier.IsEventCollector(n))
            .ToArray();
        Assert.NotEmpty(explainedZero);
        var rest = ordered.Skip(1).Except(explainedZero).ToArray();
        var failing = rest.Take(FailingRowsBeforeTheCut).ToArray();
        var didNotLook = rest.Skip(FailingRowsBeforeTheCut).ToArray();
        Assert.Contains(didNotLook, n => string.CompareOrdinal(n, explainedZero[0]) > 0);

        var (kept, omitted) = await SeedAndReadCutReplyAsync(
            new[] { (healthy, CutRole.Healthy) }
                .Concat(explainedZero.Select(n => (n, CutRole.ExplainedZero)))
                .Concat(failing.Select(n => (n, CutRole.Failing)))
                .Concat(didNotLook.Select(n => (n, CutRole.DidNotLook))));

        Assert.Contains(healthy, omitted);
        Assert.All(failing, name => Assert.Contains(name, kept));
        Assert.Contains(omitted, n => didNotLook.Contains(n));
        Assert.All(explainedZero, name => Assert.Contains(name, omitted));
    }

    /// <summary>
    /// #12214: over the budget, a row with an error is kept while a row in a band other than HEALTHY with no error and no denial (a collector that
    /// stopped running) is left off. The stopped row ranks <see cref="McpResponseBudget.CutNotHealthy"/> and sorts before every row with an error, so
    /// a cut by name alone would keep it and leave a row with an error off.
    /// </summary>
    [Fact]
    public async Task CollectionHealthOverTheBudget_KeepsRowsWithErrors_BeforeAStoppedRow()
    {
        var ordered = SqlServerCollectorNames();
        var healthy = ordered[0];
        var stopped = ordered[1];
        var failing = ordered.Skip(2).ToArray();

        var (kept, omitted) = await SeedAndReadCutReplyAsync(
            new[] { (healthy, CutRole.Healthy), (stopped, CutRole.Stopped) }
                .Concat(failing.Select(n => (n, CutRole.Failing))));

        Assert.Contains(stopped, omitted);
        Assert.All(kept, name => Assert.Contains(name, failing));
        Assert.Contains(omitted, n => failing.Contains(n));
    }

    /// <summary>The byte breakdown #5748 asked for: partial rows, split into key names, null/false/0 values and the
    /// rest, and the bytes outside the rows.</summary>
    private static string CollectionHealthBreakdown(string json)
    {
        using var doc = System.Text.Json.JsonDocument.Parse(json);
        long rows = 0, keyNames = 0, defaultKeys = 0, defaults = 0, other = 0;
        string? sample = null;
        var count = 0;
        foreach (var row in doc.RootElement.GetProperty("collectors").EnumerateArray())
        {
            if (!row.TryGetProperty("partial_detail", out _)) continue;
            count++;
            rows += Encoding.UTF8.GetByteCount(row.GetRawText());
            sample ??= row.GetRawText();
            foreach (var prop in row.EnumerateObject())
            {
                var value = prop.Value;
                keyNames += Encoding.UTF8.GetByteCount(prop.Name) + 4;
                var raw = Encoding.UTF8.GetByteCount(value.GetRawText());
                var isDefault = value.ValueKind is System.Text.Json.JsonValueKind.Null or System.Text.Json.JsonValueKind.False
                    || (value.ValueKind == System.Text.Json.JsonValueKind.Number && value.GetDouble() == 0);
                if (isDefault) { defaults += raw; defaultKeys += Encoding.UTF8.GetByteCount(prop.Name) + 4; } else other += raw;
            }
        }
        var total = Encoding.UTF8.GetByteCount(json);
        var topLevel = string.Join(", ", doc.RootElement.EnumerateObject().Select(p => $"{p.Name} {Encoding.UTF8.GetByteCount(p.Value.GetRawText()):N0}"));
        var escapes = System.Text.RegularExpressions.Regex.Matches(json, @"\\u[0-9A-Fa-f]{4}").Count;
        var ah = doc.RootElement.GetProperty("alert_read_health");
        var ahNullBytes = ah.EnumerateObject().Where(p => p.Value.ValueKind == System.Text.Json.JsonValueKind.Null).Sum(p => Encoding.UTF8.GetByteCount(p.Name) + 7);
        var ahBig = string.Join(", ", ah.EnumerateObject().Where(p => p.Value.ValueKind == System.Text.Json.JsonValueKind.String).Select(p => $"{p.Name} {p.Value.GetString()!.Length}"));
        topLevel += $"; unicode escapes {escapes} (x5 extra B); alert_read_health null keys {ahNullBytes} B; strings {ahBig}";
        return $"top-level bytes: {topLevel}; total {total:N0} B; {count} partial rows {rows:N0} B (key names+punctuation {keyNames:N0}, of which on null/false/0 values {defaultKeys:N0}; null/false/0 values {defaults:N0}; other values {other:N0}); outside the rows {total - rows:N0} B; sample row {sample}";
    }

    /* ═══════════════════════════ reflection: enumerate, exclude, bind, invoke ═══════════════════════════ */

    /// <summary>Every <c>[McpServerTool]</c> method on every <c>[McpServerToolType]</c> class in the Lite
    /// service assembly -- read AND write, so <see cref="WriteToolRoster"/> can be sanity-checked against it.</summary>
    private static (string Name, MethodInfo Method)[] AllToolMethods()
    {
        Type[] types;
        try
        {
            types = typeof(McpQueryTools).Assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            Assert.Fail("the service assembly did not fully load, so a missing tool would look like a passing pin: " +
                string.Join("; ", ex.LoaderExceptions.Where(e => e is not null).Select(e => e!.Message).Distinct()));
            return Array.Empty<(string, MethodInfo)>();
        }

        return types
            .Where(t => t.GetCustomAttribute<McpServerToolTypeAttribute>() is not null)
            .SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.Static))
            .Select(m => (Attr: m.GetCustomAttribute<McpServerToolAttribute>(), Method: m))
            .Where(x => x.Attr is not null)
            .Select(x => (Name: x.Attr!.Name!, Method: x.Method))
            .OrderBy(x => x.Name, StringComparer.Ordinal)
            .ToArray();
    }

    private static bool IsExcluded(string name) =>
        name.StartsWith("analyze_", StringComparison.Ordinal) ||
        name.StartsWith("compare_", StringComparison.Ordinal) ||
        name == "audit_config" ||
        /* #9388: find_tools reads the request's own served tool list through its McpServer, which a reflective call cannot give it. Its worst
           case, full at its cap over the real registered tools, is measured in the McpToolSearch tests instead. */
        name == "find_tools" ||
        WriteToolRoster.Contains(name);

    internal static (string Name, MethodInfo Method)[] ReadToolMethods() =>
        AllToolMethods().Where(x => !IsExcluded(x.Name)).ToArray();

    /// <summary>Binds one tool's parameters: its DI services, <c>server_name</c> at the seeded server, every
    /// other optional parameter at its declared default. A required parameter that is none of those gets a
    /// placeholder and a <paramref name="gaps"/> note -- see the class remarks' "Known gaps".</summary>
    internal static object?[] BindArgs(MethodInfo method, LocalDataService dataService, ServerManager serverManager,
        AnalysisService analysisService, McpToolGuideCatalog catalog, List<string> gaps, string toolName,
        IReadOnlyDictionary<string, object?>? overrides = null)
    {
        var parameters = method.GetParameters();
        var args = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            var p = parameters[i];
            if (p.ParameterType == typeof(LocalDataService)) { args[i] = dataService; continue; }
            if (p.ParameterType == typeof(ServerManager)) { args[i] = serverManager; continue; }
            if (p.ParameterType == typeof(AnalysisService)) { args[i] = analysisService; continue; }
            if (p.ParameterType == typeof(McpToolGuideCatalog)) { args[i] = catalog; continue; }
            if (p.Name == "server_name") { args[i] = ServerName; continue; }
            /* #6984: the window matrix sets hours_back and as_of per run; every other parameter keeps its default. */
            if (p.Name is not null && overrides is not null && overrides.TryGetValue(p.Name, out var overridden)) { args[i] = overridden; continue; }
            if (p.HasDefaultValue) { args[i] = p.DefaultValue; continue; }

            gaps.Add($"{toolName}: '{p.Name}' ({p.ParameterType.Name}) has no default and is not a known DI service -- placeholder passed, likely answers empty/invalid.");
            args[i] = p.ParameterType.IsValueType ? Activator.CreateInstance(p.ParameterType) : null;
        }
        return args;
    }

    /// <summary>Every MCP tool method returns either <c>string</c> (<c>get_tool_guide</c>) or <c>Task&lt;string&gt;</c>
    /// (everything else); this is the reply an MCP client would receive either way.</summary>
    internal static async Task<string> InvokeAsync(MethodInfo method, object?[] args)
    {
        var result = method.Invoke(null, args);
        return result switch
        {
            Task<string> t => await t,
            string s => s,
            _ => throw new InvalidOperationException($"{method.Name} returned {(result?.GetType().Name ?? "null")}, expected string or Task<string>"),
        };
    }

    /* ═══════════════════════════ the fixture: one busy server, DuckDB only ═══════════════════════════ */

    private static string PadBlock(int approxChars)
    {
        const string Chunk = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_";
        var sb = new StringBuilder(approxChars + Chunk.Length);
        while (sb.Length < approxChars) sb.Append(Chunk);
        return sb.ToString();
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private async Task SeedAsync()
    {
        var now = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-1));

        /* One transaction for the whole seed (#5208): roughly 800 single-row INSERTs were 800 WAL commits. The
           batch commits at the end of this method, before any tool reads. */
        var seedConn = await SeedConnectionAsync();
        using var batch = new SeedBatch(_duckDb, seedConn);

        /* query_store_stats: DbCount tenant databases x QueriesPerDb queries, a baseline interval (40h back)
           and a regressed recent interval (30m back, duration/CPU stepped up), carrying ~3.8 KB of
           parameterized query text -- the #4198 field offender and Darling's #1 measured tool.
           get_query_store_regressions' "baseline" is everything collected BEFORE the default 24h recent
           window, so the baseline capture has to sit past that cutoff or the comparison sees no baseline at
           all (QueryStoreRegressionsBudgetTests' proven shape). */
        for (var db = 0; db < DbCount; db++)
        {
            var dbName = $"TenantDb{db:00}";
            for (var q = 0; q < QueriesPerDb; q++)
            {
                var queryId = 1000L + (db * 100) + q;
                var text = $"EXEC dbo.usp_ProcessOrder_{q} @OrderId = {5000 + q}, @TenantId = {db}, @Payload = N'" + PadBlock(3800) + "'";
                await SeedQueryStoreAsync(now.AddHours(-40), executions: 50, avgDurationUs: 1_000, avgCpuUs: 1_000, intervalId: 2 * (db * 100 + q) + 1, queryId, dbName, "SELECT 1");
                await SeedQueryStoreAsync(now.AddMinutes(-30), executions: 480, avgDurationUs: 55_000, avgCpuUs: 48_000, intervalId: 2 * (db * 100 + q) + 2, queryId, dbName, text);
            }
        }

        /* deadlocks: multi-process graphs the width of a real one. */
        for (var i = 0; i < DeadlockRows; i++)
        {
            var t = now.AddMinutes(-2 * i);
            var db = $"TenantDb{i % DbCount:00}";
            var xml = "<deadlock><victim-list><victimProcess id=\"process" + i + "a\"/></victim-list><process-list>" +
                "<process id=\"process" + i + "a\" waitresource=\"KEY: 7:72057594043170816 (fedcba9876543210)\" lockMode=\"X\" isolationlevel=\"read committed\">" +
                "<executionStack><frame procname=\"" + db + ".dbo.usp_UpdateOrder\" line=\"18\">UPDATE dbo.Orders SET Status = @NewStatus WHERE OrderId = @OrderId</frame></executionStack>" +
                "<inputbuf>" + PadBlock(1200) + "</inputbuf></process>" +
                "<process id=\"process" + i + "b\" waitresource=\"KEY: 7:72057594043170816 (0123456789abcdef)\" lockMode=\"S\" isolationlevel=\"read committed\">" +
                "<executionStack><frame procname=\"" + db + ".dbo.usp_ReadOrder\" line=\"9\">SELECT * FROM dbo.Orders WHERE OrderId = @OrderId</frame></executionStack>" +
                "<inputbuf>" + PadBlock(1200) + "</inputbuf></process></process-list></deadlock>";
            await ExecAsync(
                "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                _nextId--, Naive(t), _serverId, ServerName, Naive(t), "process" + i + "a",
                "UPDATE dbo.Orders SET Status = @NewStatus WHERE OrderId = @OrderId", xml);
        }

        /* blocked_process_reports: report XML the width of a real one. */
        for (var i = 0; i < BlockedRows; i++)
        {
            var t = now.AddMinutes(-90).AddSeconds(-3 * i);
            var db = $"TenantDb{i % DbCount:00}";
            var xml = "<blocked-process-report><blocked-process><process spid=\"" + (50 + i) + "\" waitresource=\"KEY\">" +
                "<inputbuf>" + PadBlock(1000) + "</inputbuf></process></blocked-process>" +
                "<blocking-process><process spid=\"" + (150 + i) + "\"><inputbuf>" + PadBlock(1000) + "</inputbuf></process></blocking-process></blocked-process-report>";
            await ExecAsync(
                @"INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, database_name,
     blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text, blocked_process_report_xml, contentious_object)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                _nextId--, Naive(t), _serverId, ServerName, Naive(t), db, 50 + i, 150 + i, 4000L + i, "X",
                "UPDATE dbo.Orders SET Status = @NewStatus WHERE OrderId = @OrderId", "SELECT * FROM dbo.Orders WHERE OrderId = @OrderId", xml, db + ".dbo.Orders");
        }

        /* dmv_blocking_snapshots: the DMV-sourced arm beside the XE one, the merged population
           get_blocked_process_reports reads alongside blocked_process_reports. */
        for (var i = 0; i < DmvBlockingRows; i++)
        {
            var t = now.AddMinutes(-95).AddSeconds(-2 * i);
            var db = $"TenantDb{i % DbCount:00}";
            await ExecAsync(
                @"INSERT INTO dmv_blocking_snapshots
    (collection_id, collection_time, server_id, server_name, monitor_loop, event_time, database_name,
     blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocking_status, contentious_object, blocked_sql_text, blocking_sql_text)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
                _nextId--, Naive(t), _serverId, ServerName, -1, Naive(t), db, 200 + i, 300 + i, 2500L, "S", "suspended",
                db + ".dbo.Inventory", "SELECT * FROM dbo.Inventory WHERE Sku = @Sku", "WAITFOR DELAY '00:00:05'");
        }

        /* collection_log: every SQL Server collector, mixed SUCCESS/ERROR so nothing compacts away -- matching
           Darling's #4268 note that get_collection_health only compacts collectors with nothing to report. */
        var collectors = CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer)
            .Select(d => d.Name)
            .OrderByDescending(n => n.Length)
            .ThenBy(n => n, StringComparer.Ordinal)
            .ToArray();
        for (var rank = 0; rank < collectors.Length; rank++)
        {
            /* #12167: seven rows are did-not-look collectors, on the longest names. Their newest run is a SUCCESS that stored nothing and
               carries the note, so each of those rows holds last_note, note_count and a zero-row finding. The first three, the longest
               names, keep a failed run and a denied run under that newest run. */
            var collector = collectors[rank];
            var didNotLook = rank < DidNotLookCollectors;
            var canFail = !didNotLook || rank < DidNotLookCollectorsWithAFailedRun;
            for (var s = 0; s < CollectionLogSamplesPerCollector; s++)
            {
                var t = now.AddMinutes(-5 * s);
                var failed = canFail && s % 6 == 0 && !(didNotLook && s == 0);
                var denied = didNotLook && canFail && s == 7;
                await ExecAsync(
                    @"INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
                    _nextId--, _serverId, ServerName, collector, Naive(t), 100.0 + s, failed ? "ERROR" : denied ? "PERMISSIONS" : "SUCCESS",
                    failed ? FailedRunText : denied ? DeniedRunText : didNotLook ? DidNotLookNote : null,
                    failed || denied ? (int?)null : didNotLook ? 0 : 50 + s, 80.0, 20.0);
            }
        }

        /* plan_correction: recommendations across every tenant database. */
        for (var i = 0; i < PlanCorrectionRows; i++)
        {
            var t = now.AddMinutes(-4 * i);
            var db = $"TenantDb{i % DbCount:00}";
            await ExecAsync(
                @"INSERT INTO plan_correction (collection_id, collection_time, server_id, server_name, database_name, recommendation_name, recommendation_state, score)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                _nextId--, Naive(t), _serverId, ServerName, db, "PR_" + (i % 6), i % 3 == 0 ? "Active" : "Superseded", 40 + i);
        }

        /* long_query_completions: a page of slow statements with real text width. */
        for (var i = 0; i < LongQueryRows; i++)
        {
            var t = now.AddMinutes(-6 * i);
            var db = $"TenantDb{i % DbCount:00}";
            await ExecAsync(
                @"INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, duration_microseconds, statement_text)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                _nextId--, Naive(t), _serverId, ServerName, Naive(t), "sql_batch_completed", db,
                (long)(i + 1) * 500_000, "EXEC dbo.usp_NightlyReconcile_" + i + " " + PadBlock(400));
        }

        /* index_object_stats: one daily snapshot of more tables than get_table_index_sizes' 100-table page holds (#8655),
           spread over the tenant databases. A store with a single snapshot gives every row its growth note, the widest
           row the read writes; get_index_usage and get_object_locking read the same rows. */
        for (var i = 0; i < TableRows; i++)
        {
            var db = $"TenantDb{i % DbCount:00}";
            var table = $"OrderLineHistory_{i:000}";
            await ExecAsync(
                @"INSERT INTO index_object_stats
    (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name, database_id,
     schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows,
     user_seeks, user_scans, user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)",
                _nextId--, Naive(now.AddHours(-2)), _serverId, ServerName, Naive(now.AddDays(-12)), db, 5 + (i % DbCount),
                "dbo", i + 1, table, 1, "PK_" + table, "CLUSTERED", 5000m - i, 4999m - i, 1000L + i,
                10L + i, 5L, 2L, 20L + i, 40L + i, 0L);
        }

        batch.Commit();
    }

    private Task SeedQueryStoreAsync(DateTime collectionTime, long executions, long avgDurationUs, long avgCpuUs, long intervalId, long queryId, string dbName, string queryText) =>
        ExecAsync(@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, last_execution_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
            _nextId--, Naive(collectionTime), _serverId, ServerName, dbName, queryId, 9L, "Regular",
            executions, avgDurationUs, avgCpuUs, 100L, intervalId, queryText, Naive(collectionTime));

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        return _seedConn;
    }

    private async Task ExecAsync(string sql, params object?[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var conn = await SeedConnectionAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }
}
