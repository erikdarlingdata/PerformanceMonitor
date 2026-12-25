/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10086: how <c>get_store_metrics</c> holds an answer to a response budget, on a hand-built answer with every row section
/// filled, so each cut has an exact expected result and no store is read.
/// </summary>
public sealed class StoreMetricsSummaryBudgetCutTests
{
    private static readonly string[] SectionOrder =
        { "query_store_compose", "background_jobs", "fastest_growing", "objects", "build_changes", "daily_growth", "wal" };

    /// <summary>The head of a whole summary's <c>budget_note</c> for the budget the cut applied.</summary>
    private static string SummaryNoteHead(int budgetBytes = 32768) =>
        $"TRUNCATED: the answer is over the {budgetBytes.ToString("#,0", System.Globalization.CultureInfo.InvariantCulture)}-byte response budget, "
        + "so whole rows were left off the end of the summary's section order "
        + "(query_store_compose, background_jobs, fastest_growing, objects, build_changes, daily_growth, wal). ";

    private static JsonArray SectionRows(string section, int count) =>
        new(Enumerable.Range(0, count)
            .Select(i => (JsonNode?)new JsonObject { ["row"] = $"{section}-{i:00}", ["filler"] = new string('x', 80) })
            .ToArray());

    /// <summary>A summary-shaped answer: the header, two blocks that are not row sections, and every row section with rows named by section and position.</summary>
    private static JsonObject Payload() => new()
    {
        ["as_of"] = "2026-01-01T00:00:00.0000000",
        ["days_back"] = 30,
        ["view"] = "summary",
        ["object_kind"] = null,
        ["object_name"] = null,
        ["build_changes"] = SectionRows("build_changes", 3),
        ["build_changes_note"] = null,
        ["store"] = new JsonObject { ["total_bytes"] = 1, ["daily_growth"] = SectionRows("daily_growth", 10) },
        ["inventory"] = new JsonObject { ["reconciled"] = true },
        ["query_store_compose"] = new JsonObject
        {
            ["hours_matched"] = 4, ["hours_returned"] = 4, ["truncated"] = false, ["hours"] = SectionRows("query_store_compose", 4),
        },
        ["wal"] = new JsonObject { ["status"] = "ok", ["points"] = SectionRows("wal", 10) },
        ["order"] = "total_bytes_desc",
        ["objects_matched"] = 50,
        ["objects_returned"] = 5,
        ["truncated"] = true,
        ["objects"] = SectionRows("objects", 5),
        ["fastest_growing"] = new JsonObject
        {
            ["objects_matched"] = 5, ["objects_returned"] = 5, ["truncated"] = false, ["objects"] = SectionRows("fastest_growing", 5),
        },
        ["background_jobs"] = new JsonObject
        {
            ["jobs_matched"] = 5, ["jobs_returned"] = 5, ["truncated"] = false, ["jobs"] = SectionRows("background_jobs", 5),
        },
        ["job_crash_read"] = "live",
        ["note"] = "n",
    };

    private static readonly Dictionary<string, int> WholeCounts = new(StringComparer.Ordinal)
    {
        ["query_store_compose"] = 4, ["background_jobs"] = 5, ["fastest_growing"] = 5, ["objects"] = 5,
        ["build_changes"] = 3, ["daily_growth"] = 10, ["wal"] = 10,
    };

    private static List<string> RowNames(JsonNode root, DarlingMcpStoreMetricsTools.SummarySection section)
    {
        JsonNode? node = root;
        foreach (var key in section.ArrayPath)
        {
            node = node?[key];
        }

        return node is JsonArray rows ? rows.Select(r => r!["row"]!.GetValue<string>()).ToList() : new List<string>();
    }

    private static List<string> NamesOf(string section, int from, int count) =>
        Enumerable.Range(from, count).Select(i => $"{section}-{i:00}").ToList();

    [Fact]
    public void ANullBudget_CutsNothing_AndWritesBothBudgetFields()
    {
        var root = JsonNode.Parse(DarlingMcpStoreMetricsTools.FitToBudget(
            Payload(), DarlingMcpStoreMetricsTools.SummarySections, wholeSummary: true, budgetBytes: null))!.AsObject();

        Assert.False(root["budget_truncated"]!.GetValue<bool>());
        Assert.True(root.ContainsKey("budget_note"));
        Assert.Null(root["budget_note"]);
        foreach (var section in DarlingMcpStoreMetricsTools.SummarySections)
        {
            Assert.Equal(NamesOf(section.Name, 0, WholeCounts[section.Name]), RowNames(root, section));
        }
    }

    /// <summary>One byte under the whole answer: the last section of the order gives up its oldest points, enough for the note too, and no other row goes.</summary>
    [Fact]
    public void ABudgetOneByteShort_TakesTheOldestPointsOfTheLastSection_AndNoOtherRow()
    {
        var whole = DarlingMcpStoreMetricsTools.FitToBudget(
            Payload(), DarlingMcpStoreMetricsTools.SummarySections, wholeSummary: true, budgetBytes: null);
        var budget = Encoding.UTF8.GetByteCount(whole) - 1;

        var json = DarlingMcpStoreMetricsTools.FitToBudget(
            Payload(), DarlingMcpStoreMetricsTools.SummarySections, wholeSummary: true, budget);
        Assert.True(Encoding.UTF8.GetByteCount(json) <= budget);
        var root = JsonNode.Parse(json)!;

        var wal = RowNames(root, DarlingMcpStoreMetricsTools.SummarySections[^1]);
        Assert.InRange(wal.Count, 1, 9);
        Assert.Equal(NamesOf("wal", 10 - wal.Count, wal.Count), wal);
        foreach (var section in DarlingMcpStoreMetricsTools.SummarySections.Take(SectionOrder.Length - 1))
        {
            Assert.Equal(NamesOf(section.Name, 0, WholeCounts[section.Name]), RowNames(root, section));
        }

        Assert.True(root["budget_truncated"]!.GetValue<bool>());
        Assert.Equal(
            SummaryNoteHead(budget) + $"wal: {10 - wal.Count} of 10 points left out, the oldest (view \"wal\" returns the section alone, or a smaller wal_hours_back).",
            root["budget_note"]!.GetValue<string>());
    }

    /// <summary>
    /// Every budget from the whole answer down to nothing: the sections empty from the end of the order, at most one is partly
    /// cut, a series keeps its newest points and a list its leading rows with its count and truncated rewritten, the note names
    /// the sections that lost rows and no other, and an answer is over its budget only when every section is empty.
    /// </summary>
    [Fact]
    public void AShrinkingBudget_EmptiesTheSectionsFromTheEndOfTheOrder_AndNeverCutsABlock()
    {
        var sections = DarlingMcpStoreMetricsTools.SummarySections;
        var wholeBytes = Encoding.UTF8.GetByteCount(DarlingMcpStoreMetricsTools.FitToBudget(Payload(), sections, wholeSummary: true, budgetBytes: null));
        var previousTotal = int.MaxValue;
        var partlyCut = new HashSet<string>(StringComparer.Ordinal);

        for (var budget = wholeBytes - 1; budget >= -120; budget -= 120)
        {
            var json = DarlingMcpStoreMetricsTools.FitToBudget(Payload(), sections, wholeSummary: true, Math.Max(budget, 0));
            var root = JsonNode.Parse(json)!.AsObject();
            var note = root["budget_note"]!.GetValue<string>();
            Assert.True(root["budget_truncated"]!.GetValue<bool>());

            var cutSeen = false;
            var total = 0;
            foreach (var section in sections)
            {
                var whole = WholeCounts[section.Name];
                var kept = RowNames(root, section);
                total += kept.Count;
                Assert.Equal(section.KeepNewest ? NamesOf(section.Name, whole - kept.Count, kept.Count) : NamesOf(section.Name, 0, kept.Count), kept);
                Assert.True(!cutSeen || kept.Count == 0, $"{section.Name} keeps {kept.Count} rows after an earlier section lost rows, at budget {budget}");
                Assert.Equal(kept.Count < whole, note.Contains($" {section.Name}: ", StringComparison.Ordinal));
                if (kept.Count < whole)
                {
                    cutSeen = true;
                    if (kept.Count > 0)
                    {
                        partlyCut.Add(section.Name);
                    }
                }
            }

            Assert.True(total <= previousTotal, $"a smaller budget ({budget}) returned more rows");
            previousTotal = total;
            Assert.True(Encoding.UTF8.GetByteCount(json) <= Math.Max(budget, 0) || total == 0, $"the answer is over budget {budget} with {total} rows still on it");

            /* The counts beside each list are the counts of the rows it carries, and the blocks are whole. */
            Assert.Equal(RowNames(root, sections[3]).Count, root["objects_returned"]!.GetValue<int>());
            Assert.True(root["truncated"]!.GetValue<bool>());
            Assert.Equal(RowNames(root, sections[2]).Count, root["fastest_growing"]!["objects_returned"]!.GetValue<int>());
            Assert.Equal(RowNames(root, sections[2]).Count < 5, root["fastest_growing"]!["truncated"]!.GetValue<bool>());
            Assert.Equal(RowNames(root, sections[1]).Count, root["background_jobs"]!["jobs_returned"]!.GetValue<int>());
            Assert.Equal(RowNames(root, sections[0]).Count, root["query_store_compose"]!["hours_returned"]!.GetValue<int>());
            Assert.Equal(5, root["background_jobs"]!["jobs_matched"]!.GetValue<int>());
            Assert.True(root["inventory"]!["reconciled"]!.GetValue<bool>());
            Assert.Equal(1, root["store"]!["total_bytes"]!.GetValue<int>());
            Assert.Equal("ok", root["wal"]!["status"]!.GetValue<string>());
            Assert.Equal("n", root["note"]!.GetValue<string>());
        }

        Assert.Equal(0, previousTotal);
        /* The walk passed through a partly cut series and a partly cut list, so both keep rules were read. */
        Assert.Contains(partlyCut, name => name is "wal" or "daily_growth");
        Assert.Contains(partlyCut, name => name is "objects" or "fastest_growing" or "background_jobs" or "query_store_compose");
    }

    [Fact]
    public void TheNote_NamesEachSectionItsRowsAndTheNarrowerCall()
    {
        var sections = DarlingMcpStoreMetricsTools.SummarySections.ToDictionary(s => s.Name, StringComparer.Ordinal);

        Assert.Equal(
            "objects: 4 of 10 objects left out (view \"objects\" returns the section alone, or object_kind for one kind, or an exact object_name for one object).",
            DarlingMcpStoreMetricsTools.SectionCutSentence(sections["objects"], 4, 10, wholeSummary: true));
        Assert.Equal(
            "daily_growth: 1,200 of 1,399 points left out, the oldest (view \"daily_growth\" returns the section alone, or a smaller days_back).",
            DarlingMcpStoreMetricsTools.SectionCutSentence(sections["daily_growth"], 1200, 1399, wholeSummary: true));
        Assert.Equal(
            "wal: 24 of 24 points left out (view \"wal\" returns the section alone, or a smaller wal_hours_back).",
            DarlingMcpStoreMetricsTools.SectionCutSentence(sections["wal"], 24, 24, wholeSummary: true));
        Assert.Equal(
            "background_jobs: 3 of 10 jobs left out (view \"background_jobs\" returns the section alone, or object_kind \"background_job\" to list the jobs).",
            DarlingMcpStoreMetricsTools.SectionCutSentence(sections["background_jobs"], 3, 10, wholeSummary: true));
        Assert.Equal(
            "daily_growth: 150 of 399 points left out, the oldest (ask for a smaller days_back).",
            DarlingMcpStoreMetricsTools.SectionCutSentence(sections["daily_growth"], 150, 399, wholeSummary: false));

        Assert.Equal(SummaryNoteHead() + "a. b.", DarlingMcpStoreMetricsTools.BudgetNote(new[] { "a.", "b." }, wholeSummary: true));
        Assert.Equal(
            "TRUNCATED: the answer is over the 32,768-byte response budget, so whole rows were left off the end of the section. a.",
            DarlingMcpStoreMetricsTools.BudgetNote(new[] { "a." }, wholeSummary: false));
    }

    /// <summary>
    /// The note names the budget the answer was held to and not the default, and an exact object's series says how many days were
    /// read, how many fit and the oldest day kept. An answer with several cut sections names their order.
    /// </summary>
    [Fact]
    public void TheNote_NamesTheBudgetApplied_AndTheSeriesDaysReadAndKept()
    {
        var section = DarlingMcpStoreMetricsTools.BudgetNote(new[] { "a." }, wholeSummary: false, budgetBytes: 1000);
        Assert.Contains("TRUNCATED", section);
        Assert.Contains("1,000-byte", section);
        Assert.Contains("a.", section);
        var summary = DarlingMcpStoreMetricsTools.BudgetNote(new[] { "a." }, wholeSummary: true, budgetBytes: 5000);
        Assert.Contains("TRUNCATED", summary);
        Assert.Contains("5,000-byte", summary);
        Assert.Contains(string.Join(", ", DarlingMcpStoreMetricsTools.SummarySections.Select(s => s.Name)), summary);
        var objectAnswer = DarlingMcpStoreMetricsTools.BudgetNote(new[] { "a." }, wholeSummary: false, budgetBytes: 2048, order: DarlingMcpStoreMetricsTools.ObjectAnswerSections);
        Assert.Contains("TRUNCATED", objectAnswer);
        Assert.Contains("2,048-byte", objectAnswer);
        Assert.Contains(string.Join(", ", DarlingMcpStoreMetricsTools.ObjectAnswerSections.Select(s => s.Name)), objectAnswer);

        var oldestKept = JsonNode.Parse("{\"day\":\"2026-03-04\"}");
        var cut = DarlingMcpStoreMetricsTools.ObjectSeriesCutSentence(400, 112, oldestKept);
        Assert.Contains("400 daily points", cut);
        Assert.Contains("112 fit", cut);
        Assert.Contains("2026-03-04", cut);
        Assert.Contains("days_back", cut);
        var noneFit = DarlingMcpStoreMetricsTools.ObjectSeriesCutSentence(400, 0, null);
        Assert.Contains("400 daily points", noneFit);
        Assert.Contains("0 fit", noneFit);
        Assert.Contains("days_back", noneFit);
        Assert.DoesNotContain("oldest day", noneFit);
    }

    /// <summary>
    /// An exact object's answer shape cut under a budget, with no store: the sections after the series go first, then the series
    /// loses its oldest points, the note is written for the budget the cut used, and a budget over the whole answer cuts nothing.
    /// </summary>
    [Fact]
    public void AnObjectAnswer_IsCutFromTheEndOfItsSections_NewestSeriesPointsKept_AndNamesItsBudget()
    {
        var points = Enumerable.Range(0, 300).Select(i => (JsonNode)new JsonObject
        {
            ["day"] = new DateTime(2026, 1, 1).AddDays(i).ToString("yyyy-MM-dd"),
            ["total_bytes"] = 1_000_000L + i,
        }).ToArray();
        JsonObject Answer() => new()
        {
            ["view"] = "object",
            ["build_changes"] = null,
            ["store"] = new JsonObject { ["daily_growth"] = new JsonArray(Enumerable.Range(0, 100).Select(i => (JsonNode)new JsonObject { ["day"] = i }).ToArray()) },
            ["wal"] = new JsonObject { ["points"] = new JsonArray(Enumerable.Range(0, 24).Select(i => (JsonNode)new JsonObject { ["i"] = i }).ToArray()) },
            ["series"] = new JsonArray(points.Select(p => p.DeepClone()).ToArray()),
        };

        var wholeBytes = Encoding.UTF8.GetByteCount(DarlingMcpStoreMetricsTools.FitToBudget(
            Answer(), DarlingMcpStoreMetricsTools.ObjectAnswerSections, wholeSummary: false, budgetBytes: null));
        var uncut = JsonNode.Parse(DarlingMcpStoreMetricsTools.FitToBudget(
            Answer(), DarlingMcpStoreMetricsTools.ObjectAnswerSections, wholeSummary: false, wholeBytes))!;
        Assert.False(uncut["budget_truncated"]!.GetValue<bool>());
        Assert.Null(uncut["budget_note"]);
        Assert.Equal(300, uncut["series"]!.AsArray().Count);

        var budget = 3000;
        var json = DarlingMcpStoreMetricsTools.FitToBudget(
            Answer(), DarlingMcpStoreMetricsTools.ObjectAnswerSections, wholeSummary: false, budget);
        var cut = JsonNode.Parse(json)!;
        Assert.True(Encoding.UTF8.GetByteCount(json) <= budget);
        Assert.True(cut["budget_truncated"]!.GetValue<bool>());
        Assert.Empty(cut["wal"]!["points"]!.AsArray());
        Assert.Empty(cut["store"]!["daily_growth"]!.AsArray());
        var kept = cut["series"]!.AsArray().Select(p => p!["day"]!.GetValue<string>()).ToList();
        Assert.InRange(kept.Count, 1, 299);
        Assert.Equal(points.Skip(300 - kept.Count).Select(p => p["day"]!.GetValue<string>()).ToList(), kept);
        var note = cut["budget_note"]!.GetValue<string>();
        Assert.StartsWith("TRUNCATED: the answer is over the 3,000-byte response budget", note, StringComparison.Ordinal);
        Assert.Contains($"series: 300 daily points were read and {kept.Count} fit, the oldest day kept is {kept[0]} (", note, StringComparison.Ordinal);
        Assert.Contains("daily_growth: 100 of 100 points left out (ask for a smaller days_back).", note, StringComparison.Ordinal);
        Assert.Contains("wal: 24 of 24 points left out (ask for a smaller wal_hours_back).", note, StringComparison.Ordinal);
    }

    /// <summary>A one-section view is the header and that section's own keys, and its cut names the narrower call for that section alone.</summary>
    [Fact]
    public void ASectionAlone_KeepsTheHeaderAndItsOwnKeys_AndIsCutTheSameWay()
    {
        var objects = DarlingMcpStoreMetricsTools.SummarySections.Single(s => s.Name == "objects");
        var payload = Payload();
        DarlingMcpStoreMetricsTools.KeepSection(payload, objects);
        Assert.Equal(
            new[] { "as_of", "days_back", "object_kind", "object_name", "objects", "objects_matched", "objects_returned", "order", "truncated", "view" },
            payload.Select(p => p.Key).OrderBy(k => k, StringComparer.Ordinal).ToArray());
        Assert.Equal("objects", payload["view"]!.GetValue<string>());

        var whole = DarlingMcpStoreMetricsTools.FitToBudget(payload, new[] { objects }, wholeSummary: false, budgetBytes: null);
        var budget = Encoding.UTF8.GetByteCount(whole) - 1;
        var cut = JsonNode.Parse(DarlingMcpStoreMetricsTools.FitToBudget(
            payload, new[] { objects }, wholeSummary: false, budget))!;
        var kept = RowNames(cut, objects);
        Assert.InRange(kept.Count, 1, 4);
        Assert.Equal(NamesOf("objects", 0, kept.Count), kept);
        Assert.Equal(kept.Count, cut["objects_returned"]!.GetValue<int>());
        Assert.Equal(
            $"TRUNCATED: the answer is over the {budget.ToString("#,0", System.Globalization.CultureInfo.InvariantCulture)}-byte response budget, so whole rows were left off the end of the section. "
            + $"objects: {5 - kept.Count} of 5 objects left out (ask for fewer with limit, for one kind with object_kind, or for one object by an exact object_name).",
            cut["budget_note"]!.GetValue<string>());

        /* daily_growth is the store block, so the view keeps the block's other figures beside the points. */
        var growth = Payload();
        DarlingMcpStoreMetricsTools.KeepSection(growth, DarlingMcpStoreMetricsTools.SummarySections.Single(s => s.Name == "daily_growth"));
        Assert.Equal(
            new[] { "as_of", "days_back", "object_kind", "object_name", "store", "view" },
            growth.Select(p => p.Key).OrderBy(k => k, StringComparer.Ordinal).ToArray());
        Assert.Equal(1, growth["store"]!["total_bytes"]!.GetValue<int>());
        Assert.Equal("daily_growth", growth["view"]!.GetValue<string>());
    }

    /// <summary>view is refused beside a filter, beside table_activity and for a word that names no section. Each refusal comes before any store read.</summary>
    [Fact]
    public async Task View_IsRefusedBesideAFilter_BesideTableActivity_AndForAnUnknownWord()
    {
        var ct = TestContext.Current.CancellationToken;

        foreach (var refused in new[]
                 {
                     await DarlingMcpStoreMetricsTools.GetStoreMetrics(null!, object_kind: StoreSelfMetrics.HypertableObjectKind, view: "wal", cancellationToken: ct),
                     await DarlingMcpStoreMetricsTools.GetStoreMetrics(null!, object_name: "ht_00", view: "wal", cancellationToken: ct),
                     await DarlingMcpStoreMetricsTools.GetStoreMetrics(null!, table_activity: true, view: "wal", cancellationToken: ct),
                 })
        {
            Assert.True(McpHelpers.IsRefusalEnvelope(refused), refused);
            Assert.Contains("leave view out", refused, StringComparison.Ordinal);
        }

        var unknown = await DarlingMcpStoreMetricsTools.GetStoreMetrics(null!, view: "series", cancellationToken: ct);
        Assert.True(McpHelpers.IsRefusalEnvelope(unknown), unknown);
        foreach (var name in SectionOrder)
        {
            Assert.Contains(name, unknown, StringComparison.Ordinal);
        }
    }
}

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10086 against a store seeded to a long window (<see cref="StoreMetricsBudgetSeed"/>): the narrower call for each section,
/// the cut order under smaller budgets, and the answers that carry no budget.
/// </summary>
public sealed class StoreMetricsSummaryBudgetCutLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static JsonElement Parse(string json)
    {
        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }

    private static List<string> Rows(JsonElement root, string section) =>
        StoreMetricsBudgetSeed.Rows(root, StoreMetricsBudgetSeed.Sections.Single(s => s.Name == section).Path);

    /// <summary>One size read through the overload the MCP tool and the web route both call, with the budget the caller names.</summary>
    internal static Task<string> ReadAsync(
        NpgsqlDataSource dataSource, CancellationToken ct, int daysBack = 30, string? view = null, int? budget = StoreMetricsBudgetSeed.BudgetBytes,
        int walHoursBack = 24, string? objectKind = null, string? objectName = null, int limit = DarlingMcpStoreMetricsTools.DefaultLimit) =>
        DarlingMcpStoreMetricsTools.GetStoreMetrics(
            dataSource, days_back: daysBack, object_kind: objectKind, object_name: objectName, limit: limit, wal_hours_back: walHoursBack,
            table_activity: false, hours_back: 24, rank_by: null, as_of: null, summary_section: view, responseByteBudget: budget,
            cancellationToken: ct);

    /// <summary>
    /// The longest window cuts the WAL series off the summary and most of the daily growth. view "wal" returns the WAL series
    /// whole. view "daily_growth" at that window is over the budget alone, so it keeps more of the newest points than the summary
    /// did and names a smaller days_back, and that smaller window returns its series whole.
    /// </summary>
    [Fact]
    public async Task ASectionTheBudgetCut_IsReturnedWholeByItsNarrowerCall_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var summary = Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, days_back: 400, cancellationToken: ct));
        var whole = Parse(await ReadAsync(dataSource, ct, daysBack: 400, budget: null));
        Assert.True(summary.GetProperty("budget_truncated").GetBoolean());
        Assert.Empty(Rows(summary, "wal"));
        Assert.NotEmpty(Rows(whole, "wal"));
        Assert.True(Rows(summary, "daily_growth").Count < Rows(whole, "daily_growth").Count);

        var walJson = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, days_back: 400, view: "wal", cancellationToken: ct);
        var wal = Parse(walJson);
        Assert.True(Encoding.UTF8.GetByteCount(walJson) <= StoreMetricsBudgetSeed.BudgetBytes);
        Assert.Equal("wal", wal.GetProperty("view").GetString());
        Assert.False(wal.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, wal.GetProperty("budget_note").ValueKind);
        Assert.Equal(Rows(whole, "wal"), Rows(wal, "wal"));
        Assert.Equal(
            new[] { "as_of", "budget_note", "budget_truncated", "days_back", "object_kind", "object_name", "view", "wal" },
            wal.EnumerateObject().Select(p => p.Name).OrderBy(k => k, StringComparer.Ordinal).ToArray());

        var growthJson = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, days_back: 400, view: "daily_growth", cancellationToken: ct);
        var growth = Parse(growthJson);
        Assert.True(Encoding.UTF8.GetByteCount(growthJson) <= StoreMetricsBudgetSeed.BudgetBytes);
        Assert.True(growth.GetProperty("budget_truncated").GetBoolean());
        var allPoints = Rows(whole, "daily_growth");
        var keptAlone = Rows(growth, "daily_growth");
        Assert.True(keptAlone.Count > Rows(summary, "daily_growth").Count, "the section alone keeps no more points than the summary did");
        Assert.Equal(allPoints.Skip(allPoints.Count - keptAlone.Count).ToList(), keptAlone);
        var growthNote = growth.GetProperty("budget_note").GetString()!;
        Assert.Contains(" daily_growth: ", growthNote, StringComparison.Ordinal);
        Assert.Contains("ask for a smaller days_back", growthNote, StringComparison.Ordinal);

        var shorter = Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, days_back: 120, view: "daily_growth", cancellationToken: ct));
        var shorterWhole = Parse(await ReadAsync(dataSource, ct, daysBack: 120, budget: null));
        Assert.False(shorter.GetProperty("budget_truncated").GetBoolean());
        Assert.True(Rows(shorter, "daily_growth").Count >= 100, $"the 120 day series has {Rows(shorter, "daily_growth").Count} points");
        Assert.Equal(Rows(shorterWhole, "daily_growth"), Rows(shorter, "daily_growth"));
    }

    /// <summary>
    /// Each section alone, at the default window, is the rows the whole summary carries for it, under the section's name as the
    /// view. The summary asked for by name, and a section named in another case, are the same answers.
    /// </summary>
    [Fact]
    public async Task EachView_ReturnsItsSectionOfTheWholeSummary_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var whole = Parse(await ReadAsync(dataSource, ct, budget: null));
        foreach (var (name, path, _) in StoreMetricsBudgetSeed.Sections)
        {
            var json = await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, view: name, cancellationToken: ct);
            var alone = Parse(json);
            Assert.True(Encoding.UTF8.GetByteCount(json) <= StoreMetricsBudgetSeed.BudgetBytes);
            Assert.Equal(name, alone.GetProperty("view").GetString());
            Assert.False(alone.GetProperty("budget_truncated").GetBoolean(), $"view {name} was cut at the default window");
            Assert.Equal(StoreMetricsBudgetSeed.Rows(whole, path), StoreMetricsBudgetSeed.Rows(alone, path));
            Assert.False(alone.TryGetProperty("inventory", out _), $"view {name} carries the inventory block");
        }

        foreach (var name in new[] { "background_jobs", "fastest_growing", "objects", "daily_growth", "wal" })
        {
            Assert.NotEmpty(Rows(whole, name));
        }

        var byName = Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, view: "summary", cancellationToken: ct));
        var byDefault = Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, cancellationToken: ct));
        Assert.Equal("summary", byName.GetProperty("view").GetString());
        Assert.Equal(byDefault.EnumerateObject().Select(p => p.Name).ToArray(), byName.EnumerateObject().Select(p => p.Name).ToArray());

        var upperCase = Parse(await DarlingMcpStoreMetricsTools.GetStoreMetrics(dataSource, view: "WAL", cancellationToken: ct));
        Assert.Equal("wal", upperCase.GetProperty("view").GetString());
        Assert.Equal(Rows(whole, "wal"), Rows(upperCase, "wal"));
    }

    /// <summary>
    /// Smaller and smaller budgets over the seeded summary: rows leave from the end of the section order only, a smaller budget
    /// never returns more rows, the blocks stay, and the smallest budget returns the blocks with every section empty and named.
    /// </summary>
    [Fact]
    public async Task ASmallerBudget_CutsFromTheEndOfTheSectionOrder_AndKeepsEveryBlock_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var wholeJson = await ReadAsync(dataSource, ct, budget: null);
        var whole = Parse(wholeJson);
        var wholeBytes = Encoding.UTF8.GetByteCount(wholeJson);
        var wholeKeys = whole.EnumerateObject().Select(p => p.Name).ToArray();
        var previous = StoreMetricsBudgetSeed.Sections.ToDictionary(s => s.Name, s => StoreMetricsBudgetSeed.Rows(whole, s.Path).Count, StringComparer.Ordinal);
        var sectionsWithRows = previous.Where(p => p.Value > 0).Select(p => p.Key).ToHashSet(StringComparer.Ordinal);

        foreach (var budget in new[] { wholeBytes - 1, wholeBytes * 7 / 8, wholeBytes * 3 / 4, wholeBytes * 5 / 8, wholeBytes / 2, wholeBytes * 3 / 8, wholeBytes / 4, wholeBytes / 8, 1 })
        {
            var json = await ReadAsync(dataSource, ct, budget: budget);
            var answer = Parse(json);
            Assert.True(answer.GetProperty("budget_truncated").GetBoolean(), $"budget {budget} cut nothing from an answer of {wholeBytes} bytes");
            Assert.Equal(wholeKeys.Concat(new[] { "budget_truncated", "budget_note" }).ToArray(), answer.EnumerateObject().Select(p => p.Name).ToArray());
            var note = answer.GetProperty("budget_note").GetString()!;

            var cutSeen = false;
            var total = 0;
            foreach (var (name, path, keepsNewest) in StoreMetricsBudgetSeed.Sections)
            {
                var all = StoreMetricsBudgetSeed.Rows(whole, path);
                var kept = StoreMetricsBudgetSeed.Rows(answer, path);
                total += kept.Count;
                Assert.Equal((keepsNewest ? all.Skip(all.Count - kept.Count) : all.Take(kept.Count)).ToList(), kept);
                Assert.True(!cutSeen || kept.Count == 0, $"{name} keeps {kept.Count} rows after an earlier section lost rows, at budget {budget}");
                Assert.True(kept.Count <= previous[name], $"{name} has more rows at budget {budget} than at a larger one");
                Assert.Equal(kept.Count < all.Count, note.Contains($" {name}: ", StringComparison.Ordinal));
                previous[name] = kept.Count;
                cutSeen = cutSeen || kept.Count < all.Count;
            }

            Assert.True(Encoding.UTF8.GetByteCount(json) <= budget || total == 0, $"the answer is over budget {budget} with {total} rows still on it");
            foreach (var block in new[] { "store", "inventory", "retention", "job_history", "checkpointer", "wal" })
            {
                Assert.Equal(JsonValueKind.Object, answer.GetProperty(block).ValueKind);
            }

            if (budget == 1)
            {
                Assert.Equal(0, total);
                Assert.All(sectionsWithRows, name => Assert.Contains($" {name}: ", note, StringComparison.Ordinal));
                Assert.Equal(43, answer.GetProperty("store").GetProperty("enabled_server_count").GetInt32());
            }
        }
    }

    /// <summary>
    /// The answers with no budget: the read with none, which is the web's, carries every row and no budget field, in the summary, in
    /// an exact object's series and in an object_kind list, and the same exact object asked for under the budget is cut.
    /// </summary>
    [Fact]
    public async Task TheReadWithNoBudget_AndTheFilteredAnswers_CarryNoBudgetFieldAndEveryRow_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var whole = Parse(await ReadAsync(dataSource, ct, daysBack: 400, budget: null));
        Assert.False(whole.TryGetProperty("budget_truncated", out _));
        Assert.False(whole.TryGetProperty("budget_note", out _));
        Assert.Equal(StoreMetricsBudgetSeed.SeededDays - 1, Rows(whole, "daily_growth").Count);

        var one = Parse(await ReadAsync(dataSource, ct, daysBack: 400, budget: null, objectName: "ht_00"));
        Assert.Equal("object", one.GetProperty("view").GetString());
        Assert.False(one.TryGetProperty("budget_truncated", out _));
        Assert.False(one.TryGetProperty("budget_note", out _));
        Assert.True(one.GetProperty("series").GetArrayLength() >= StoreMetricsBudgetSeed.SeededDays - 1,
            $"the 400 day series of one object has {one.GetProperty("series").GetArrayLength()} points");

        var kind = Parse(await ReadAsync(
            dataSource, ct, daysBack: 400, budget: null, objectKind: StoreSelfMetrics.HypertableObjectKind, limit: 1000));
        Assert.Equal("list", kind.GetProperty("view").GetString());
        Assert.False(kind.TryGetProperty("budget_truncated", out _));
        Assert.False(kind.TryGetProperty("budget_note", out _));
        Assert.Equal(72, kind.GetProperty("objects_returned").GetInt32());

        /* The same object asked for through the tool, with the budget, is cut and says so. */
        var cut = Parse(await ReadAsync(dataSource, ct, daysBack: 400, objectName: "ht_00"));
        Assert.True(cut.GetProperty("budget_truncated").GetBoolean());
    }
}

/* #1776 own-store: the class mints its own scratch store databases through ScratchPostgres. */

/// <summary>
/// #10086 oracle: the summary reads each object's first and last day of the window through the edge-day statements, and an exact
/// name reads its one object through the for-object statements. On the seeded store (<see cref="StoreMetricsBudgetSeed"/>) each
/// returns the rows the whole-window statement returns for the same days and the same object, and the window deltas computed
/// from the edge days are the deltas computed from the whole window.
/// </summary>
public sealed class StoreMetricsDailyEdgesOracleLiveTests(StoreMetricsDailyEdgesOracleLiveTests.SeededStore store)
    : IClassFixture<StoreMetricsDailyEdgesOracleLiveTests.SeededStore>
{
    /// <summary>One seeded store for the tests that only read it. The test that drops the index seeds its own.</summary>
    public sealed class SeededStore : IAsyncDisposable
    {
        private ScratchPostgres? _scratch;
        private NpgsqlDataSource? _dataSource;

        internal async Task<NpgsqlDataSource> GetAsync(string baseConnectionString, CancellationToken ct)
        {
            if (_dataSource is null)
            {
                _scratch ??= await ScratchPostgres.CreateAsync(baseConnectionString, ct);
                _dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(_scratch.ConnectionString, ct);
            }

            return _dataSource;
        }

        public async ValueTask DisposeAsync()
        {
            if (_dataSource is not null)
            {
                await _dataSource.DisposeAsync();
            }

            if (_scratch is not null)
            {
                await _scratch.DisposeAsync();
            }
        }
    }

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static List<DarlingStoreMetricsReader.StoreMetricDailyPoint> Ordered(IEnumerable<DarlingStoreMetricsReader.StoreMetricDailyPoint> points) =>
        points
            .OrderBy(p => p.ObjectKind, StringComparer.Ordinal)
            .ThenBy(p => p.ObjectName, StringComparer.Ordinal)
            .ThenBy(p => p.Day)
            .ToList();

    private static List<((string Kind, string Name) Key, DarlingStoreMetricsReader.WindowDelta Delta)> Ordered(
        Dictionary<(string Kind, string Name), DarlingStoreMetricsReader.WindowDelta> deltas) =>
        deltas
            .OrderBy(d => d.Key.Kind, StringComparer.Ordinal)
            .ThenBy(d => d.Key.Name, StringComparer.Ordinal)
            .Select(d => (Key: d.Key, Delta: d.Value))
            .ToList();

    [Theory]
    [InlineData(1)]
    [InlineData(30)]
    [InlineData(400)]
    public async Task TheEdgeDayRead_ReturnsTheWholeWindowReadsFirstAndLastDays_AndTheSameDeltas_AgainstDevPostgres(int daysBack)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 oracle test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        var dataSource = await store.GetAsync(BaseConnectionString!, ct);

        var since = DateTime.UtcNow.AddDays(-daysBack);
        var all = await DarlingStoreMetricsReader.GetDailyAsync(dataSource, since, ct);
        var edges = await DarlingStoreMetricsReader.GetDailyEdgesAsync(dataSource, since, ct);

        var expected = all
            .GroupBy(p => (p.ObjectKind, p.ObjectName))
            .SelectMany(g =>
            {
                var first = g.Min(p => p.Day);
                var last = g.Max(p => p.Day);
                return g.Where(p => p.Day == first || p.Day == last);
            });
        Assert.NotEmpty(edges);
        Assert.Equal(Ordered(expected), Ordered(edges));
        Assert.Equal(
            Ordered(DarlingStoreMetricsReader.ComputeWindowDeltas(all)),
            Ordered(DarlingStoreMetricsReader.ComputeWindowDeltas(edges)));

        /* The seed carries both size forms, and a long window has days between the edges that the edge read leaves in the store. */
        Assert.Contains(edges, p => p.EstimateTotalBytes is not null);
        Assert.Contains(edges, p => p.SizeEstimated == false);
        if (daysBack >= 30)
        {
            Assert.True(edges.Count < all.Count, $"the edge read returned {edges.Count} points and the whole window {all.Count}");
        }
    }

    [Theory]
    [InlineData(StoreSelfMetrics.HypertableObjectKind, "ht_00")]
    [InlineData(StoreSelfMetrics.HypertableObjectKind, "ht_arrived")]
    [InlineData(StoreSelfMetrics.HypertableObjectKind, "ht_retired")]
    [InlineData(StoreSelfMetrics.HypertableObjectKind, "ht_one_day")]
    [InlineData(StoreSelfMetrics.BackgroundJobObjectKind, "policy_job_007 [1007]")]
    [InlineData(StoreSelfMetrics.StoreObjectKind, "darling")]
    public async Task TheOneObjectRead_ReturnsTheWholeWindowReadsPointsForThatObject_AgainstDevPostgres(string objectKind, string objectName)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 oracle test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        var dataSource = await store.GetAsync(BaseConnectionString!, ct);

        foreach (var daysBack in new[] { 30, 400 })
        {
            var since = DateTime.UtcNow.AddDays(-daysBack);
            var all = await DarlingStoreMetricsReader.GetDailyAsync(dataSource, since, ct);
            var one = await DarlingStoreMetricsReader.GetDailyForObjectAsync(dataSource, since, objectKind, objectName, ct);

            Assert.Equal(Ordered(all.Where(p => p.ObjectKind == objectKind && p.ObjectName == objectName)), Ordered(one));
            if (daysBack == 400)
            {
                Assert.NotEmpty(one);
            }
        }
    }

    /// <summary>
    /// A store without the kind, name and time index reads the whole window, the statement the edge read replaced: the deltas are
    /// the ones the indexed store gave, and so is every row section of the summary.
    /// </summary>
    [Fact]
    public async Task WithoutTheIndex_TheSummaryReadsTheWholeWindow_AndAnswersTheSame_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 oracle test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var dataSource = await StoreMetricsBudgetSeed.SeededStoreAsync(scratch.ConnectionString, ct);

        var since = DateTime.UtcNow.AddDays(-400);
        var indexedEdges = await DarlingStoreMetricsReader.GetDailyEdgesAsync(dataSource, since, ct);
        using var indexed = JsonDocument.Parse(await StoreMetricsSummaryBudgetCutLiveTests.ReadAsync(dataSource, ct, daysBack: 400, budget: null));

        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        await using (var drop = new NpgsqlCommand($"DROP INDEX collect.{DarlingStoreMetricsReader.StoreMetricsLatestIndexName}", connection))
        {
            await drop.ExecuteNonQueryAsync(ct);
        }

        var all = await DarlingStoreMetricsReader.GetDailyAsync(dataSource, since, ct);
        var unindexedEdges = await DarlingStoreMetricsReader.GetDailyEdgesAsync(dataSource, since, ct);
        Assert.Equal(Ordered(all), Ordered(unindexedEdges));
        Assert.True(indexedEdges.Count < unindexedEdges.Count);
        Assert.Equal(
            Ordered(DarlingStoreMetricsReader.ComputeWindowDeltas(unindexedEdges)),
            Ordered(DarlingStoreMetricsReader.ComputeWindowDeltas(indexedEdges)));

        using var unindexed = JsonDocument.Parse(await StoreMetricsSummaryBudgetCutLiveTests.ReadAsync(dataSource, ct, daysBack: 400, budget: null));
        foreach (var (name, path, _) in StoreMetricsBudgetSeed.Sections)
        {
            var before = StoreMetricsBudgetSeed.Rows(indexed.RootElement, path);
            var after = StoreMetricsBudgetSeed.Rows(unindexed.RootElement, path);
            Assert.True(before.SequenceEqual(after), $"the {name} rows differ between the indexed and the whole-window read");
        }

        Assert.NotEmpty(StoreMetricsBudgetSeed.Rows(indexed.RootElement, new[] { "fastest_growing", "objects" }));
    }
}
