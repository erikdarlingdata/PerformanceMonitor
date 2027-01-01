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
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14512: get_analysis_findings' <c>root_fact</c> filter, its <c>summary</c> form and the response budget. Darling's twin is <c>DarlingMcpAnalysisFindingsFormsLiveTests</c>.</summary>
public sealed class McpAnalysisFindingsFormsTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "FindingsFormsServer";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;

    public McpAnalysisFindingsFormsTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _tempDir = Path.Combine(Path.GetTempPath(), "McpFindingsFormsTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);

        _serverManager = new ServerManager(configDir);
        _serverManager.AddServer(new ServerConnection { ServerName = ServerName, DisplayName = ServerName });
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    [Fact]
    public Task RootFact_FindsAKeyPastTheDefaultLimit_InAnyCase() => WithFindingsAsync(30, 300, async call =>
    {
        var root = await call("fact_key_029", false, null, false);

        var finding = Assert.Single(root.GetProperty("findings").EnumerateArray());
        Assert.Equal("FACT_KEY_029", finding.GetProperty("root_fact").GetProperty("key").GetString());
        Assert.Equal(1, root.GetProperty("total_finding_count").GetInt32());
        Assert.False(root.GetProperty("findings_truncated").GetBoolean());
        /* The run's other findings still show beside the one that matched. */
        Assert.NotEqual(0, finding.GetProperty("co_fired").GetArrayLength());

        var row = Assert.Single((await call("FACT_KEY_029", true, null, false)).GetProperty("findings").EnumerateArray());
        Assert.Equal("FACT_KEY_029", row.GetProperty("root_fact").GetString());
    });

    [Fact]
    public Task RootFact_ThatDidNotFire_AnswersEmpty_WithTheKeysThatDid() => WithFindingsAsync(30, 300, async call =>
    {
        var root = await call("FACT_KEY", false, null, false);

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal(
            Enumerable.Range(0, 30).Select(i => $"FACT_KEY_{i:000}"),
            root.GetProperty("hints").GetProperty("root_fact_keys").EnumerateArray().Select(k => k.GetString()));
    });

    [Fact]
    public Task Summary_ReturnsOneShortRowPerFinding_PastTheDefaultLimit() => WithFindingsAsync(30, 300, async call =>
    {
        var root = await call(null, true, null, false);

        var rows = root.GetProperty("findings").EnumerateArray().ToList();
        Assert.Equal(Enumerable.Range(0, 30).Select(i => $"FACT_KEY_{i:000}"), rows.Select(r => r.GetProperty("root_fact").GetString()));
        Assert.Equal("Headline of finding 0", rows[0].GetProperty("headline").GetString());
        Assert.Equal("Waits", rows[0].GetProperty("category_name").GetString());
        Assert.Equal(1, rows[0].GetProperty("occurrences").GetInt32());
        Assert.False(root.GetProperty("findings_truncated").GetBoolean());
        Assert.True(Encoding.UTF8.GetByteCount(root.GetRawText()) < 10_000);

        Assert.Equal(5, (await call(null, true, 5, false)).GetProperty("findings").GetArrayLength());
    });

    [Fact]
    public Task EveryForm_StaysUnderTheBudget_AndAccountsForEachFinding() => WithFindingsAsync(600, 3_000, async call =>
    {
        var full = await call(null, false, null, true);
        var left = full.GetProperty("findings_left_out").EnumerateArray().ToList();
        Assert.Equal(18, full.GetProperty("finding_count").GetInt32() + left.Count);
        Assert.NotEqual(0, full.GetProperty("finding_count").GetInt32());
        Assert.True(full.GetProperty("findings_truncated").GetBoolean());
        Assert.All(left, l => Assert.Equal(
            $"Headline of finding {int.Parse(l.GetProperty("root_fact").GetString()![^3..], System.Globalization.CultureInfo.InvariantCulture)}",
            l.GetProperty("headline").GetString()));

        foreach (var summary in new[] { true, false })
        {
            var all = await call(null, summary, 600, true);
            Assert.NotEqual(0, all.GetProperty("finding_count").GetInt32());
            Assert.Equal(600, all.GetProperty("finding_count").GetInt32()
                + all.GetProperty("findings_left_out").GetArrayLength() + all.GetProperty("findings_left_out_unnamed").GetInt32());
        }
    });

    /// <summary>Plants one run of <paramref name="count"/> findings, most severe first by number, and hands the body a call that checks the budget.</summary>
    private async Task WithFindingsAsync(int count, int proseLength, Func<Func<string?, bool, int?, bool, Task<JsonElement>>, Task> body)
    {
        var at = DateTime.UtcNow.AddHours(-1);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(_serverManager.GetAllServers().Single()));
        var prose = new string('p', proseLength);
        var planted = Enumerable.Range(0, count).Select(i => new AnalysisFinding
        {
            FindingId = 1_451_200 + i,
            AnalysisTime = at,
            ServerId = serverId,
            ServerName = ServerName,
            Severity = 9.0 - (i * 0.01),
            Confidence = 0.55,
            Category = "waits",
            StoryPath = $"FACT_KEY_{i:000}",
            StoryPathHash = $"AF14512_HASH_{i}",
            StoryText = FactAdvice.SerializeForStoryText(new AdviceBlock($"Headline of finding {i}", prose, prose)),
            RootFactKey = $"FACT_KEY_{i:000}",
            RootFactValue = 1.5,
            FactCount = 1,
            IncidentId = $"AF14512_INCIDENT_{i}",
        }).ToList();
        var context = new AnalysisContext { ServerId = serverId, ServerName = ServerName, TimeRangeStart = at.AddHours(-4), TimeRangeEnd = at };
        await new FindingStore(_duckDb).InsertFindingsAsync(planted, context);

        await body(async (rootFact, summary, limit, fullText) =>
        {
            var json = await McpAnalysisTools.GetAnalysisFindings(
                new AnalysisService(_duckDb), _serverManager, ServerName, limit: limit, full_text: fullText, root_fact: rootFact, summary: summary);
            var bytes = Encoding.UTF8.GetByteCount(json);
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"{bytes:N0} bytes is over the budget");
            return JsonDocument.Parse(json).RootElement;
        });
    }
}
