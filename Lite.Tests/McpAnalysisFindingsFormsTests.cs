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
    public Task RootFact_ThatDidNotFire_NamesTheKeysThatDid_AndIsEmptyOnlyWhenTheRangeWasWatched() => WithFindingsAsync(30, 300, async call =>
    {
        foreach (var (key, status) in new[] { ("FACT_KEY", "unavailable"), (new string('k', 50_000), "unavailable"), ("FACT_KEY", "empty") })
        {
            if (status == "empty")
            {
                await PlantWaitRunAsync();
            }

            var root = await call(key, false, null, false);

            Assert.Equal(status, root.GetProperty("status").GetString());
            Assert.Equal(
                Enumerable.Range(0, 30).Select(i => $"FACT_KEY_{i:000}"),
                root.GetProperty("hints").GetProperty("root_fact_keys").EnumerateArray().Select(k => k.GetString()));
        }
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

    [Fact]
    public Task ThreeChainsOnOneRoot_TheNoteLeadsToEachOnesWholeCommand() => WithChainsAsync(
        [new("HASH_A", "I1", 1, 13), new("HASH_B", "I2", 1, 13), new("HASH_C", "I3", 1, 13)], async call =>
    {
        var byRoot = await call("DB_CONFIG", null, false, null, 24);
        Assert.True(byRoot.Bytes <= McpResponseBudget.DefaultBytes, $"{byRoot.Bytes:N0} bytes is over the budget");
        var note = byRoot.Root.GetProperty("findings_truncated_note").GetString()!;
        var whole = byRoot.Root.GetProperty("findings").EnumerateArray()
            .Where(f => f.GetProperty("remediation_command").ValueKind == JsonValueKind.String).Select(f => f.GetProperty("story_path_hash").GetString()!).ToList();
        var cut = new[] { "HASH_A", "HASH_B", "HASH_C" }.Except(whole).ToList();
        Assert.NotEmpty(cut);

        foreach (var hash in cut)
        {
            Assert.Contains(hash, note, StringComparison.Ordinal);
            var one = Assert.Single((await call(null, hash, false, null, 24)).Root.GetProperty("findings").EnumerateArray());
            Assert.Contains($"{hash}_DB_12", one.GetProperty("remediation_command").GetString(), StringComparison.Ordinal);
        }

        var rows = (await call("DB_CONFIG", null, true, null, 24)).Root.GetProperty("findings").EnumerateArray();
        Assert.Equal(new[] { "HASH_A", "HASH_B", "HASH_C" }, rows.Select(r => r.GetProperty("story_path_hash").GetString()));
    });

    [Fact]
    public Task TheOnlyMatchingFinding_ComesBackWhole_PastTheBudget() => WithChainsAsync(
        [new("HASH_A", "I1", 1, 40)], async call =>
    {
        var (root, bytes) = await call("DB_CONFIG", null, false, null, 24);

        Assert.True(bytes > McpResponseBudget.DefaultBytes, $"{bytes:N0} bytes does not test a finding over the budget");
        var finding = Assert.Single(root.GetProperty("findings").EnumerateArray());
        Assert.Contains("HASH_A_DB_39", finding.GetProperty("remediation_command").GetString(), StringComparison.Ordinal);
        Assert.False(root.GetProperty("findings_truncated").GetBoolean());
    });

    /// <summary>I2 fires only in the older run and I1 in both, so the call the note names reads two incidents of one run.</summary>
    [Fact]
    public Task TwoIncidentsOnOneHash_TheNoteLeadsToTheOlderOne() => WithChainsAsync(
        [new("HASH_A", "I1", 1, 20), new("HASH_A", "I1", 5, 20), new("HASH_A", "I2", 5, 20)], async call =>
    {
        var newest = (await call(null, "HASH_A", false, null, 24)).Root;
        var first = Assert.Single(newest.GetProperty("findings").EnumerateArray());
        Assert.Equal("I1", first.GetProperty("incident_id").GetString());
        Assert.Contains("HASH_A_DB_19", first.GetProperty("remediation_command").GetString(), StringComparison.Ordinal);
        var lastSeen = Assert.Single(newest.GetProperty("findings_left_out").EnumerateArray()).GetProperty("last_seen").GetString();
        Assert.Contains("hours_back=1", newest.GetProperty("findings_truncated_note").GetString(), StringComparison.Ordinal);

        var older = (await call(null, "HASH_A", false, lastSeen, 1)).Root;
        Assert.Equal(new[] { "I1", "I2" }, older.GetProperty("findings").EnumerateArray().Select(f => f.GetProperty("incident_id").GetString()).Order());
        Assert.All(older.GetProperty("findings").EnumerateArray(), f =>
            Assert.Contains("HASH_A_DB_19", f.GetProperty("remediation_command").GetString(), StringComparison.Ordinal));
        Assert.False(older.GetProperty("findings_truncated").GetBoolean());
    });

    /// <summary>One DB_CONFIG finding: <paramref name="Databases"/> RCSI targets make its command about 1 KB each.</summary>
    private sealed record Chain(string Hash, string Incident, int HoursAgo, int Databases);

    private static List<AnalysisFinding> FindingsOf(Chain[] chains, int serverId, DateTime now) => chains.Select((chain, i) => new AnalysisFinding
    {
        FindingId = 1_452_000 + i,
        AnalysisTime = now.AddHours(-chain.HoursAgo),
        ServerId = serverId,
        ServerName = ServerName,
        TimeRangeStart = now.AddHours(-chain.HoursAgo - 4),
        TimeRangeEnd = now.AddHours(-chain.HoursAgo),
        Severity = 9.0 - i,
        Confidence = 0.55,
        Category = "config",
        StoryPath = "DB_CONFIG",
        StoryPathHash = chain.Hash,
        StoryText = "planted",
        RootFactKey = "DB_CONFIG",
        RootFactValue = 1,
        FactCount = 1,
        IncidentId = chain.Incident,
        Remediation = new RemediationAction("DB_CONFIG", "set", [], RcsiTargets: Enumerable.Range(0, chain.Databases)
            .Select(d => new RcsiTarget($"{chain.Hash}_DB_{d}", new RcsiInactionFigures(50, 3, 70))).ToArray()),
    }).ToList();

    private async Task WithChainsAsync(
        Chain[] chains, Func<Func<string?, string?, bool, string?, int, Task<(JsonElement Root, int Bytes)>>, Task> body)
    {
        var context = new AnalysisContext { ServerId = ServerId, ServerName = ServerName };
        await new FindingStore(_duckDb).InsertFindingsAsync(FindingsOf(chains, ServerId, DateTime.UtcNow), context);

        await body(async (rootFact, hash, summary, asOf, hoursBack) =>
        {
            var json = await McpAnalysisTools.GetAnalysisFindings(
                new AnalysisService(_duckDb), _serverManager, ServerName, hoursBack, as_of: asOf, root_fact: rootFact, summary: summary, story_path_hash: hash);
            return (JsonDocument.Parse(json).RootElement, Encoding.UTF8.GetByteCount(json));
        });
    }

    private int ServerId => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(_serverManager.GetAllServers().Single()));

    private async Task PlantWaitRunAsync()
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var command = connection.CreateCommand();
        command.CommandText = $"""
            INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            VALUES (1, {ServerId}, '{ServerName}', 'wait_stats', TIMESTAMP '{DateTime.UtcNow.AddHours(-1):yyyy-MM-dd HH:mm:ss}', 5, 'SUCCESS', 1)
            """;
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>Plants one run of <paramref name="count"/> findings, most severe first by number, and hands the body a call that checks the budget.</summary>
    private async Task WithFindingsAsync(int count, int proseLength, Func<Func<string?, bool, int?, bool, Task<JsonElement>>, Task> body)
    {
        var at = DateTime.UtcNow.AddHours(-1);
        var prose = new string('p', proseLength);
        var planted = Enumerable.Range(0, count).Select(i => new AnalysisFinding
        {
            FindingId = 1_451_200 + i,
            AnalysisTime = at,
            ServerId = ServerId,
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
        var context = new AnalysisContext { ServerId = ServerId, ServerName = ServerName, TimeRangeStart = at.AddHours(-4), TimeRangeEnd = at };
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
