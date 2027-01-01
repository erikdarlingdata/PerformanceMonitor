/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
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
using ModelContextProtocol.Protocol;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12403: <c>get_slow_mcp_calls</c> keeps <c>slow_calls</c> plus <c>per_tool</c> under the 32,768-byte bar, fills <c>slow_calls</c> first,
/// and names what it left out in <c>budget_truncated</c> and <c>budget_note</c>.
/// </summary>
[Collection("app-logger-statics")]
public sealed class McpSlowCallsBudgetTests : IDisposable
{
    private const int Bar = 32 * 1024;

    private readonly string _tempDir;
    private readonly DuckDbInitializer _initializer;
    private readonly LocalDataService _data;

    public McpSlowCallsBudgetTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _initializer = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _data = new LocalDataService(_initializer);
    }

    public void Dispose()
    {
        _initializer.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* Best-effort cleanup */ }
    }

    [Fact]
    public async Task TwentySlowRowsWithLongPhaseTextAndManyTools_StayUnderTheBar_AndSayWhatWasLeftOut()
    {
        await _initializer.InitializeFromTemplateAsync();
        var recorder = new McpCallTimingRecorder(_data);
        await AddSlowRowsAsync(20, phaseChars: 700);
        FinishTools(recorder, 105);

        var json = await McpSlowCallTools.GetSlowReads(_data, recorder, 168, null, 20);

        Assert.True(Encoding.UTF8.GetByteCount(json) <= Bar, $"reply was {Encoding.UTF8.GetByteCount(json)} bytes");
        var root = JsonDocument.Parse(json).RootElement;
        var slowKept = root.GetProperty("slow_calls").GetArrayLength();
        var toolsKept = root.GetProperty("per_tool").GetArrayLength();
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(20, slowKept);
        Assert.InRange(toolsKept, 1, 104);
        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains($"{20 - slowKept} of 20 slow_calls rows", note, StringComparison.Ordinal);
        Assert.Contains($"{105 - toolsKept} of 105 per_tool entries", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFewRowsAndTools_AreAnsweredWhole_WithNoBudgetNote()
    {
        await _initializer.InitializeFromTemplateAsync();
        var recorder = new McpCallTimingRecorder(_data);
        await AddSlowRowsAsync(2, phaseChars: 700);
        FinishTools(recorder, 3);

        var json = await McpSlowCallTools.GetSlowReads(_data, recorder, 168, null, 20);

        var root = JsonDocument.Parse(json).RootElement;
        Assert.False(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("budget_note").ValueKind);
        Assert.Equal(2, root.GetProperty("slow_calls").GetArrayLength());
        Assert.Equal(3, root.GetProperty("per_tool").GetArrayLength());
    }

    [Fact]
    public async Task WhenPerToolIsCut_TheKeptEntriesAreTheOnesWithTheHighestMaxMs()
    {
        await _initializer.InitializeFromTemplateAsync();
        var recorder = new McpCallTimingRecorder(_data);
        await AddSlowRowsAsync(20, phaseChars: 700);
        /* The highest max_ms goes to the last names, so name order and slowest-first order disagree. */
        for (var i = 0; i < 105; i++) recorder.Add($"get_budget_tool_{i:000}", 10_000 + i * 10, slow: false, outcome: McpCallTimingRecorder.OutcomeOk);

        var json = await McpSlowCallTools.GetSlowReads(_data, recorder, 168, null, 20);

        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var kept = root.GetProperty("per_tool").EnumerateArray().Select(e => e.GetProperty("max_ms").GetInt64()).ToList();
        Assert.InRange(kept.Count, 1, 104);
        var expected = Enumerable.Range(0, 105).Select(i => 10_000L + i * 10).OrderByDescending(m => m).Take(kept.Count).ToList();
        Assert.Equal(expected, kept);
    }

    private async Task AddSlowRowsAsync(int count, int phaseChars)
    {
        for (var i = 0; i < count; i++)
        {
            await _data.RecordMcpSlowCallAsync(new McpSlowCall(
                DateTime.UtcNow.AddSeconds(-i), "get_object_usage", McpCallTimingRecorder.OutcomeOk, 3_000 + i, 5, null, null, null,
                20_000, 24, 400_000_000, 120_000_000, "process working set read at start and end",
                "Budget Server", 40, "chain", new string('p', phaseChars)));
        }
    }

    private static void FinishTools(McpCallTimingRecorder recorder, int tools)
    {
        for (var i = 0; i < tools; i++)
        {
            using var scope = recorder.Begin($"get_budget_tool_{i:000}", new Dictionary<string, JsonElement>());
            scope.Finish(McpCallTimingRecorder.OutcomeOk, new CallToolResult { Content = new List<ContentBlock> { new TextContentBlock { Text = "{}" } } });
        }
    }
}
