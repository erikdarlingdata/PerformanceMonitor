/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11243: <c>get_memory_pressure_events</c> and <c>get_default_trace_events</c> cap their events by count (<c>limit</c>), not by bytes,
/// so a default call over a week answered past the 32,768-byte response budget with no word of it. Each read now keeps whole events
/// that fit, says so in <c>budget_truncated</c> and <c>budget_note</c>, and keeps its own row-limit statement beside it. Darling's twins
/// are <c>DarlingEventListResponseBudgetLiveTests</c>.
/// </summary>
[Trait("Cost", "Slow")]
public sealed class McpEventListResponseBudgetTests : IDisposable
{
    private const string ServerName = "EventListBudgetServer";
    private const string AsOf = "2026-09-10T12:00:00Z";
    private static readonly DateTime Anchor = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public McpEventListResponseBudgetTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "McpEventListBudget_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);

        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seed.Dispose();
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private static DateTime Naive(DateTime instant) => DateTime.SpecifyKind(instant, DateTimeKind.Unspecified);

    private static DateTime ParseUtc(string text) =>
        DateTime.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal);

    /// <summary>#13456: the note's as_of keeps the fraction of the oldest event's time, so the next page starts at that event.</summary>
    [Fact]
    public async Task MemoryPressureEvents_TimesWithAFraction_TheNotesAsOfStartsAtTheOldestEventShown()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await _seed.ExecuteAsync(@"
INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system, memory_node_id)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL 60250 MILLISECOND), 'RESOURCE_MEMPHYSICAL_LOW', 3, 2, 64
FROM generate_series(1, 250) AS s(g)",
            1L, Naive(Anchor), _serverId, ServerName);
        _seed.Flush();

        async Task<JsonElement> Read(string asOf) =>
            JsonDocument.Parse(await McpMemoryTools.GetMemoryPressureEvents(new LocalDataService(_duckDb), _serverManager, ServerName, 168, as_of: asOf)).RootElement;

        var first = await Read(AsOf);
        var printed = System.Text.RegularExpressions.Regex.Match(first.GetProperty("budget_note").GetString()!, @"as_of to (\d[^\s,]*Z)");
        var next = await Read(printed.Groups[1].Value);
        Assert.Equal(first.GetProperty("oldest_returned_at").GetString(), next.GetProperty("newest_returned_at").GetString());
    }

    [Fact]
    public async Task MemoryPressureEvents_AWeekAtTheDefaultLimit_StaysInTheBudget_KeepsTheNewestEvents_AndSaysSo()
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* 250 samples a minute apart, newest at the anchor less one minute: more than the default 200 rows, and 200 of these rows are wider than the budget. */
        await _seed.ExecuteAsync(@"
INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system, memory_node_id)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL 1 MINUTE), 'RESOURCE_MEMPHYSICAL_LOW', 3, 2, 64
FROM generate_series(1, 250) AS s(g)",
            1L, Naive(Anchor), _serverId, ServerName);
        _seed.Flush();

        var text = await McpMemoryTools.GetMemoryPressureEvents(new LocalDataService(_duckDb), _serverManager, ServerName, 168, as_of: AsOf);

        Assert.True(Encoding.UTF8.GetByteCount(text) <= McpResponseBudget.DefaultBytes, $"reply was {Encoding.UTF8.GetByteCount(text)} bytes");
        var root = JsonDocument.Parse(text).RootElement;
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains("hours_back", note, StringComparison.Ordinal);
        Assert.Contains("limit", note, StringComparison.Ordinal);

        var events = root.GetProperty("events").EnumerateArray().ToList();
        Assert.InRange(events.Count, 1, 199);
        /* The newest event is kept and the list is still oldest first, so it is the last one. */
        Assert.Equal(Anchor.AddMinutes(-1), ParseUtc(events[^1].GetProperty("sample_time").GetString()!));
        Assert.Equal(events.Count, root.GetProperty("rows_returned").GetInt32());
        Assert.Equal(events.Count, root.GetProperty("events_returned").GetInt32());
        Assert.Equal(Anchor.AddMinutes(-1), ParseUtc(root.GetProperty("newest_returned_at").GetString()!));
        Assert.Equal(ParseUtc(events[0].GetProperty("sample_time").GetString()!), ParseUtc(root.GetProperty("oldest_returned_at").GetString()!));
        /* The row cap is its own statement and is still made, but once the budget cut the page it names the events kept, not the limit. */
        Assert.True(root.GetProperty("truncated").GetBoolean());
        Assert.Contains($"newest {events.Count} of 250", root.GetProperty("limit_note").GetString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// #11243: at the default limit the page is already over the budget, so raising <c>limit</c> cannot return more rows. The
    /// <c>limit_note</c> must not tell the reader to, and must not name the requested limit as the page size.
    /// </summary>
    [Fact]
    public async Task MemoryPressureEvents_AnOverBudgetPageAtTheDefaultLimit_DoesNotTellTheReaderToRaiseTheLimit()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await _seed.ExecuteAsync(@"
INSERT INTO memory_pressure_events (collection_id, collection_time, server_id, server_name, sample_time, memory_notification, memory_indicators_process, memory_indicators_system, memory_node_id)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL 1 MINUTE), 'RESOURCE_MEMPHYSICAL_LOW', 3, 2, 64
FROM generate_series(1, 250) AS s(g)",
            1L, Naive(Anchor), _serverId, ServerName);
        _seed.Flush();

        var text = await McpMemoryTools.GetMemoryPressureEvents(new LocalDataService(_duckDb), _serverManager, ServerName, 168, as_of: AsOf);

        var root = JsonDocument.Parse(text).RootElement;
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var limitNote = root.GetProperty("limit_note").GetString()!;
        Assert.DoesNotContain("Raise limit", limitNote, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("limit 200", limitNote, StringComparison.Ordinal);
        Assert.Contains($"newest {root.GetProperty("events_returned").GetInt32()} of 250", limitNote, StringComparison.Ordinal);
    }

    [Fact]
    public async Task DefaultTraceEvents_AWeekAtTheDefaultLimit_StaysInTheBudget_KeepsTheNewestEvents_AndSaysSo()
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* 150 events a minute apart, each with 600 characters of statement text: the default 100 are wider than the budget. */
        await _seed.ExecuteAsync(@"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, database_name, duration_us, text_data, event_sequence)
SELECT $1 + g, $2, $3, $4, $2 - (g * INTERVAL 1 MINUTE), 'Data File Auto Grow', 92, 'AppDb', 2000000, repeat('x', 600), g
FROM generate_series(1, 150) AS s(g)",
            1L, Naive(Anchor), _serverId, ServerName);
        _seed.Flush();

        var text = await McpDefaultTraceTools.GetDefaultTraceEvents(new LocalDataService(_duckDb), _serverManager, ServerName, 168, as_of: AsOf);

        Assert.True(Encoding.UTF8.GetByteCount(text) <= McpResponseBudget.DefaultBytes, $"reply was {Encoding.UTF8.GetByteCount(text)} bytes");
        var root = JsonDocument.Parse(text).RootElement;
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains("hours_back", note, StringComparison.Ordinal);
        Assert.Contains("limit", note, StringComparison.Ordinal);

        var events = root.GetProperty("events").EnumerateArray().ToList();
        Assert.InRange(events.Count, 1, 99);
        /* Newest first: the newest event is still the first one, and the oldest of the page are the ones left off. */
        Assert.Equal(Anchor.AddMinutes(-1), ParseUtc(events[0].GetProperty("event_time").GetString()!));
        Assert.Equal(events.Count, root.GetProperty("shown").GetInt32());
        /* The window's own counts are not the page's. */
        Assert.Equal(150, root.GetProperty("total_events").GetInt32());
    }
}
