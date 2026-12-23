/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4966: where the data starts, on the nine <c>get_health_parser_*</c> tools. Each publishes <c>effective_start</c>,
/// <c>window_truncated</c> and <c>truncation_note</c> beside <c>hours_back</c> on a data answer, and the same three keys under
/// <c>hints</c> on an <c>empty</c> one, from the coverage probe (<see cref="LocalDataService.GetQueryWindowFloorAsync"/>) over
/// <c>v_system_health_events</c>. That is the earlier of the first stored event and the collector's first logged run inside
/// the window, both on <c>event_time</c>, the column the nine reads window on. It counts events of every type, because one
/// collector stores them all. None uses the event-time form (<c>McpQueryTools.EventWindowNoticeAsync</c>): the probe already
/// reads <c>event_time</c>, so a first-run backfill is named by the probe itself (see the backfill theory). An <c>unavailable</c>
/// answer keeps its shape. Every window is anchored at a fixed <c>as_of</c>, never the clock. Own
/// <see cref="DuckDbInitializer"/> per test, like <see cref="McpWindowNoticeConfigAndLogToolTests"/>.
/// </summary>
[Trait("Cost", "Slow")]
public sealed class McpWindowNoticeSystemHealthToolTests : IDisposable
{
    private const string ServerName = "SystemHealthNoticeServer";
    private const string Table = "system_health_events";
    private const string AsOf = "2026-09-10T12:00:00Z";
    private const int HoursBack = 168;
    private static readonly DateTime Anchor = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime WindowStart = Anchor.AddHours(-HoursBack);

    private readonly int _serverId;
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private readonly ServerManager _serverManager;
    private long _nextId = 1;

    /// <summary>The nine tools under test, in the order the source declares them.</summary>
    public enum Tool
    {
        SystemHealth,
        SevereErrors,
        IoIssues,
        SchedulerIssues,
        MemoryConditions,
        CpuTasks,
        MemoryBroker,
        MemoryNodeOom,
        SignificantWaits
    }

    public McpWindowNoticeSystemHealthToolTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "McpWindowNoticeSystemHealth_" + Guid.NewGuid().ToString("N")[..8]);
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

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement;

    private LocalDataService Service()
    {
        _seed.Flush();
        return new(_duckDb);
    }

    /* ───────────────────────── per-tool wiring ───────────────────────── */

    private Task<string> CallAsync(Tool tool, int hoursBack = HoursBack, int limit = 50, string? asOf = null)
    {
        var service = Service();
        asOf ??= AsOf;
        return tool switch
        {
            Tool.SystemHealth => McpHealthParserTools.GetSystemHealth(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.SevereErrors => McpHealthParserTools.GetSevereErrors(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.IoIssues => McpHealthParserTools.GetIOIssues(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.SchedulerIssues => McpHealthParserTools.GetSchedulerIssues(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.MemoryConditions => McpHealthParserTools.GetMemoryConditions(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.CpuTasks => McpHealthParserTools.GetCPUTasks(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.MemoryBroker => McpHealthParserTools.GetMemoryBroker(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.MemoryNodeOom => McpHealthParserTools.GetMemoryNodeOOM(service, _serverManager, ServerName, hoursBack, limit, asOf),
            Tool.SignificantWaits => McpHealthParserTools.GetSignificantWaits(service, _serverManager, ServerName, hoursBack, limit, asOf),
            _ => throw new ArgumentOutOfRangeException(nameof(tool))
        };
    }

    /// <summary>The event type the tool reads, and a fixture that passes its significance gate.</summary>
    private static (string EventType, string Fixture, string? Replace) SourceOf(Tool tool) => tool switch
    {
        Tool.SystemHealth => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_system.xml", null),
        Tool.SevereErrors => (SystemHealthParser.ErrorReportedEvent, "error_reported.xml", null),
        Tool.IoIssues => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_io_subsystem.xml", null),
        Tool.SchedulerIssues => (SystemHealthParser.SchedulerMonitorEvent, "scheduler_monitor_high_sql_cpu.xml", null),
        /* The memory-conditions fixture carries HIGH and the broker fixture STABLE, which the gates drop; LOW and SHRINK (#7466) are the ones they keep. */
        Tool.MemoryConditions => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_resource.xml", "LOW"),
        Tool.CpuTasks => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_query_processing_warning.xml", null),
        Tool.MemoryBroker => (SystemHealthParser.MemoryBrokerEvent, "memory_broker.xml", "SHRINK"),
        Tool.MemoryNodeOom => (SystemHealthParser.MemoryNodeOomEvent, "memory_node_oom.xml", null),
        Tool.SignificantWaits => (SystemHealthParser.WaitInfoEvent, "wait_info.xml", null),
        _ => throw new ArgumentOutOfRangeException(nameof(tool))
    };

    /// <summary>The key that counts the tool's rows before the <c>limit</c> cut.</summary>
    private static string CountKey(Tool tool) => tool switch
    {
        Tool.SystemHealth => "total_entries",
        Tool.SevereErrors => "error_count",
        Tool.IoIssues or Tool.SchedulerIssues => "issue_count",
        Tool.SignificantWaits => "wait_count",
        _ => "event_count"
    };

    /// <summary>An event of a different type than the tool reads, so the tool's window is empty beside a collector that IS read.</summary>
    private static Tool OtherTypeOf(Tool tool) => tool is Tool.SignificantWaits or Tool.MemoryNodeOom ? Tool.SevereErrors : Tool.MemoryNodeOom;

    private static string LoadFixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name));

    private Task SeedEventAsync(Tool tool, DateTime eventTime, DateTime? collectedAt = null, bool stampXml = false)
    {
        var (eventType, fixture, replace) = SourceOf(tool);
        var xml = LoadFixture(fixture);
        /* #11243: a read that serves the event's own timestamp from the XML (the row's event_time is the window column only) needs the XML to carry the seeded time. */
        if (stampXml)
            xml = System.Text.RegularExpressions.Regex.Replace(xml, "timestamp=\"[^\"]*\"", $"timestamp=\"{eventTime:yyyy-MM-dd'T'HH:mm:ss.fff}Z\"");
        if (replace is not null)
        {
            xml = tool == Tool.MemoryBroker
                ? xml.Replace(">STABLE<", ">" + replace + "<", StringComparison.Ordinal)
                : xml.Replace("RESOURCE_MEMPHYSICAL_HIGH", "RESOURCE_MEMPHYSICAL_" + replace, StringComparison.Ordinal);
        }

        return ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)",
            _nextId++, Naive(collectedAt ?? eventTime), _serverId, ServerName, Naive(eventTime), eventType, xml);
    }

    /// <summary>Two stretches of data: the first at <paramref name="first"/> (the data's start) and a later one a day before the anchor.</summary>
    private async Task SeedFirstAndLaterAsync(Tool tool, DateTime first)
    {
        await SeedEventAsync(tool, first);
        await SeedEventAsync(tool, Anchor.AddDays(-1));
    }

    /* ───────────────────────── a data answer ───────────────────────── */

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task CollectionStartsInsideTheWindow_ReportsTheFloor_AndTheNote(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var floor = Anchor.AddDays(-2);
        await SeedLogRunsAsync(floor, Anchor, everyMinutes: 30);
        await SeedFirstAndLaterAsync(tool, floor);

        var root = Root(await CallAsync(tool));

        AssertTruncatedAt(root, floor);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AQuietStart_CollectedFromBeforeTheWindow_FirstEventTwoDaysIn_IsCovered(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* The collector has run since before the window and stored nothing until two days in: a quiet server looks exactly like
           this, and a probe that read only the window's events would call it truncated. */
        await SeedLogRunsAsync(WindowStart.AddHours(-1), Anchor, everyMinutes: 30);
        await SeedEventAsync(tool, Anchor.AddDays(-2));

        var root = Root(await CallAsync(tool));

        AssertCovered(root, WindowStart);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ALateFirstEventOfThisType_OlderEventsOfAnotherType_NoRunsBeforeTheWindow_IsCovered(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* No collector run before the window; an event of another type sits before the window start, which proves the window is
           not the data's start even though the tool's own first event came a day before the anchor. */
        await SeedEventAsync(OtherTypeOf(tool), WindowStart.AddDays(-1));
        await SeedEventAsync(tool, Anchor.AddDays(-1));

        var root = Root(await CallAsync(tool));

        AssertCovered(root, WindowStart);
    }

    /// <summary>The three keys sit right after <c>hours_back</c>, in this order, on every tool.</summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ADataAnswer_CarriesTheKeysRightAfterHoursBack(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(Anchor.AddDays(-2), Anchor, everyMinutes: 30);
        await SeedFirstAndLaterAsync(tool, Anchor.AddDays(-2));

        var names = new List<string>();
        foreach (var property in Root(await CallAsync(tool)).EnumerateObject())
        {
            names.Add(property.Name);
        }

        var hoursBack = names.IndexOf("hours_back");
        Assert.True(hoursBack >= 0);
        Assert.Equal(new[] { "effective_start", "window_truncated", "truncation_note" }, names.GetRange(hoursBack + 1, 3));
    }

    /// <summary>A window of 90 minutes or less with rows starts no probe: covered at the requested start, not at the data.</summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AShortWindowWithRows_StartsNoProbe_AndIsCoveredAtTheRequestedStart(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddMinutes(-30));

        var root = Root(await CallAsync(tool, hoursBack: 1));

        AssertCovered(root, Anchor.AddHours(-1));
    }

    /// <summary>
    /// A capped page (<c>limit: 1</c> over at least two rows) sits next to a window floor: the page cut does not change the notice.
    /// All nine tools page on <c>limit</c>, newest first, and the oldest row is the one the cut drops.
    /// </summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ACappedPage_NextToAWindowFloor_LeavesTheNoticeUnchanged(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var floor = Anchor.AddDays(-2);
        await SeedLogRunsAsync(floor, Anchor, everyMinutes: 30);
        await SeedFirstAndLaterAsync(tool, floor);

        var root = Root(await CallAsync(tool, limit: 1));

        Assert.Equal(1, root.GetProperty("shown").GetInt32());
        Assert.True(root.GetProperty(CountKey(tool)).GetInt32() >= 2);
        AssertTruncatedAt(root, floor);
    }

    /// <summary>
    /// Why the event-time form is not used: the collector's first run stores events from before itself (an event is stamped
    /// with its own <c>event_time</c>, the run's <c>collection_time</c> is later), and the probe reads <c>event_time</c>. The first
    /// run is 100 minutes into the window (past the 90-minute slack), it stored an event from 30 minutes in, and the probe alone
    /// already names that event and calls the window covered. This holds for every tool because the nine share one relation.
    /// </summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEventOlderThanItsRun_FirstRunBackfill_NamesTheEvent_AndIsNotACut(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var firstRun = WindowStart.AddMinutes(100);
        var backfilled = WindowStart.AddMinutes(30);
        await SeedLogRunsAsync(firstRun, Anchor, everyMinutes: 30);
        await SeedEventAsync(tool, backfilled, collectedAt: firstRun);

        var root = Root(await CallAsync(tool));

        Assert.False(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
        var text = root.GetProperty("effective_start").GetString()!;
        Assert.EndsWith("Z", text, StringComparison.Ordinal);
        Assert.True(Math.Abs((ParseUtc(text) - backfilled).TotalSeconds) < 5, $"effective_start {text} should be the event {backfilled:o}");
        Assert.False(root.TryGetProperty("effective_hours_back", out _));
    }

    /* ───────────────────────── an empty answer says where the data starts too ───────────────────────── */

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_PastCoverage_CarriesTheFloorAndTheNote_UnderHints(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* The collector ran for two days of a 7-day ask and the session stored an event of another type: the session IS read, so
           the answer is a measured empty, and only the keys say the older five days were never read. */
        await SeedLogRunsAsync(Anchor.AddDays(-2), Anchor, everyMinutes: 30);
        await SeedEventAsync(OtherTypeOf(tool), Anchor.AddDays(-2));

        var root = Root(await CallAsync(tool));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.True(root.GetProperty("source_observed").GetBoolean());
        AssertTruncatedAt(root.GetProperty("hints"), Anchor.AddDays(-2));
    }

    /// <summary>Events of the tool's own type were captured and gated out (the first rung): still an empty answer, still the keys.</summary>
    [Theory]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_EventsCapturedButGatedOut_CarriesTheKeysUnderHints(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(Anchor.AddDays(-2), Anchor, everyMinutes: 30);
        /* An event of the tool's own type that its gate drops: the broker fixture's HIGH notification, or a wait under the duration floor. */
        var (eventType, fixture, _) = SourceOf(tool);
        var xml = LoadFixture(fixture);
        if (tool == Tool.SignificantWaits)
        {
            xml = xml.Replace("<data name=\"duration\"><value>1500</value>", "<data name=\"duration\"><value>10</value>", StringComparison.Ordinal);
        }

        await ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $2, $5, $6)",
            _nextId++, Naive(Anchor.AddDays(-1)), _serverId, ServerName, eventType, xml);

        var root = Root(await CallAsync(tool));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal(1, root.GetProperty("events_in_window").GetInt32());
        AssertTruncatedAt(root.GetProperty("hints"), Anchor.AddDays(-2));

        /* #4966: the window is cut, so the healthy-answer claim gives way to the cut sentence; the event count and the reason
           nothing qualified (the first sentence) are kept. */
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith("1 " + eventType + " event was captured for " + ServerName, message, StringComparison.Ordinal);
        Assert.EndsWith(". " + McpHelpers.CutWindowNothingMessage, message, StringComparison.Ordinal);
        Assert.DoesNotContain("healthy answer", message, StringComparison.Ordinal);
    }

    /// <summary>#4966: the same gated-out events over a window the collector covers from before its start keep the healthy-answer sentence.</summary>
    [Theory]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_EventsCapturedButGatedOut_OverACoveredWindow_KeepsTheHealthyAnswer(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(WindowStart.AddDays(-2), Anchor, everyMinutes: 30);
        var (eventType, fixture, _) = SourceOf(tool);
        var xml = LoadFixture(fixture);
        if (tool == Tool.SignificantWaits)
        {
            xml = xml.Replace("<data name=\"duration\"><value>1500</value>", "<data name=\"duration\"><value>10</value>", StringComparison.Ordinal);
        }

        await ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $2, $5, $6)",
            _nextId++, Naive(Anchor.AddDays(-1)), _serverId, ServerName, eventType, xml);

        var root = Root(await CallAsync(tool));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        AssertCovered(root.GetProperty("hints"), WindowStart);
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith("1 " + eventType + " event was captured for " + ServerName, message, StringComparison.Ordinal);
        Assert.EndsWith(". Events ARE being captured, so this is the healthy answer for this read rather than missing data.", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4966, rung 2 (this type was captured BEFORE the window, none in it): a window cut at a start names effective_start, a
    /// window the store holds nothing in says nothing was read, and a covered window keeps "genuinely quiet".
    /// </summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_TheTypeSeenBeforeTheWindow_PicksTheCutVariant_ByTheNotice(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var (eventType, _, _) = SourceOf(tool);

        /* Cut, with a start: the collector ran for two days of the seven, and this type's only stored event is from after the
           window's end (the read is anchored at a past as_of). An event stored BEFORE the window would itself be a row older
           than the start, which makes Lite's probe call the window covered, so that case reaches the covered text. */
        await SeedEventAsync(tool, Anchor.AddHours(2));
        await SeedLogRunsAsync(Anchor.AddDays(-2), Anchor, everyMinutes: 30);
        var cut = Root(await CallAsync(tool));
        AssertTruncatedAt(cut.GetProperty("hints"), Anchor.AddDays(-2));
        var cutMessage = cut.GetProperty("message").GetString()!;
        Assert.StartsWith("No " + eventType + " events were captured for " + ServerName, cutMessage, StringComparison.Ordinal);
        Assert.Contains("This server has captured them before", cutMessage, StringComparison.Ordinal);
        Assert.EndsWith(". " + McpHelpers.CutWindowNothingMessage, cutMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("nothing happened in this window", cutMessage, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_TheTypeSeenBeforeTheWindow_NoStartToName_SaysNothingWasRead(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var (eventType, _, _) = SourceOf(tool);
        await SeedEventAsync(tool, WindowStart.AddDays(-9));
        await SeedLogRunsAsync(WindowStart.AddDays(-9), WindowStart.AddDays(-8), everyMinutes: 60);
        /* #7167: another collector ran a minute ago, so the server is being collected and the empty window stays empty. */
        await SeedOtherCollectorRunAsync(DateTime.UtcNow.AddMinutes(-1));

        var root = Root(await CallAsync(tool));

        AssertNothingHeld(root.GetProperty("hints"));
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith("No " + eventType + " events were captured for " + ServerName, message, StringComparison.Ordinal);
        Assert.EndsWith(". " + McpHelpers.CutWindowNothingReadMessage, message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_TheTypeSeenBeforeTheWindow_OverACoveredWindow_KeepsGenuinelyQuiet(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, WindowStart.AddDays(-1));
        await SeedLogRunsAsync(WindowStart.AddDays(-2), Anchor, everyMinutes: 30);

        var root = Root(await CallAsync(tool));

        AssertCovered(root.GetProperty("hints"), WindowStart);
        Assert.EndsWith(", so nothing happened in this window: widen hours_back to reach the most recent events.", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /// <summary>The tool's type was captured before the window and not in it (the second rung): the keys say nothing in the window was read.</summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_TheStoreHoldsNothingIn_SaysNothingWasRead(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, WindowStart.AddDays(-9));
        await SeedLogRunsAsync(WindowStart.AddDays(-9), WindowStart.AddDays(-8), everyMinutes: 60);
        /* #7167: the server is being collected now (another collector ran a minute ago), so the empty window is this collector's
           alone and stays empty. A server with no successful run of any collector up to the window's end answers unavailable instead. */
        await SeedOtherCollectorRunAsync(DateTime.UtcNow.AddMinutes(-1));

        var root = Root(await CallAsync(tool));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        AssertNothingHeld(root.GetProperty("hints"));
    }

    /// <summary>An empty answer over a short window is probed too: the skip that is right beside rows is not a claim an empty answer can make.</summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyShortWindow_IsAlwaysProbed(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(OtherTypeOf(tool), WindowStart.AddDays(-9));

        var root = Root(await CallAsync(tool, hoursBack: 1));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        AssertNothingHeld(root.GetProperty("hints"));
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SevereErrors)]
    [InlineData(Tool.IoIssues)]
    [InlineData(Tool.SchedulerIssues)]
    [InlineData(Tool.MemoryConditions)]
    [InlineData(Tool.CpuTasks)]
    [InlineData(Tool.MemoryBroker)]
    [InlineData(Tool.MemoryNodeOom)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AnEmptyWindow_TheCollectorCoveredFromBeforeIt_SaysCovered(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(WindowStart.AddDays(-2), Anchor, everyMinutes: 30);
        await SeedEventAsync(OtherTypeOf(tool), WindowStart.AddDays(-1));

        var root = Root(await CallAsync(tool));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        AssertCovered(root.GetProperty("hints"), WindowStart);
    }

    /// <summary>A server whose session has NEVER been read is <c>unavailable</c>: that answer keeps its shape and carries no keys.</summary>
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ANeverCapturedServer_IsUnavailable_AndStaysBare(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();

        var root = Root(await CallAsync(tool));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.False(root.GetProperty("source_observed").GetBoolean());
        Assert.False(root.TryGetProperty("hints", out _));
        Assert.False(root.TryGetProperty("window_truncated", out _));
        Assert.False(root.TryGetProperty("effective_start", out _));
    }

    /* ───────────────────────── assertions ───────────────────────── */

    /// <summary>The store's data starts at <paramref name="floor"/>, later than the window asked for.</summary>
    private static void AssertTruncatedAt(JsonElement root, DateTime floor)
    {
        Assert.True(root.GetProperty("window_truncated").GetBoolean());
        var text = root.GetProperty("effective_start").GetString()!;
        Assert.EndsWith("Z", text, StringComparison.Ordinal);
        Assert.True(Math.Abs((ParseUtc(text) - floor).TotalSeconds) < 5,
            $"effective_start {text} should be the seeded floor {floor:o}");
        var note = root.GetProperty("truncation_note").GetString();
        Assert.NotNull(note);
        Assert.Contains($"raw {Table} retains", note, StringComparison.Ordinal);
        AssertNoReachKey(root);
    }

    /// <summary>An empty answer over a window the store holds no collection in: not covered, and no start to name.</summary>
    private static void AssertNothingHeld(JsonElement root)
    {
        Assert.True(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("effective_start").ValueKind);
        var note = root.GetProperty("truncation_note").GetString();
        Assert.NotNull(note);
        Assert.Contains($"holds no collection of {Table}", note, StringComparison.Ordinal);
        AssertNoReachKey(root);
    }

    /// <summary>The store held the whole window: the keys are present, false and null, at the requested start.</summary>
    private static void AssertCovered(JsonElement root, DateTime requestedStart)
    {
        Assert.False(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
        var text = root.GetProperty("effective_start").GetString()!;
        Assert.EndsWith("Z", text, StringComparison.Ordinal);
        Assert.True(Math.Abs((ParseUtc(text) - requestedStart).TotalMinutes) < 2,
            $"effective_start {text} should be the requested start {requestedStart:o}");
        AssertNoReachKey(root);
    }

    /// <summary>None of the nine writes a reach: the instant alone, as on the other window-floor payloads.</summary>
    private static void AssertNoReachKey(JsonElement root) =>
        Assert.False(root.TryGetProperty("effective_hours_back", out _));

    /* ───────────────────────── seeding ───────────────────────── */

    /* #5208: every seed statement joins one open transaction (PendingSeedSession) instead of committing on its own;
       Service() commits it before anything reads, so the code under test sees the same rows in the same order. */
    private Task ExecuteAsync(string sql, params object?[] values) => _seed.ExecuteAsync(sql, values);

    /// <summary>The system_health collector's runs in collection_log, every <paramref name="everyMinutes"/> minutes, whether or not it stored anything.</summary>
    /* #6441: the newest run found the ring buffer truncated. Before the fix every rung below answered as if the read could
       see everything: "healthy", "genuinely quiet rather than blind", or "the session IS being read". */
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ATruncatedRingBuffer_OnTheNewestRun_IsNotCalledQuiet(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, WindowStart.AddDays(-1));
        await SeedLogRunsAsync(WindowStart.AddDays(-2), Anchor.AddMinutes(-30), everyMinutes: 30);
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'system_health_events', $4, 12, 'SUCCESS', 0, 'ring_buffer_truncated=1 ring_buffer_events_hidden=773 newest_visible_event_age_s=19380')",
            _nextId++, _serverId, ServerName, Naive(Anchor));

        var root = Root(await CallAsync(tool));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
        Assert.Contains("773 events are hidden", message, StringComparison.Ordinal);
        Assert.Contains("5 h 23 min old", message, StringComparison.Ordinal);
        Assert.DoesNotContain("nothing happened in this window", message, StringComparison.Ordinal);
    }

    private Task SeedTruncatedRunAsync(DateTime at, int hidden = 773, string? note = null) => ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'system_health_events', $4, 12, 'SUCCESS', 0, $5)",
        _nextId++, _serverId, ServerName, Naive(at), note ?? $"ring_buffer_truncated=1 ring_buffer_events_hidden={hidden} newest_visible_event_age_s=19380");

    /// <summary>The note the collector itself writes for a truncated read: its own measurement labels through the same render the run's note takes.</summary>
    private static string CollectorWrittenTruncatedNote(long hidden)
    {
        var context = new PerformanceMonitor.Collectors.CollectorContext
        {
            ServerId = 1,
            ServerName = ServerName,
            CollectionTime = Anchor,
            Deltas = null!,
            Target = new PerformanceMonitor.Collectors.CollectorTargetInfo(),
        };
        context.Measure(PerformanceMonitor.Collectors.RingBufferXml.TruncatedMeasurement, 1);
        context.Measure(PerformanceMonitor.Collectors.RingBufferXml.EventsHiddenMeasurement, hidden);
        context.Measure(PerformanceMonitor.Collectors.RingBufferXml.NewestVisibleAgeMeasurement, 19380);
        return PerformanceMonitor.Collectors.CollectorMeasurementNote.Render(context.Measurements)!;
    }

    private static string Minute(DateTime at) => at.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture) + " UTC";

    private static string AsOfText(DateTime at) => at.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);

    /* #6827: the truncation check reads the runs INSIDE the read's window, not the collector's newest run. Before the fix a
       replay of a truncated window said `empty` and a clean past window said `unavailable` because of the newest run. */
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task TruncatedRunsInsideAPastWindow_WithACleanNewestRun_AreUnavailableAndNameTheStretch(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        var pastEnd = Anchor.AddDays(-3);
        await SeedTruncatedRunAsync(pastEnd.AddHours(-5), hidden: 99);
        await SeedTruncatedRunAsync(pastEnd.AddHours(-2), hidden: 240);

        var root = Root(await CallAsync(tool, hoursBack: 24, asOf: AsOfText(pastEnd)));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
        Assert.Contains("2 system_health collection runs that read events of this window", message, StringComparison.Ordinal);
        Assert.Contains("the first at " + Minute(pastEnd.AddHours(-5)), message, StringComparison.Ordinal);
        Assert.Contains("the last at " + Minute(pastEnd.AddHours(-2)), message, StringComparison.Ordinal);
        Assert.Contains("240 events are hidden", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ACleanPastWindow_WithATruncatedNewestRun_StaysEmpty(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor.AddMinutes(-30), everyMinutes: 30);
        await SeedTruncatedRunAsync(Anchor);

        var root = Root(await CallAsync(tool, hoursBack: 24, asOf: AsOfText(Anchor.AddDays(-3))));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.DoesNotContain("all-clear", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AWindowTruncatedOnlyInItsMiddle_IsUnavailable_AndNamesTheOneRun(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        var middle = Anchor.AddHours(-12);
        await SeedTruncatedRunAsync(middle);

        var root = Root(await CallAsync(tool, hoursBack: 24));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
        Assert.Contains("the system_health collection run at " + Minute(middle) + ", which read events of this window, reported that", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ACleanWindow_BesideATruncatedRunJustOutsideIt_StaysEmpty(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        await SeedTruncatedRunAsync(Anchor.AddHours(-25));

        var root = Root(await CallAsync(tool, hoursBack: 24));

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }

    /* #6827: a truncated run hides events, and the hidden ones can fall in the window's last minutes. So the run just after an
       as_of window's end is asked too. A clean window whose FIRST later run is truncated is unavailable, and one whose only
       the SECOND later run is truncated stays empty. Clean runs every 30 minutes. */
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ACleanWindow_WhoseFirstRunAfterItsEndIsTruncated_IsUnavailable(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        var pastEnd = Anchor.AddDays(-3);
        var after = pastEnd.AddMinutes(10);
        await SeedTruncatedRunAsync(after, hidden: 321);

        var root = Root(await CallAsync(tool, hoursBack: 24, asOf: AsOfText(pastEnd)));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
        Assert.Contains("the system_health collection run at " + Minute(after) + ", which read events of this window, reported that", message, StringComparison.Ordinal);
        Assert.Contains("321 events are hidden", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ACleanWindow_WhoseSecondRunAfterItsEndIsTruncated_StaysEmpty(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        var pastEnd = Anchor.AddDays(-3);
        /* The seeded clean run at pastEnd + 30 min is the first after the end, so this one is the second. */
        await SeedTruncatedRunAsync(pastEnd.AddMinutes(45));

        var root = Root(await CallAsync(tool, hoursBack: 24, asOf: AsOfText(pastEnd)));

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }

    /* #6827: the window read finds the note the collector WRITES, through the collector's own labels. A label renamed in the writer
       or the Common reader alone, or left as a literal in the SQL when the constant moves, and this window reads clean again. */
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ATruncatedRun_WrittenByTheCollectorsOwnLabels_IsFoundByTheWindowRead(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        await SeedTruncatedRunAsync(Anchor.AddHours(-12), note: CollectorWrittenTruncatedNote(hidden: 555));

        var root = Root(await CallAsync(tool, hoursBack: 24));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Contains("555 events are hidden", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /* #6827: a note can match the SQL's pre-filter and still not be a truncated note by TryParse (a value of 1x). The newest
       truncated-looking run is such a note here, and the older run in the window is a real one: it must still be named. */
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ANewestTruncatedLookingRunThatDoesNotParse_DoesNotHideAnOlderOneThatDoes(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        var older = Anchor.AddHours(-12);
        await SeedTruncatedRunAsync(older, hidden: 240);
        await SeedTruncatedRunAsync(Anchor.AddHours(-6), note: "ring_buffer_truncated=1x ring_buffer_events_hidden=9 newest_visible_event_age_s=60");

        var root = Root(await CallAsync(tool, hoursBack: 24));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("the system_health collection run at " + Minute(older) + ", which read events of this window, reported that", message, StringComparison.Ordinal);
        Assert.Contains("240 events are hidden", message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task ARunWhoseNoteOnlyLooksTruncated_StaysEmpty(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor, everyMinutes: 30);
        await SeedTruncatedRunAsync(Anchor.AddHours(-6), note: "ring_buffer_truncated=1x ring_buffer_events_hidden=9");
        await SeedTruncatedRunAsync(Anchor.AddHours(-5), note: "old_ring_buffer_truncated=1 ring_buffer_events_hidden=9");

        var root = Root(await CallAsync(tool, hoursBack: 24));

        Assert.Equal("empty", root.GetProperty("status").GetString());
    }

    /* #6827: the check now answers for the read's own window. A collector whose NEWEST run is truncated but sits before the
       window (stale, nothing since) used to be `unavailable` on that run. No run inside the window read its events and none
       after its end did, so it is `empty` with the cut-window claim: the window's own runs are the witness. */
    [Theory]
    [InlineData(Tool.SystemHealth)]
    [InlineData(Tool.SignificantWaits)]
    public async Task AStaleCollector_WhoseNewestTruncatedRunIsBeforeTheWindow_IsEmptyAndSaysTheWindowIsCut(Tool tool)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedEventAsync(tool, Anchor.AddDays(-20));
        await SeedLogRunsAsync(Anchor.AddDays(-9), Anchor.AddHours(-4), everyMinutes: 30);
        await SeedTruncatedRunAsync(Anchor.AddHours(-3));
        /* #7167: another collector ran a minute ago, so the server is being collected and the empty window stays empty. */
        await SeedOtherCollectorRunAsync(DateTime.UtcNow.AddMinutes(-1));

        var root = Root(await CallAsync(tool, hoursBack: 1));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.DoesNotContain("NOT an all-clear", message, StringComparison.Ordinal);
        var hints = root.GetProperty("hints");
        Assert.True(hints.GetProperty("window_truncated").GetBoolean());
        var start = hints.TryGetProperty("effective_start", out var e) && e.ValueKind == JsonValueKind.String ? e.GetString() : null;
        Assert.Contains(McpHelpers.CutWindowClaim(start), message, StringComparison.Ordinal);
    }

    /* #6650: events of the tool's type WERE read in the window and its gate dropped them. The truncation answer must say
       how many were read, not "No ... events were found" over a count of one or more. */
    [Fact]
    public async Task ATruncatedRingBuffer_WithEventsReadButGatedOut_SaysHowManyWereRead_NotThatNoneWereFound()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(Anchor.AddDays(-2), Anchor.AddMinutes(-30), everyMinutes: 30);
        var (eventType, fixture, _) = SourceOf(Tool.MemoryBroker);
        await ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $2, $5, $6)",
            _nextId++, Naive(Anchor.AddDays(-1)), _serverId, ServerName, eventType, LoadFixture(fixture));
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'system_health_events', $4, 12, 'SUCCESS', 0, 'ring_buffer_truncated=1 ring_buffer_events_hidden=773 newest_visible_event_age_s=19380')",
            _nextId++, _serverId, ServerName, Naive(Anchor));

        var root = Root(await CallAsync(Tool.MemoryBroker));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.StartsWith("1 " + eventType + " event was read for " + ServerName, message, StringComparison.Ordinal);
        Assert.DoesNotContain("events were found", message, StringComparison.Ordinal);
        Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
        Assert.Contains("773 events are hidden", message, StringComparison.Ordinal);
    }

    /* #6441, #6827: the truncated run is at WindowStart minus 3 days, outside the read's window, so the window read never asks
       it and the read keeps the quiet answer. It is not a clean newest run clearing the warning: a clean newest run does not
       clear a truncated run inside the window (TruncatedRunsInsideAPastWindow_WithACleanNewestRun_... above). */
    [Fact]
    public async Task ATruncatedOlderRun_ThenACleanNewestRun_KeepsTheQuietAnswer()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'system_health_events', $4, 12, 'SUCCESS', 0, 'ring_buffer_truncated=1 ring_buffer_events_hidden=773 newest_visible_event_age_s=19380')",
            _nextId++, _serverId, ServerName, Naive(WindowStart.AddDays(-3)));
        await SeedEventAsync(Tool.SignificantWaits, WindowStart.AddDays(-1));
        await SeedLogRunsAsync(WindowStart.AddDays(-2), Anchor, everyMinutes: 30);

        var root = Root(await CallAsync(Tool.SignificantWaits));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Contains("so nothing happened in this window", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
    }

    /* #6453: nothing of any type ever stored. The newest run read the live session through its event_file target and found
       nothing: a true negative, `empty`. A fallback to the ring buffer, a ring buffer read with no note, and a newest run
       that was an ERROR keep `unavailable`, because the ring buffer path also records SUCCESS for a dead session. */
    [Theory]
    [InlineData(Tool.SystemHealth, "event_file_events=0", "SUCCESS", "empty")]
    [InlineData(Tool.SignificantWaits, "event_file_events=0", "SUCCESS", "empty")]
    [InlineData(Tool.SystemHealth, "event_file_fallback=1", "SUCCESS", "unavailable")]
    [InlineData(Tool.SystemHealth, "event_file_fallback=1 event_file_error=297", "SUCCESS", "unavailable")]
    [InlineData(Tool.SignificantWaits, "event_file_fallback=1", "SUCCESS", "unavailable")]
    [InlineData(Tool.SystemHealth, null, "SUCCESS", "unavailable")]
    [InlineData(Tool.SystemHealth, "event_file_events=0", "ERROR", "unavailable")]
    public async Task NothingEverStored_IsEmptyOnlyAfterAnEventFileRead(Tool tool, string? note, string status, string expected)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'system_health_events', $4, 12, $5, 0, $6)",
            _nextId++, _serverId, ServerName, Naive(Anchor), status, note);
        /* #12948: the true negative needs the whole window watched, so the collector ran through it as well. */
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
SELECT $1 + row_number() OVER (), $2, $3, 'system_health_events', $4::TIMESTAMP - to_minutes(g.m * 5), 12, $5, 0, $6
FROM range(1, 2305) AS g(m)",
            _nextId, _serverId, ServerName, Naive(Anchor), status, note);
        _nextId += 10_000;

        var root = Root(await CallAsync(tool));

        Assert.Equal(expected, root.GetProperty("status").GetString());
        Assert.Equal(expected == "empty", root.GetProperty("source_observed").GetBoolean());
        if (expected == "empty")
        {
            Assert.Contains("true negative", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        }
        else
        {
            Assert.Contains("NOT an all-clear", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        }
    }

    /// <summary>One successful run of a collector the system_health reads do not use (#7167: it keeps the server collected, so an empty window stays empty).</summary>
    private async Task SeedOtherCollectorRunAsync(DateTime atUtc)
    {
        await ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'wait_stats', $4, 12, 'SUCCESS', 0)",
            _nextId, _serverId, ServerName, Naive(atUtc));
        _nextId += 100_000;
    }

    /* #7466: the broker tool shows what the SHRINK gate filtered out. The counts come from the tool's own JSON, on its real
       path, and events_in_window is the raw number of stored broker events (a row that fails to shred still counts), the
       same on the data reply and the empty reply, so the two paths agree. */
    private async Task SeedBrokerEventsAsync(params string[] notifications)
    {
        var (eventType, fixture, _) = SourceOf(Tool.MemoryBroker);
        var minutes = 10;
        foreach (var n in notifications)
        {
            var xml = n == "unparseable" ? "this is not xml" : LoadFixture(fixture).Replace(">STABLE<", ">" + n + "<", StringComparison.Ordinal);
            await ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)",
                _nextId++, Naive(Anchor.AddMinutes(-minutes)), _serverId, ServerName, Naive(Anchor.AddMinutes(-minutes)), eventType, xml);
            minutes += 10;
        }
    }

    [Fact]
    public async Task MemoryBroker_DataReply_CarriesNotificationCounts_AndTheRawEventCount_7466()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(WindowStart.AddHours(-1), Anchor, everyMinutes: 30);
        await SeedBrokerEventsAsync("STABLE", "GROW", "GROW", "SHRINK", "unparseable");

        var root = Root(await CallAsync(Tool.MemoryBroker));

        Assert.Equal(1, root.GetProperty("event_count").GetInt32());
        Assert.Equal(5, root.GetProperty("events_in_window").GetInt32());
        var counts = root.GetProperty("notification_counts");
        Assert.Equal(2, counts.GetProperty("GROW").GetInt32());
        Assert.Equal(1, counts.GetProperty("SHRINK").GetInt32());
        Assert.Equal(1, counts.GetProperty("STABLE").GetInt32());
    }

    /// <summary>
    /// #11243: a week of low-memory snapshots, each a full memory-manager report, ran past the 32,768-byte response budget with no word of it. The
    /// newest whole events are kept, newest first, and the reply says so. event_count still counts every event in the window, shown counts the
    /// events the reply holds, and the note gives the as_of that reaches the events left off. Darling's twin is in
    /// <c>DarlingMcpHealthParserToolsTests</c>.
    /// </summary>
    [Fact]
    public async Task MemoryConditions_WeekOfEvents_IsHeldToTheResponseBudget_11243()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(WindowStart, Anchor, everyMinutes: 30);
        const int seeded = 150;
        for (var i = 0; i < seeded; i++)
        {
            await SeedEventAsync(Tool.MemoryConditions, Anchor.AddMinutes(-30 * (i + 1)), stampXml: true);
        }

        var text = await CallAsync(Tool.MemoryConditions, HoursBack, limit: 200);
        var root = Root(text);

        Assert.True(System.Text.Encoding.UTF8.GetByteCount(text) <= 32_768);
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(seeded, root.GetProperty("event_count").GetInt32());
        var events = root.GetProperty("events");
        Assert.InRange(events.GetArrayLength(), 1, seeded - 1);
        Assert.Equal(Anchor.AddMinutes(-30), ParseUtc(events[0].GetProperty("event_time").GetString()!));
        Assert.Equal(events.GetArrayLength(), root.GetProperty("shown").GetInt32());
        var note = root.GetProperty("budget_note").GetString()!;
        Assert.Contains("hours_back", note, StringComparison.Ordinal);
        Assert.Contains("limit", note, StringComparison.Ordinal);
        var oldestKept = ParseUtc(events[events.GetArrayLength() - 1].GetProperty("event_time").GetString()!);
        Assert.Contains("as_of", note, StringComparison.Ordinal);
        Assert.Contains(oldestKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture), note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task MemoryBroker_EmptyReply_CarriesNotificationCounts_AndTheSameRawEventCount_7466()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedLogRunsAsync(WindowStart.AddHours(-1), Anchor, everyMinutes: 30);
        await SeedBrokerEventsAsync("STABLE", "GROW", "GROW", "unparseable");

        var root = Root(await CallAsync(Tool.MemoryBroker));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal(4, root.GetProperty("events_in_window").GetInt32());
        var counts = root.GetProperty("notification_counts");
        Assert.Equal(2, counts.GetProperty("GROW").GetInt32());
        Assert.Equal(1, counts.GetProperty("STABLE").GetInt32());
        Assert.False(counts.TryGetProperty("SHRINK", out _));
    }

    private async Task SeedLogRunsAsync(DateTime firstUtc, DateTime lastUtc, int everyMinutes)
    {
        await ExecuteAsync($@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $1 + row_number() OVER (), $2, $3, 'system_health_events', g.t, 12, 'SUCCESS', 0
FROM generate_series($4::TIMESTAMP, $5::TIMESTAMP, INTERVAL {everyMinutes} MINUTE) AS g(t)",
            _nextId, _serverId, ServerName, Naive(firstUtc), Naive(lastUtc));
        _nextId += 100_000;
    }
}
