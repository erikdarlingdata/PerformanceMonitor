/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4966: where the data starts, on the nine <c>get_health_parser_*</c> tools. Each writes <c>effective_start</c>,
/// <c>window_truncated</c> and <c>truncation_note</c> right after <c>hours_back</c> on a data answer, and the same three keys under
/// <c>hints</c> on an <c>empty</c> one. The coverage is the <c>system_health_events</c> table's (events of EVERY type plus the
/// collector's logged runs), never one event type's first hit, and a first collection stores the ring buffer's history, so an event
/// can be older than the coverage: the notice names the earlier of the two. <c>unavailable</c> answers stay bare. Every window is
/// anchored by <c>as_of</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpHealthParserToolsWindowNoticeLiveTests
{
    private const string Collector = "system_health_events";
    private static readonly string[] HealthTables = ["system_health_events"];

    public enum HealthTool { SystemHealth, SevereErrors, IoIssues, SchedulerIssues, MemoryConditions, CpuTasks, MemoryBroker, MemoryNodeOom, SignificantWaits }

    private static string HealthName(string scenario) => "darling-mcp-health-notice-" + scenario;

    private static Task<string> CallHealthAsync(HealthTool tool, NpgsqlDataSource ds, string scenario, int hours, DateTime end, int limit = 50)
    {
        var name = HealthName(scenario);
        var asOf = WebDataStartNote.FormatWindowEnd(end);
        return tool switch
        {
            HealthTool.SystemHealth => DarlingMcpHealthParserTools.GetSystemHealth(ds, name, hours, limit, asOf),
            HealthTool.SevereErrors => DarlingMcpHealthParserTools.GetSevereErrors(ds, name, hours, limit, asOf),
            HealthTool.IoIssues => DarlingMcpHealthParserTools.GetIOIssues(ds, name, hours, limit, asOf),
            HealthTool.SchedulerIssues => DarlingMcpHealthParserTools.GetSchedulerIssues(ds, name, hours, limit, asOf),
            HealthTool.MemoryConditions => DarlingMcpHealthParserTools.GetMemoryConditions(ds, name, hours, limit, asOf),
            HealthTool.CpuTasks => DarlingMcpHealthParserTools.GetCPUTasks(ds, name, hours, limit, asOf),
            HealthTool.MemoryBroker => DarlingMcpHealthParserTools.GetMemoryBroker(ds, name, hours, limit, asOf),
            HealthTool.MemoryNodeOom => DarlingMcpHealthParserTools.GetMemoryNodeOOM(ds, name, hours, limit, asOf),
            _ => DarlingMcpHealthParserTools.GetSignificantWaits(ds, name, hours, limit, asOf),
        };
    }

    /// <summary>The event type a tool reads, a fixture that passes its significance gate, and the edit that makes a memory fixture one the gate keeps.</summary>
    private static (string EventType, string Fixture, bool Low) SourceOf(HealthTool tool) => tool switch
    {
        HealthTool.SystemHealth => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_system.xml", false),
        HealthTool.SevereErrors => (SystemHealthParser.ErrorReportedEvent, "error_reported.xml", false),
        HealthTool.IoIssues => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_io_subsystem.xml", false),
        HealthTool.SchedulerIssues => (SystemHealthParser.SchedulerMonitorEvent, "scheduler_monitor_high_sql_cpu.xml", false),
        HealthTool.MemoryConditions => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_resource.xml", true),
        HealthTool.CpuTasks => (SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_query_processing_warning.xml", false),
        HealthTool.MemoryBroker => (SystemHealthParser.MemoryBrokerEvent, "memory_broker.xml", true),
        HealthTool.MemoryNodeOom => (SystemHealthParser.MemoryNodeOomEvent, "memory_node_oom.xml", false),
        _ => (SystemHealthParser.WaitInfoEvent, "wait_info.xml", false),
    };

    /// <summary>A tool whose event type differs from <paramref name="tool"/>'s, so its window is empty beside a collector that IS read.</summary>
    private static HealthTool OtherTypeOf(HealthTool tool) =>
        tool is HealthTool.SignificantWaits or HealthTool.MemoryNodeOom ? HealthTool.SevereErrors : HealthTool.MemoryNodeOom;

    /// <summary>A gate-passing event of <paramref name="tool"/>'s type at <paramref name="eventTime"/>, stored by a collection at <paramref name="collectedAt"/>.</summary>
    private static Task SeedHealthEventAsync(NpgsqlConnection c, string scenario, HealthTool tool, DateTime eventTime, DateTime? collectedAt = null, string? brokerNotification = null)
    {
        var (eventType, fixture, low) = SourceOf(tool);
        var xml = System.IO.File.ReadAllText(System.IO.Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", fixture));
        if (low)
        {
            /* The memory-conditions fixture carries HIGH and the broker fixture STABLE; the gates keep LOW and SHRINK (#7466). */
            xml = tool == HealthTool.MemoryBroker
                ? xml.Replace(">STABLE<", ">" + (brokerNotification ?? "SHRINK") + "<", StringComparison.Ordinal)
                : xml.Replace("RESOURCE_MEMPHYSICAL_HIGH", "RESOURCE_MEMPHYSICAL_LOW", StringComparison.Ordinal);
        }

        /* The row's event time is the event's own timestamp, as a real capture has it; the read windows on the column. */
        xml = Regex.Replace(xml, "timestamp=\"[^\"]*\"", $"timestamp=\"{eventTime:yyyy-MM-dd'T'HH:mm:ss.fff}Z\"");
        if (brokerNotification == "unparseable")
            xml = "this is not xml";
        var name = HealthName(scenario);
        return DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectedAt ?? eventTime), ServerIdHelper.GetDeterministicHashCode(name), name,
            DarlingMcpTestData.Naive(eventTime), eventType, xml);
    }

    private static Task RunHealthAsync(string scenario, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionStringForNotices, [Collector], [HealthName(scenario)], HealthTables, body);

    private static string? ConnectionStringForNotices => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task SeedHealthServerAsync(NpgsqlConnection c, string scenario, DateTime created, DateTime? runsFrom, DateTime end) =>
        WindowFloorLiveHarness.SeedServerAsync(c, HealthName(scenario), created, Collector, runsFrom, 30, end, HealthTables, TestContext.Current.CancellationToken);

    private static void AssertTruncatedAt(JsonElement root, DateTime expected, DateTime windowStart)
    {
        Assert.True(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(McpHelpers.FormatEffectiveStart(expected), root.GetProperty("effective_start").GetString());
        Assert.Equal(DarlingMcpWindowNotice.Build(expected, windowStart, Collector).TruncationNote, root.GetProperty("truncation_note").GetString());
    }

    private static void AssertCovered(JsonElement root, DateTime windowStart)
    {
        Assert.False(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
        var effective = DateTime.Parse(root.GetProperty("effective_start").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
        Assert.InRange((effective - windowStart).TotalSeconds, 0, 120);
    }

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task CollectionStartsInsideTheWindow_ReportsTheFloor_AndTheNote_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("inside-" + tool, async (c, ds, end) =>
        {
            var floor = end.AddDays(-2);
            await SeedHealthServerAsync(c, "inside-" + tool, floor, floor, end);
            await SeedHealthEventAsync(c, "inside-" + tool, tool, floor);
            await SeedHealthEventAsync(c, "inside-" + tool, tool, end.AddDays(-1));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "inside-" + tool, 168, end));

            AssertTruncatedAt(root, floor, end.AddHours(-168));
        });

    /// <summary>
    /// #11243: a week of low-memory snapshots, each a full memory-manager report, ran past the 32,768-byte response budget with no word of it. The
    /// MCP tool keeps the newest whole events, newest first, and says so. event_count still counts every event in the window, shown counts the
    /// events the reply holds, and the note gives the as_of that reaches the events left off. Lite's twin is in
    /// <c>McpWindowNoticeSystemHealthToolTests</c>.
    /// </summary>
    [Fact]
    public async Task MemoryConditions_WeekOfEvents_IsHeldToTheResponseBudget_11243_AgainstDevPostgres() =>
        await RunHealthAsync("budget", async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "budget", end.AddDays(-30), end.AddDays(-8), end);
            const int seeded = 150;
            for (var i = 0; i < seeded; i++)
                await SeedHealthEventAsync(c, "budget", HealthTool.MemoryConditions, end.AddMinutes(-30 * (i + 1)));

            var text = await CallHealthAsync(HealthTool.MemoryConditions, ds, "budget", 168, end, limit: 200);
            var root = WindowFloorLiveHarness.Parse(text);

            Assert.True(System.Text.Encoding.UTF8.GetByteCount(text) <= 32_768);
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            Assert.Equal(seeded, root.GetProperty("event_count").GetInt32());
            var events = root.GetProperty("events");
            Assert.InRange(events.GetArrayLength(), 1, seeded - 1);
            /* #11943: the XE timestamp is UTC, and the reply ends it in Z. */
            Assert.EndsWith("Z", events[0].GetProperty("event_time").GetString()!, StringComparison.Ordinal);
            var first = DateTime.Parse(events[0].GetProperty("event_time").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal);
            Assert.InRange((first - end.AddMinutes(-30)).TotalSeconds, -1, 1);
            Assert.Equal(events.GetArrayLength(), root.GetProperty("shown").GetInt32());
            var note = root.GetProperty("budget_note").GetString()!;
            Assert.Contains("hours_back", note, StringComparison.Ordinal);
            Assert.Contains("limit", note, StringComparison.Ordinal);
            var oldestKept = DateTime.Parse(events[events.GetArrayLength() - 1].GetProperty("event_time").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal);
            Assert.Contains("as_of", note, StringComparison.Ordinal);
            Assert.Contains(oldestKept.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture), note, StringComparison.Ordinal);
        });

    /* #7466: the broker tool shows what the SHRINK gate filtered out. The counts come from the tool's own JSON on its real path,
       on the data reply and on the empty reply, and events_in_window is the raw number of stored broker events (a row that fails
       to shred still counts) on both. */
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MemoryBroker_Reply_CarriesNotificationCounts_AndTheRawEventCount_7466_AgainstDevPostgres(bool withShrink) =>
        await RunHealthAsync("brokercounts-" + withShrink, async (c, ds, end) =>
        {
            var scenario = "brokercounts-" + withShrink;
            await SeedHealthServerAsync(c, scenario, end.AddDays(-30), end.AddDays(-8), end);
            var minutes = 10;
            foreach (var n in withShrink ? new[] { "STABLE", "GROW", "GROW", "SHRINK", "unparseable" } : new[] { "STABLE", "GROW", "GROW", "unparseable" })
                await SeedHealthEventAsync(c, scenario, HealthTool.MemoryBroker, end.AddMinutes(-(minutes += 10)), brokerNotification: n);

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(HealthTool.MemoryBroker, ds, scenario, 168, end));

            if (!withShrink)
                Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.Equal(withShrink ? 5 : 4, root.GetProperty("events_in_window").GetInt32());
            var counts = root.GetProperty("notification_counts");
            Assert.Equal(2, counts.GetProperty("GROW").GetInt32());
            Assert.Equal(1, counts.GetProperty("STABLE").GetInt32());
            Assert.Equal(withShrink, counts.TryGetProperty("SHRINK", out var shrink) && shrink.GetInt32() == 1);
            if (withShrink)
                Assert.Equal(1, root.GetProperty("event_count").GetInt32());
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AQuietStart_RunsFromBeforeTheWindow_FirstEventTwoDaysIn_IsCovered_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("quiet-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "quiet-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "quiet-" + tool, tool, end.AddDays(-2));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "quiet-" + tool, 168, end));

            AssertCovered(root, end.AddHours(-168));
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ABackfilledEvent_OlderThanTheCoverage_NamesTheEventNotTheCoverage_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("backfill-" + tool, async (c, ds, end) =>
        {
            /* Collection began a day ago, and its first run stored the ring buffer's history: an event from three days ago. */
            var began = end.AddDays(-1);
            var backfilled = end.AddDays(-3);
            await SeedHealthServerAsync(c, "backfill-" + tool, began, began, end);
            await SeedHealthEventAsync(c, "backfill-" + tool, tool, backfilled, collectedAt: began);
            await SeedHealthEventAsync(c, "backfill-" + tool, tool, end.AddHours(-6));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "backfill-" + tool, 168, end));

            AssertTruncatedAt(root, backfilled, end.AddHours(-168));
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ASparseEventType_OnAnOldServer_UsesTheTablesCoverage_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("sparse-" + tool, async (c, ds, end) =>
        {
            /* An event of another type sits inside the window, two days before the first of this type, with no collector run logged:
               the table is covered from before the window whatever this type's first hit says, and a probe filtered to this type
               would not see the other type's event at all. */
            await SeedHealthServerAsync(c, "sparse-" + tool, end.AddDays(-30), null, end);
            await SeedHealthEventAsync(c, "sparse-" + tool, OtherTypeOf(tool), end.AddDays(-3));
            await SeedHealthEventAsync(c, "sparse-" + tool, tool, end.AddDays(-1));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "sparse-" + tool, 168, end));

            AssertCovered(root, end.AddHours(-168));
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AnEmptyAnswer_PastCoverage_CarriesTheKeysUnderHints_AndStaysTopLevelAround_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("empty-" + tool, async (c, ds, end) =>
        {
            /* The session IS read (an event of another type is stored), the server was added a day ago, and this type never fired. */
            var added = end.AddDays(-1);
            await SeedHealthServerAsync(c, "empty-" + tool, added, added, end);
            await SeedHealthEventAsync(c, "empty-" + tool, OtherTypeOf(tool), end.AddHours(-6));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "empty-" + tool, 168, end));

            Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.True(root.GetProperty("source_observed").GetBoolean());
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(added), hints.GetProperty("effective_start").GetString());
            Assert.False(root.TryGetProperty("window_truncated", out _));
        });

    /// <summary>
    /// #4966, rung 2 of the empty ladder (this type was captured before the window, none in it): a window cut at a start names
    /// effective_start, a window the store holds nothing in says nothing was read, and a covered window keeps "genuinely quiet".
    /// The first sentence (which type, which server, when the newest was stored) is kept on all three.
    /// </summary>
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AnEmptyAnswer_TheTypeSeenBeforeTheWindow_PicksTheCutVariantByTheNotice_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rung2-" + tool, async (c, ds, end) =>
        {
            var (eventType, _, _) = SourceOf(tool);
            var added = end.AddDays(-1);
            await SeedHealthServerAsync(c, "rung2-" + tool, added, added, end);
            await SeedHealthEventAsync(c, "rung2-" + tool, tool, end.AddDays(-20));

            var cut = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rung2-" + tool, 168, end));

            Assert.True(cut.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.Equal(McpHelpers.FormatEffectiveStart(added), cut.GetProperty("hints").GetProperty("effective_start").GetString());
            var message = cut.GetProperty("message").GetString()!;
            Assert.StartsWith($"No {eventType} events were captured for {HealthName("rung2-" + tool)} in the 168 hours ending at {end:yyyy-MM-dd HH:mm} UTC. This server has captured them before", message, StringComparison.Ordinal);
            Assert.EndsWith(" was watched, and nothing was found in it.", message, StringComparison.Ordinal);
            Assert.DoesNotContain("nothing happened in this window", message, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AnEmptyAnswer_TheTypeSeenBeforeTheWindow_NothingHeld_SaysNothingWasRead_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rung2none-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rung2none-" + tool, end.AddDays(-30), null, end);
            await SeedHealthEventAsync(c, "rung2none-" + tool, tool, end.AddDays(-20));

            var cut = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rung2none-" + tool, 168, end));

            Assert.True(cut.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, cut.GetProperty("hints").GetProperty("effective_start").ValueKind);
            Assert.Equal($"The {Collector} collector did not run in this range, so nothing was watched.", cut.GetProperty("message").GetString());
        });

    /* #6441, the Lite twin is McpWindowNoticeSystemHealthToolTests.ATruncatedRingBuffer_OnTheNewestRun_IsNotCalledQuiet: the same
       covered window as the test below, but the newest system_health run recorded a truncated ring buffer. Before the fix the
       answer was "genuinely quiet rather than blind" while the newest events sat on the server unread. */
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AnEmptyAnswer_AfterATruncatedRingBufferRun_IsNotCalledQuiet_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbtrunc-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbtrunc-" + tool, end.AddDays(-30), end.AddDays(-8), end.AddMinutes(-30));
            await SeedHealthEventAsync(c, "rbtrunc-" + tool, tool, end.AddDays(-20));
            var name = HealthName("rbtrunc-" + tool);
            await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0, 'ring_buffer_truncated=1 ring_buffer_events_hidden=773 newest_visible_event_age_s=19380')",
                CollectionIdGenerator.Next(), ServerIdHelper.GetDeterministicHashCode(name), name, Collector, DarlingMcpTestData.Naive(end));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbtrunc-" + tool, 168, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
            Assert.Contains("773 events are hidden", message, StringComparison.Ordinal);
            Assert.Contains("5 h 23 min old", message, StringComparison.Ordinal);
            Assert.DoesNotContain("nothing happened in this window", message, StringComparison.Ordinal);
            /* The page shows this line in the panel, and an empty strip holds about 110 characters. */
            Assert.InRange(root.GetProperty("hints").GetProperty("range_line").GetString()!.Length, 1, 110);
        });

    /// <summary>The note the collector itself writes for a truncated read: its own measurement labels through the same render the run's note takes.</summary>
    private static string CollectorWrittenTruncatedNote(long hidden)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "labels",
            CollectionTime = new DateTime(2026, 10, 22, 9, 30, 0, DateTimeKind.Utc),
            Deltas = null!,
            Target = new CollectorTargetInfo(),
        };
        context.Measure(RingBufferXml.TruncatedMeasurement, 1);
        context.Measure(RingBufferXml.EventsHiddenMeasurement, hidden);
        context.Measure(RingBufferXml.NewestVisibleAgeMeasurement, 19380);
        return CollectorMeasurementNote.Render(context.Measurements)!;
    }

    private static Task SeedTruncatedRunAsync(NpgsqlConnection c, string scenario, DateTime at, int hidden = 773, string? note = null)
    {
        var name = HealthName(scenario);
        return DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0, $6)",
            CollectionIdGenerator.Next(), ServerIdHelper.GetDeterministicHashCode(name), name, Collector, DarlingMcpTestData.Naive(at),
            note ?? $"ring_buffer_truncated=1 ring_buffer_events_hidden={hidden} newest_visible_event_age_s=19380");
    }

    private static string Minute(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + " UTC";

    /* #6827: the truncation check reads the runs INSIDE the read's window, not the collector's newest run. Four windows over
       the same seeded history (clean runs every 30 minutes for 8 days). Before the fix the first two were answered backwards
       (a replay of a truncated window said `empty`, a clean past window said `unavailable` because of today's run). */
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task TruncatedRunsInsideAPastWindow_WithACleanNewestRun_AreUnavailableAndNameTheStretch_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbpast-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbpast-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbpast-" + tool, tool, end.AddDays(-20));
            var pastEnd = end.AddDays(-3);
            await SeedTruncatedRunAsync(c, "rbpast-" + tool, pastEnd.AddHours(-5), hidden: 99);
            await SeedTruncatedRunAsync(c, "rbpast-" + tool, pastEnd.AddHours(-2), hidden: 240);

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbpast-" + tool, 24, pastEnd));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
            Assert.Contains("2 system_health collection runs that read events of this window", message, StringComparison.Ordinal);
            Assert.Contains("the first at " + Minute(pastEnd.AddHours(-5)), message, StringComparison.Ordinal);
            Assert.Contains("the last at " + Minute(pastEnd.AddHours(-2)), message, StringComparison.Ordinal);
            Assert.Contains("240 events are hidden", message, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ACleanPastWindow_WithATruncatedNewestRun_StaysEmpty_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbclean-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbclean-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbclean-" + tool, tool, end.AddDays(-20));
            /* A minute after the seeded clean run at `end`, so it is unambiguously the newest. */
            await SeedTruncatedRunAsync(c, "rbclean-" + tool, end.AddMinutes(1));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbclean-" + tool, 24, end.AddDays(-3)));

            Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.DoesNotContain("all-clear", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AWindowTruncatedOnlyInItsMiddle_IsUnavailable_AndNamesTheOneRun_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbmid-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbmid-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbmid-" + tool, tool, end.AddDays(-20));
            var middle = end.AddHours(-12);
            await SeedTruncatedRunAsync(c, "rbmid-" + tool, middle);

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbmid-" + tool, 24, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
            Assert.Contains("the system_health collection run at " + Minute(middle) + ", which read events of this window, reported that", message, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ACleanWindow_BesideTruncatedRunsJustOutsideIt_StaysEmpty_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbedge-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbedge-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbedge-" + tool, tool, end.AddDays(-20));
            await SeedTruncatedRunAsync(c, "rbedge-" + tool, end.AddHours(-25));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbedge-" + tool, 24, end));

            Assert.Equal("empty", root.GetProperty("status").GetString());
        });

    /* #6827: a truncated run hides events, and the hidden ones can fall in the window's last minutes. So the run just after an
       as_of window's end is asked too. A clean window whose FIRST later run is truncated is unavailable, and one whose only the
       SECOND later run is truncated stays empty (that run read nothing of this window's events). Clean runs every 30 minutes. */
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ACleanWindow_WhoseFirstRunAfterItsEndIsTruncated_IsUnavailable_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbnext-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbnext-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbnext-" + tool, tool, end.AddDays(-20));
            var pastEnd = end.AddDays(-3);
            var after = pastEnd.AddMinutes(10);
            await SeedTruncatedRunAsync(c, "rbnext-" + tool, after, hidden: 321);

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbnext-" + tool, 24, pastEnd));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
            Assert.Contains("the system_health collection run at " + Minute(after) + ", which read events of this window, reported that", message, StringComparison.Ordinal);
            Assert.Contains("321 events are hidden", message, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ACleanWindow_WhoseSecondRunAfterItsEndIsTruncated_StaysEmpty_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbnext2-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbnext2-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbnext2-" + tool, tool, end.AddDays(-20));
            var pastEnd = end.AddDays(-3);
            /* The seeded clean run at pastEnd + 30 min is the first after the end, so this one is the second. */
            await SeedTruncatedRunAsync(c, "rbnext2-" + tool, pastEnd.AddMinutes(45));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbnext2-" + tool, 24, pastEnd));

            Assert.Equal("empty", root.GetProperty("status").GetString());
        });

    /* #6827: the window read finds the note the collector WRITES, through the collector's own labels. A label renamed in the writer
       or the Common reader alone, or left as a literal in the SQL when the constant moves, and this window reads clean again. */
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ATruncatedRun_WrittenByTheCollectorsOwnLabels_IsFoundByTheWindowRead_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rblabel-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rblabel-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rblabel-" + tool, tool, end.AddDays(-20));
            await SeedTruncatedRunAsync(c, "rblabel-" + tool, end.AddHours(-12), note: CollectorWrittenTruncatedNote(hidden: 555));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rblabel-" + tool, 24, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Contains("555 events are hidden", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });

    /* #6827: a note can match the SQL's pre-filter and still not be a truncated note by TryParse (a value of 1x). The newest
       truncated-looking run is such a note here, and the older run in the window is a real one: it must still be named. */
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ANewestTruncatedLookingRunThatDoesNotParse_DoesNotHideAnOlderOneThatDoes_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbparse-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbparse-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rbparse-" + tool, tool, end.AddDays(-20));
            var older = end.AddHours(-12);
            await SeedTruncatedRunAsync(c, "rbparse-" + tool, older, hidden: 240);
            await SeedTruncatedRunAsync(c, "rbparse-" + tool, end.AddHours(-6), note: "ring_buffer_truncated=1x ring_buffer_events_hidden=9 newest_visible_event_age_s=60");

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbparse-" + tool, 24, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("the system_health collection run at " + Minute(older) + ", which read events of this window, reported that", message, StringComparison.Ordinal);
            Assert.Contains("240 events are hidden", message, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ARunWhoseNoteOnlyLooksTruncated_StaysEmpty_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rblook-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rblook-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rblook-" + tool, tool, end.AddDays(-20));
            await SeedTruncatedRunAsync(c, "rblook-" + tool, end.AddHours(-6), note: "ring_buffer_truncated=1x ring_buffer_events_hidden=9");
            await SeedTruncatedRunAsync(c, "rblook-" + tool, end.AddHours(-5), note: "old_ring_buffer_truncated=1 ring_buffer_events_hidden=9");

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rblook-" + tool, 24, end));

            Assert.Equal("empty", root.GetProperty("status").GetString());
        });

    /* #6827: the check now answers for the read's own window. A collector whose NEWEST run is truncated but sits before the
       window (stale, nothing since) used to be `unavailable` on that run. No run inside the window read its events and none
       after its end did, so it is `empty` with the cut-window claim: the window's own runs are the witness. */
    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AStaleCollector_WhoseNewestTruncatedRunIsBeforeTheWindow_IsEmptyAndSaysTheWindowIsCut_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rbstale-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbstale-" + tool, end.AddDays(-30), end.AddDays(-8), end.AddHours(-4));
            await SeedHealthEventAsync(c, "rbstale-" + tool, tool, end.AddDays(-20));
            await SeedTruncatedRunAsync(c, "rbstale-" + tool, end.AddHours(-3));
            /* #7167: the health-parser collector is the stale one here, not the server: another collector ran minutes ago, so the server is
               collecting and the empty read stays a window with a cut claim. With no run in the last 30 minutes the read would answer
               unavailable (offline) before the cut-window rule is reached. */
            await WindowFloorLiveHarness.SeedRunAsync(c, HealthName("rbstale-" + tool), "wait_stats", "SUCCESS", end.AddMinutes(-2), TestContext.Current.CancellationToken);

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rbstale-" + tool, 1, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.DoesNotContain("NOT an all-clear", message, StringComparison.Ordinal);
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean());
            Assert.Equal($"The {Collector} collector did not run in this range, so nothing was watched.", message);
        });

    /* #6650: events of the tool's type WERE read in the window and its gate dropped them. The truncation answer must say
       how many were read, not "No ... events were found" over a count of one or more. */
    [Fact]
    public async Task ATruncatedRingBufferRun_WithEventsReadButGatedOut_SaysHowManyWereRead_AgainstDevPostgres() =>
        await RunHealthAsync("rbtrunc-read", async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rbtrunc-read", end.AddDays(-30), end.AddDays(-8), end.AddMinutes(-30));
            var name = HealthName("rbtrunc-read");
            var (eventType, fixture, _) = SourceOf(HealthTool.MemoryBroker);
            var xml = System.IO.File.ReadAllText(System.IO.Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", fixture));
            await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddDays(-1)), ServerIdHelper.GetDeterministicHashCode(name), name,
                DarlingMcpTestData.Naive(end.AddDays(-1)), eventType, xml);
            await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0, 'ring_buffer_truncated=1 ring_buffer_events_hidden=773 newest_visible_event_age_s=19380')",
                CollectionIdGenerator.Next(), ServerIdHelper.GetDeterministicHashCode(name), name, Collector, DarlingMcpTestData.Naive(end));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(HealthTool.MemoryBroker, ds, "rbtrunc-read", 168, end));

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.StartsWith($"1 {eventType} event was read for {name}", message, StringComparison.Ordinal);
            Assert.DoesNotContain("events were found", message, StringComparison.Ordinal);
            Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
            Assert.Contains("773 events are hidden", message, StringComparison.Ordinal);
        });

    /* #6453: nothing of any type ever stored. The newest run read the live session through its event_file target and found
       nothing: a true negative, `empty`. A fallback to the ring buffer, a ring buffer read with no note and a newest run that
       was an ERROR keep `unavailable`, because the ring buffer path also records SUCCESS for a dead session. */
    [Theory]
    [InlineData(HealthTool.SystemHealth, "event_file_events=0", "SUCCESS", "empty")]
    [InlineData(HealthTool.SignificantWaits, "event_file_events=0", "SUCCESS", "empty")]
    [InlineData(HealthTool.SystemHealth, "event_file_fallback=1", "SUCCESS", "unavailable")]
    [InlineData(HealthTool.SystemHealth, "event_file_fallback=1 event_file_error=297", "SUCCESS", "unavailable")]
    [InlineData(HealthTool.SignificantWaits, "event_file_fallback=1", "SUCCESS", "unavailable")]
    [InlineData(HealthTool.SystemHealth, null, "SUCCESS", "unavailable")]
    [InlineData(HealthTool.SystemHealth, "event_file_events=0", "ERROR", "unavailable")]
    public async Task NothingEverStored_IsEmptyOnlyAfterAnEventFileRead_AgainstDevPostgres(HealthTool tool, string? note, string status, string expected)
    {
        var scenario = "efread-" + tool + "-" + (note ?? "none").Replace(' ', '_').Replace('=', '-') + "-" + status;
        await RunHealthAsync(scenario, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, scenario, end.AddDays(-30), end.AddDays(-8), end.AddMinutes(-30));
            var name = HealthName(scenario);
            await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, $4, $5, 12, $6, 0, $7)",
                CollectionIdGenerator.Next(), ServerIdHelper.GetDeterministicHashCode(name), name, Collector, DarlingMcpTestData.Naive(end), status, note);

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, scenario, 168, end));

            Assert.Equal(expected, root.GetProperty("status").GetString());
            Assert.Equal(expected == "empty", root.GetProperty("source_observed").GetBoolean());
            var message = root.GetProperty("message").GetString()!;
            if (expected == "empty")
            {
                Assert.Contains("true negative", message, StringComparison.Ordinal);
            }
            else
            {
                Assert.Contains("NOT an all-clear", message, StringComparison.Ordinal);
            }
        });
    }

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AnEmptyAnswer_TheTypeSeenBeforeTheWindow_OverACoveredWindow_KeepsGenuinelyQuiet_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("rung2cov-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "rung2cov-" + tool, end.AddDays(-30), end.AddDays(-8), end);
            await SeedHealthEventAsync(c, "rung2cov-" + tool, tool, end.AddDays(-20));

            var covered = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "rung2cov-" + tool, 168, end));

            Assert.False(covered.GetProperty("hints").GetProperty("window_truncated").GetBoolean());
            Assert.EndsWith(", so nothing happened in this window: widen hours_back to reach the most recent events.", covered.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AServerWithNoCollectionAtAll_StaysBare_NoKeysNoHints_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("none-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "none-" + tool, end.AddDays(-30), null, end);

            var json = await CallHealthAsync(tool, ds, "none-" + tool, 168, end);

            Assert.DoesNotContain("effective_start", json, StringComparison.Ordinal);
            Assert.DoesNotContain("window_truncated", json, StringComparison.Ordinal);
            Assert.DoesNotContain("\"hints\"", json, StringComparison.Ordinal);
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task ADataAnswer_CarriesTheKeysRightAfterHoursBack_AndALimitedPageKeepsThem_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("order-" + tool, async (c, ds, end) =>
        {
            var floor = end.AddDays(-2);
            await SeedHealthServerAsync(c, "order-" + tool, floor, floor, end);
            await SeedHealthEventAsync(c, "order-" + tool, tool, end.AddDays(-1));
            await SeedHealthEventAsync(c, "order-" + tool, tool, end.AddHours(-5));

            var json = await CallHealthAsync(tool, ds, "order-" + tool, 168, end, limit: 1);
            var root = WindowFloorLiveHarness.Parse(json);

            var names = root.EnumerateObject().Select(p => p.Name).ToList();
            Assert.Equal(["effective_start", "window_truncated", "truncation_note"], names.Skip(names.IndexOf("hours_back") + 1).Take(3));
            Assert.Equal(1, root.GetProperty("shown").GetInt32());
            Assert.True(root.GetProperty("window_truncated").GetBoolean());
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.IoIssues)]
    [InlineData(HealthTool.SchedulerIssues)]
    [InlineData(HealthTool.MemoryConditions)]
    [InlineData(HealthTool.CpuTasks)]
    [InlineData(HealthTool.MemoryBroker)]
    [InlineData(HealthTool.MemoryNodeOom)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task AShortWindow_WithRows_StartsNoProbe_AndAFailedProbe_CostsTheNoticeNotTheRows_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("probe-" + tool, async (c, ds, end) =>
        {
            await SeedHealthServerAsync(c, "probe-" + tool, end.AddDays(-30), end.AddDays(-30), end);
            await SeedHealthEventAsync(c, "probe-" + tool, tool, end.AddMinutes(-20));

            var probes = 0;
            DarlingMcpWindowNotice.TestOnlyProbe = () => { probes++; throw new TimeoutException("the probe's deadline passed"); };

            /* One hour, rows: no probe starts, so the throwing stand-in is never reached and the keys are present and covered. */
            var shortRoot = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "probe-" + tool, 1, end));
            Assert.Equal(0, probes);
            Assert.False(shortRoot.GetProperty("window_truncated").GetBoolean());

            /* A week: the probe runs and fails. The rows stay, the three keys go. */
            var failed = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "probe-" + tool, 168, end));
            Assert.Equal(1, probes);
            Assert.False(failed.TryGetProperty("effective_start", out _));
            Assert.False(failed.TryGetProperty("window_truncated", out _));
            Assert.False(failed.TryGetProperty("truncation_note", out _));
            Assert.True(failed.GetProperty("shown").GetInt32() >= 1);
        });

    [Fact]
    public async Task ALimitedPage_StillNamesTheEarliestEvent_OfEveryQualifyingRow_AgainstDevPostgres() =>
        await RunHealthAsync("page-cap", async (c, ds, end) =>
        {
            /* The read has no SQL cap, so the store reaches the backfilled event even though limit 1 returns only the newest row. */
            var began = end.AddDays(-1);
            var backfilled = end.AddDays(-3);
            await SeedHealthServerAsync(c, "page-cap", began, began, end);
            await SeedHealthEventAsync(c, "page-cap", HealthTool.SystemHealth, backfilled, collectedAt: began);
            await SeedHealthEventAsync(c, "page-cap", HealthTool.SystemHealth, end.AddHours(-6));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(HealthTool.SystemHealth, ds, "page-cap", 168, end, limit: 1));

            Assert.Equal(1, root.GetProperty("shown").GetInt32());
            Assert.Equal(2, root.GetProperty("total_entries").GetInt32());
            AssertTruncatedAt(root, backfilled, end.AddHours(-168));
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task NoCoverageInTheWindow_WithEventsLateInIt_NamesTheEarliestEvent_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("nofloor-late-" + tool, async (c, ds, end) =>
        {
            /* The server was registered, and its runs logged, only after as_of: the probe finds no coverage in the window, yet backfilled events sit in it. */
            var late = end.AddHours(-6);
            await WindowFloorLiveHarness.SeedServerAsync(c, HealthName("nofloor-late-" + tool), end.AddHours(1), Collector, end.AddHours(1), 30, end.AddHours(3), HealthTables, TestContext.Current.CancellationToken);
            await SeedHealthEventAsync(c, "nofloor-late-" + tool, tool, late, collectedAt: end.AddHours(1));
            await SeedHealthEventAsync(c, "nofloor-late-" + tool, tool, end.AddHours(-2), collectedAt: end.AddHours(1));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "nofloor-late-" + tool, 168, end));

            AssertTruncatedAt(root, late, end.AddHours(-168));
        });

    [Theory]
    [InlineData(HealthTool.SystemHealth)]
    [InlineData(HealthTool.SevereErrors)]
    [InlineData(HealthTool.SignificantWaits)]
    public async Task NoCoverageInTheWindow_WithAnEventNearTheWindowStart_IsCovered_AgainstDevPostgres(HealthTool tool) =>
        await RunHealthAsync("nofloor-near-" + tool, async (c, ds, end) =>
        {
            /* Same shape, but the earliest event is 30 minutes after the window start: within the 90-minute slack, so no notice. */
            await WindowFloorLiveHarness.SeedServerAsync(c, HealthName("nofloor-near-" + tool), end.AddHours(1), Collector, end.AddHours(1), 30, end.AddHours(3), HealthTables, TestContext.Current.CancellationToken);
            await SeedHealthEventAsync(c, "nofloor-near-" + tool, tool, end.AddHours(-168).AddMinutes(30), collectedAt: end.AddHours(1));
            await SeedHealthEventAsync(c, "nofloor-near-" + tool, tool, end.AddHours(-2), collectedAt: end.AddHours(1));

            var root = WindowFloorLiveHarness.Parse(await CallHealthAsync(tool, ds, "nofloor-near-" + tool, 168, end));

            Assert.False(root.GetProperty("window_truncated").GetBoolean());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
        });
}
