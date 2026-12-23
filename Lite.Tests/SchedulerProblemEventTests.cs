/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12885: the scheduler problem events in Scheduler Issues. Darling store twin: <c>SchedulerProblemEventLiveTests</c>.</summary>
public sealed class SchedulerProblemEventTests : IDisposable
{
    private const string ServerName = "SchedulerProblemServer";
    private const string AsOf = "2026-09-10T12:00:00Z";
    private static readonly DateTime Anchor = new(2026, 9, 10, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "SchedulerProblem_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;
    private PendingSeedSession? _seed;

    public void Dispose()
    {
        _seed?.Dispose();
        _duckDb?.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private static string Event(string name, DateTime at, string data) =>
        $@"<event name=""{name}"" timestamp=""{at:yyyy-MM-dd'T'HH:mm:ss.fff}Z"">{data}</event>";

    private static string Data(string name, string value) => $@"<data name=""{name}""><value>{value}</value></data>";

    private static string Sample(DateTime at, int sqlCpu) => Event(SystemHealthParser.SchedulerMonitorEvent, at,
        Data("process_utilization", sqlCpu.ToString()) + Data("system_idle", (99 - sqlCpu).ToString()) + Data("memory_utilization", "100"));

    [Theory]
    [InlineData("scheduler_monitor_deadlock_ring_buffer_recorded", "deadlocked schedulers")]
    [InlineData("scheduler_monitor_non_yielding_ring_buffer_recorded", "non-yielding scheduler")]
    [InlineData("scheduler_monitor_non_yielding_iocp_ring_buffer_recorded", "non-yielding IOCP listener")]
    [InlineData("scheduler_monitor_non_yielding_rm_ring_buffer_recorded", "non-yielding resource monitor")]
    [InlineData("scheduler_monitor_stalled_dispatcher_ring_buffer_recorded", "stalled dispatcher")]
    public void AProblemEvent_IsNamed_AndAlwaysSignificant(string eventName, string word)
    {
        var result = new SystemHealthParseResult();
        SystemHealthParser.ParseInto(eventName, Event(eventName, Anchor,
            Data("process_utilization", "0") + Data("system_idle", "100") + @"<data name=""opcode""><value>0</value><text>Begin</text></data>"), result);

        var record = Assert.Single(result.SchedulerIssues);
        Assert.Equal(word, record.Problem);
        Assert.Equal(word + " (begin)", record.ProblemLabel);
        Assert.True(SystemHealthSignificance.IsSignificant(record));
    }

    [Fact]
    public void AnUnsignedTimeAboveTheSignedRange_IsNegative()
    {
        var record = SystemHealthParser.ParseSchedulerIssue(Event(SystemHealthParser.NonYieldingSchedulerEvent, Anchor,
            Data("user_mode_time", "18446744073709541616") + Data("kernel_mode_time", "250000")))!;

        Assert.Equal(-1, record.UserModeTimeMs);
        Assert.Equal(25, record.KernelModeTimeMs);
    }

    [Fact]
    public void AProblemEventWithNoNodeOrScheduler_LeavesThemNull()
    {
        var record = SystemHealthParser.ParseSchedulerIssue(Event(SystemHealthParser.StalledDispatcherEvent, Anchor, ""))!;

        Assert.Equal("stalled dispatcher", record.ProblemLabel);
        Assert.Null(record.NodeId);
        Assert.Null(record.Scheduler);
    }

    [Fact]
    public async Task TheSchedulerIssuesRead_ListsAProblemWithABusySample_NewestFirst_AndNoQuietSample()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);
        var serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        serverManager.AddServer(server);
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        await _duckDb.InitializeFromTemplateAsync();

        var rows = new[]
        {
            (Hours: 3, Type: SystemHealthParser.SchedulerMonitorEvent, Xml: Sample(Anchor.AddHours(-3), 95)),
            (Hours: 2, Type: SystemHealthParser.DeadlockedSchedulersEvent,
                Xml: Event(SystemHealthParser.DeadlockedSchedulersEvent, Anchor.AddHours(-2), Data("node_id", "1") + Data("scheduler", "0x1A"))),
            (Hours: 1, Type: SystemHealthParser.SchedulerMonitorEvent, Xml: Sample(Anchor.AddHours(-1), 5)),
        };
        long id = 0;
        foreach (var row in rows)
        {
            var at = DateTime.SpecifyKind(Anchor.AddHours(-row.Hours), DateTimeKind.Unspecified);
            await _seed.ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)",
                new object?[] { ++id, at, serverId, ServerName, at, row.Type, row.Xml });
        }

        _seed.Flush();

        var root = JsonDocument.Parse(await McpHealthParserTools.GetSchedulerIssues(new LocalDataService(_duckDb), serverManager, ServerName, 24, 50, AsOf)).RootElement;

        var issues = root.GetProperty("issues").EnumerateArray().ToArray();
        Assert.Equal(2, issues.Length);
        Assert.Equal("deadlocked schedulers", issues[0].GetProperty("problem").GetString());
        Assert.Equal(1, issues[0].GetProperty("node_id").GetInt32());
        Assert.Equal("0x1A", issues[0].GetProperty("scheduler").GetString());
        Assert.Equal(95, issues[1].GetProperty("sql_cpu_utilization").GetInt32());
    }
}
