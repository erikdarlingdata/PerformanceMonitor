/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Collections.Generic;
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

/// <summary>#12885: the Scheduler Issues read over the store takes the problem events with the samples. Lite twin: <c>SchedulerProblemEventTests</c>.</summary>
[Collection("live-postgres")]
public sealed class SchedulerProblemEventLiveTests
{
    private const string Name = "darling-scheduler-problems";

    [Fact]
    public Task TheSchedulerIssuesRead_ListsAProblemWithABusySample_NewestFirst_AndNoQuietSample() =>
        WindowFloorLiveHarness.RunAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG"), ["system_health_events"], [Name],
            ["system_health_events", "server_properties"], async (c, ds, end) =>
        {
            var serverId = ServerIdHelper.GetDeterministicHashCode(Name);
            await WindowFloorLiveHarness.SeedServerAsync(c, Name, end.AddDays(-3), "system_health_events", end.AddDays(-2), 30, end.AddMinutes(-30),
                ["system_health_events", "server_properties"], TestContext.Current.CancellationToken);

            static string Event(string name, DateTime at, string data) =>
                $@"<event name=""{name}"" timestamp=""{at:yyyy-MM-dd'T'HH:mm:ss.fff}Z"">{data}</event>";
            static string Data(string name, string value) => $@"<data name=""{name}""><value>{value}</value></data>";
            string Sample(DateTime at, int sqlCpu) => Event(SystemHealthParser.SchedulerMonitorEvent, at,
                Data("process_utilization", sqlCpu.ToString()) + Data("system_idle", (99 - sqlCpu).ToString()) + Data("memory_utilization", "100"));

            var rows = new[]
            {
                (At: end.AddHours(-3), Type: SystemHealthParser.SchedulerMonitorEvent, Xml: Sample(end.AddHours(-3), 95)),
                (At: end.AddHours(-2), Type: SystemHealthParser.DeadlockedSchedulersEvent,
                    Xml: Event(SystemHealthParser.DeadlockedSchedulersEvent, end.AddHours(-2), Data("node_id", "1"))),
                (At: end.AddHours(-1), Type: SystemHealthParser.SchedulerMonitorEvent, Xml: Sample(end.AddHours(-1), 5)),
            };
            foreach (var row in rows)
            {
                await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken,
                    @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(row.At), serverId, Name, DarlingMcpTestData.Naive(row.At), row.Type, row.Xml);
            }

            var root = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetSchedulerIssues(ds, Name, 24, 50, WebDataStartNote.FormatWindowEnd(end))).RootElement;

            var issues = root.GetProperty("issues").EnumerateArray().ToArray();
            Assert.Equal(2, issues.Length);
            Assert.Equal("deadlocked schedulers", issues[0].GetProperty("problem").GetString());
            Assert.Equal(1, issues[0].GetProperty("node_id").GetInt32());
            Assert.Equal(95, issues[1].GetProperty("sql_cpu_utilization").GetInt32());
        });
}
