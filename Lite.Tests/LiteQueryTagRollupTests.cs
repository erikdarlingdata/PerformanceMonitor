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
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Behaviour pins for the Lite resource-use-by-tag roll-up (#5992) against a real DuckDB, with <c>query_tag_map</c> seeded
/// directly. One test per behaviour in the issue's "Semantics to pin" list, plus the deadlock rule.
/// </summary>
public sealed class LiteQueryTagRollupTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerOne = 9101;
    private const int ServerTwo = 9102;
    private static readonly (int Id, string Name)[] Scope = [(ServerOne, "one"), (ServerTwo, "two")];

    private readonly LocalDataService _service;
    private readonly SharedDuckDbFixture _fixture;
    private long _nextId = 1_000_000;

    public LiteQueryTagRollupTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
        _service = new LocalDataService(fixture.DuckDb);
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var connection = _fixture.DuckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
        {
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = v });
        }

        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /* One clock for the whole test (#3676): every seeded stamp and the read window come from this instant. */
    private readonly DateTime _now = DateTime.UtcNow;

    private DateTime Ago(int minutes) => _now.AddMinutes(-minutes);

    private Task PlanAsync(int server, string hash, long cpuUs, long executions = 1) => ExecAsync(
        "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes) VALUES ($1, $2, $3, 'x', 'db1', $4, $5, $6, $6, 10, 1)",
        _nextId++, Ago(30), server, hash, executions, cpuUs);

    private Task MapAsync(int server, string kind, string key, int tagId) => ExecAsync(
        "INSERT INTO query_tag_map (server_id, key_kind, key, tag_id, source) VALUES ($1, $2, $3, $4, 'hand_hash')", server, kind, key, tagId);

    private Task DeadlockAsync(int server, params string[] apps) => ExecAsync(
        "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml, database_name) VALUES ($1, $2, $3, 'x', $2, $4, 'db1')",
        _nextId++, Ago(15), server,
        "<deadlock><process-list>" + string.Concat(apps.Select((a, i) => $"<process id=\"p{i}\" clientapp=\"{a}\" loginname=\"lg\" hostname=\"h\" currentdbname=\"db1\" />")) + "</process-list></deadlock>");

    private async Task<QueryTagRollupData> ReadAsync() =>
        await _service.GetQueryTagRollupDataAsync(Scope.Select(s => s.Id).ToList(), Ago(120), _now);

    private static Dictionary<string, object?> Plan(QueryTagRollupData data, IReadOnlyList<(int Id, string Name)> scope, bool all, int? tag = null) =>
        QueryTagRollup.Section(QueryTagRollupSection.PlanCache, data.Sections["plan_cache"], scope, all, data.Tags, tag, 25);

    private static double Fig(object? figures, string measure) => Convert.ToDouble(((Dictionary<string, object>)figures!)[measure], CultureInfo.InvariantCulture);

    private static Dictionary<string, object?> RowOf(Dictionary<string, object?> section, string tag) =>
        ((List<Dictionary<string, object?>>)section["tag_rows"]!).Single(r => (string)r["tag"]! == tag);

    [Fact]
    public async Task PlanCache_TwoKeysTaggedAndOneUntagged_GiveTheTagTheUntaggedRowAndTheirSum()
    {
        var a = await _service.CreateQueryTagAsync("A", null);
        await PlanAsync(ServerOne, "0x01", 4_000_000);
        await PlanAsync(ServerOne, "0x02", 2_000_000);
        await PlanAsync(ServerOne, "0x03", 1_000_000);
        await MapAsync(ServerOne, "hash", "0x01", a);
        await MapAsync(ServerOne, "hash", "0x02", a);

        var section = Plan(await ReadAsync(), [Scope[0]], all: false);

        Assert.Equal(6000, Fig(RowOf(section, "A")["own"], "cpu_ms"));
        Assert.Equal(1000, Fig(section["untagged"], "cpu_ms"));
        Assert.Equal(7000, Fig(section["total"], "cpu_ms"));
    }

    [Fact]
    public async Task AllServersView_ListsEachServerAndTotalsAcrossThem()
    {
        var a = await _service.CreateQueryTagAsync("A", null);
        await PlanAsync(ServerOne, "0x01", 4_000_000);
        await PlanAsync(ServerTwo, "0x01", 1_000_000);
        await MapAsync(ServerOne, "hash", "0x01", a);

        var section = Plan(await ReadAsync(), Scope, all: true);

        var servers = ((List<object>)section["servers"]!).Cast<Dictionary<string, object?>>().ToList();
        Assert.Equal(["one", "two"], servers.Select(s => (string)s["server"]!).ToArray());
        Assert.Equal(4000, Fig(RowOf(servers[0], "A")["own"], "cpu_ms"));
        /* A key tagged on one server is untagged on another. */
        Assert.Equal(1000, Fig(servers[1]["untagged"], "cpu_ms"));
        Assert.Equal(5000, Fig(section["fleet_total"], "cpu_ms"));
    }

    [Fact]
    public async Task ParentSubtreeFigure_IncludesTheChild_AndItsOwnFigureDoesNot()
    {
        var parent = await _service.CreateQueryTagAsync("Parent", null);
        var child = await _service.CreateQueryTagAsync("Child", parent);
        await PlanAsync(ServerOne, "0x01", 3_000_000);
        await PlanAsync(ServerOne, "0x02", 2_000_000);
        await MapAsync(ServerOne, "hash", "0x01", parent);
        await MapAsync(ServerOne, "hash", "0x02", child);

        var section = Plan(await ReadAsync(), [Scope[0]], all: false);

        Assert.Equal(3000, Fig(RowOf(section, "Parent")["own"], "cpu_ms"));
        Assert.Equal(5000, Fig(RowOf(section, "Parent")["subtree"], "cpu_ms"));
        Assert.Equal(2000, Fig(RowOf(section, "Child")["subtree"], "cpu_ms"));
        Assert.Equal(5000, Fig(section["total"], "cpu_ms"));
    }

    /// <summary>#12948: an empty section is an all-clear only for a server whose collector watched the window.</summary>
    [Fact]
    public async Task AnEmptyEventSection_SaysWhatWasWatched()
    {
        await _service.CreateQueryTagAsync("A", null);
        /* Server one watched every source. Server two: no plan cache run, the Query Store runs stopped, every procedure run failed, every blocked process report run failed, the snapshots stopped an hour ago, deadlocks never ran. */
        foreach (var (server, collector, status, newest) in new[]
        {
            (ServerOne, "blocked_process_report", "SUCCESS", 0), (ServerOne, "dmv_blocking_snapshot", "SUCCESS", 0), (ServerOne, "deadlocks", "SUCCESS", 0),
            (ServerOne, "query_stats", "SUCCESS", 0), (ServerOne, "query_store", "SUCCESS", 0), (ServerOne, "procedure_stats", "SUCCESS", 0),
            (ServerTwo, "query_store", "SUCCESS", 60), (ServerTwo, "procedure_stats", "ERROR", 0),
            (ServerTwo, "blocked_process_report", "ERROR", 0), (ServerTwo, "dmv_blocking_snapshot", "SUCCESS", 60),
        })
        {
            for (var minutes = newest; minutes <= 120; minutes += 5)
            {
                await ExecAsync(
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected) VALUES ($1, $2, 'x', $3, $4, $5, 0)",
                    _nextId++, server, collector, Ago(minutes), status);
            }
        }

        var data = await ReadAsync();
        var one = PerformanceMonitorLite.Helpers.QueryTagUsageView.Build(data, [Scope[1]], allServers: false, tagFilter: null).Tables;
        var all = PerformanceMonitorLite.Helpers.QueryTagUsageView.Build(data, Scope, allServers: true, tagFilter: null).Tables;
        foreach (var (name, quiet, status, starts) in new[]
        {
            ("plan_cache", "None in this time range.", "unavailable", "The query_stats collector did not run in this range"),
            ("query_store", "None in this time range.", "empty", "Only "),
            ("procedures", "None in this time range.", "unavailable", "The procedure_stats collector ran"),
            ("blocking_reports", "None in this time range.", "unavailable", "The blocked_process_report collector ran"),
            ("blocking_snapshots", "None in this time range.", "empty", "Only "),
            ("deadlocks", "None in this time range.", "unavailable", "The deadlocks collector did not run in this range"),
        })
        {
            var alone = one.Single(t => t.Section == name);
            Assert.Equal(status, alone.Status);
            Assert.StartsWith(starts, alone.Message, StringComparison.Ordinal);

            var shown = all.Where(t => t.Section == name).ToList();
            Assert.Equal(["empty", status, status], shown.Select(t => t.Status));
            Assert.Equal(quiet, shown[0].Message);
            Assert.StartsWith(starts, shown[1].Message, StringComparison.Ordinal);
            Assert.StartsWith("two: " + starts, shown[2].Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Deadlock_CountsOnceForEachTagAmongItsProcesses()
    {
        var a = await _service.CreateQueryTagAsync("A", null);
        var b = await _service.CreateQueryTagAsync("B", null);
        await DeadlockAsync(ServerOne, "appA", "appB", "appC");
        await MapAsync(ServerOne, "caller", QueryTagRollup.CallerKey("appA", "lg", "h", "db1"), a);
        await MapAsync(ServerOne, "caller", QueryTagRollup.CallerKey("appB", "lg", "h", "db1"), b);

        var data = await ReadAsync();
        var section = QueryTagRollup.DeadlockSection(data.Deadlocks, [Scope[0]], false, data.Tags, null, 25, data.ScanTruncated);

        Assert.Equal(1, Fig(RowOf(section, "A")["own"], "deadlocks"));
        Assert.Equal(1, Fig(RowOf(section, "B")["own"], "deadlocks"));
        Assert.Equal(1, Fig(section["untagged"], "deadlocks"));
        Assert.Equal(1, Fig(section["total"], "deadlocks"));
        Assert.Equal(3, Fig(section["total"], "processes"));
        Assert.Equal(false, section["rows_add_up_to_total"]);
    }

    /// <summary>
    /// The shared fixture: seeded plan-cache rows (hash, cpu microseconds, executions) with the map, and the figures both
    /// stores must answer. Darling's roll-up suite should seed the same rows and expect the same figures.
    /// </summary>
    public static readonly (string Hash, long CpuUs, long Executions, string? Tag)[] ParityRows =
    [
        ("0x01", 4_000_000, 2, "A"), ("0x02", 2_000_000, 3, "A"), ("0x03", 1_000_000, 5, null),
    ];

    public static readonly (string Tag, double OwnCpuMs, double OwnExecutions)[] ParityExpected =
        [("A", 6000, 5), ("untagged", 1000, 5)];

    [Fact]
    public async Task SharedFixture_LiteAnswersTheFixturesFigures()
    {
        var a = await _service.CreateQueryTagAsync("A", null);
        foreach (var row in ParityRows)
        {
            await PlanAsync(ServerOne, row.Hash, row.CpuUs, row.Executions);
            if (row.Tag is not null)
            {
                await MapAsync(ServerOne, "hash", row.Hash, a);
            }
        }

        var section = Plan(await ReadAsync(), [Scope[0]], all: false);

        foreach (var (tag, cpu, executions) in ParityExpected)
        {
            var figures = tag == "untagged" ? section["untagged"] : RowOf(section, tag)["own"];
            Assert.Equal(cpu, Fig(figures, "cpu_ms"));
            Assert.Equal(executions, Fig(figures, "executions"));
        }
    }
}
