/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
/// #5633 items 3, 19 and 9 on Lite. An empty read must say WHY from the collector's own <c>collection_log</c> history:
/// the "two cycles" reason only while <c>procedure_stats</c> is new, "no trace flag is enabled" when the
/// <c>trace_flags</c> collector ran and stored nothing, and a configured 0 beside an in-use 16 for
/// <c>min server memory (MB)</c> is a match. Each fails on the old shape: the old procedure text was returned for every
/// empty page, the old trace-flag text claimed too few snapshots whatever the log said, and the old match flag was plain
/// equality.
/// </summary>
public sealed class CollectorRunEmptyReasonTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "LiteCollectorRunReason";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextLogId = 1_000_000;

    public CollectorRunEmptyReasonTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-runreason-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    private static string Field(string json, string name) =>
        JsonDocument.Parse(json).RootElement.GetProperty(name).GetString()!;

    private async Task LogRunAsync(string collector, DateTime at, int rows, string status = "SUCCESS")
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextLogId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = at });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = rows });
        await cmd.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task EmptyProcedures_OnANewCollector_KeepTheTwoCyclesReason()
    {
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddMinutes(-5), 0);
        var service = new LocalDataService(_duckDb);

        var json = await McpQueryTools.GetTopProceduresByCpu(service, _serverManager, ServerName);

        Assert.Equal("unavailable", Field(json, "status"));
        Assert.Contains("two collection cycles", Field(json, "message"), StringComparison.Ordinal);
    }

    [Fact]
    public async Task EmptyProcedures_AfterTheCollectorHasRun_SaysNoProcedureExecuted()
    {
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddMinutes(-40), 0);
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddMinutes(-25), 0);
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddMinutes(-10), 0);
        var service = new LocalDataService(_duckDb);

        var json = await McpQueryTools.GetTopProceduresByCpu(service, _serverManager, ServerName);

        Assert.Equal("empty", Field(json, "status"));
        var message = Field(json, "message");
        Assert.Contains("No procedure executed", message, StringComparison.Ordinal);
        Assert.DoesNotContain("two collection cycles", message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task EmptyProcedures_WithRunsOnlyOutsideTheWindow_AreAGapNotAnAllClear()
    {
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddHours(-30), 0);
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddHours(-29), 0);
        var service = new LocalDataService(_duckDb);

        var json = await McpQueryTools.GetTopProceduresByCpu(service, _serverManager, ServerName, hours_back: 1);

        Assert.Equal("unavailable", Field(json, "status"));
        Assert.Contains("no successful run in the last 1h", Field(json, "message"), StringComparison.Ordinal);
    }

    /// <summary>#7459: "empty" means somebody looked. A trace_flags collector with no successful run answers unavailable, not the old
    /// "none enabled, or the config collector has not run yet" under an empty status.</summary>
    [Fact]
    public async Task TraceFlags_WithNoSuccessfulRun_IsUnavailable_NotEmpty()
    {
        var service = new LocalDataService(_duckDb);

        var json = await McpConfigTools.GetTraceFlags(service, _serverManager, ServerName);

        Assert.Equal("unavailable", Field(json, "status"));
        Assert.Contains("has not completed a run yet", Field(json, "message"), StringComparison.Ordinal);
    }

    /// <summary>#7459, through the real tool: a good running_jobs run that found no job is empty and states that run's time. The old last
    /// fallback answered empty and hedged that the collector may not have run.</summary>
    [Fact]
    public async Task RunningJobs_AfterAGoodRunWithNoRows_IsEmpty_AsOfThatRun()
    {
        await LogRunAsync("running_jobs", DateTime.UtcNow.AddMinutes(-1), 0);
        var service = new LocalDataService(_duckDb);

        var json = await McpJobTools.GetRunningJobs(service, _serverManager, ServerName);

        Assert.Equal("empty", Field(json, "status"));
        Assert.Contains("as of the running_jobs collector's latest successful run (", Field(json, "message"), StringComparison.Ordinal);
        Assert.DoesNotContain("has not run yet", Field(json, "message"), StringComparison.Ordinal);
    }

    /// <summary>#7459: no running_jobs run on record means nobody looked, so unavailable.</summary>
    [Fact]
    public async Task RunningJobs_WithNoRunOnRecord_IsUnavailable_NotEmpty()
    {
        var service = new LocalDataService(_duckDb);

        var json = await McpJobTools.GetRunningJobs(service, _serverManager, ServerName);

        Assert.Equal("unavailable", Field(json, "status"));
        Assert.Contains("has not completed a run yet", Field(json, "message"), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TraceFlags_AfterARunThatFoundNone_SayNoFlagIsEnabled()
    {
        await LogRunAsync("trace_flags", DateTime.UtcNow.AddMinutes(-20), 0);
        var service = new LocalDataService(_duckDb);

        var current = await McpConfigTools.GetTraceFlags(service, _serverManager, ServerName);
        var changes = await McpConfigHistoryTools.GetTraceFlagChanges(service, _serverManager, ServerName);

        foreach (var json in new[] { current, changes })
        {
            Assert.Equal("empty", Field(json, "status"));
            Assert.Contains("No trace flags are enabled as of", Field(json, "message"), StringComparison.Ordinal);
        }
    }

    /// <summary>#8464: a server whose only collector runs have failed is offline, whatever its registration's age. The answer is
    /// <c>unavailable</c>: the sentence that names the failing collectors comes first, and the read's own message follows it.
    /// A server with no run at all keeps the tools' own answers.</summary>
    [Fact]
    public async Task TraceFlagChanges_WithNoSuccessfulRun_IsOffline_WithTheCollectorsFailLead()
    {
        await LogRunAsync("trace_flags", DateTime.UtcNow.AddMinutes(-20), 0, status: "ERROR");
        var service = new LocalDataService(_duckDb);

        var changes = await McpConfigHistoryTools.GetTraceFlagChanges(service, _serverManager, ServerName);

        Assert.Equal("unavailable", Field(changes, "status"));
        var parts = Field(changes, "message").Split(McpHelpers.ReadAnsweredOpening);
        Assert.Equal(2, parts.Length);
        Assert.StartsWith(ServerName + " is offline: its collectors run and every collection fails", parts[0], StringComparison.Ordinal);
        Assert.StartsWith("No trace flag changes detected", parts[1], StringComparison.Ordinal);
        Assert.Contains("at least two snapshots", parts[1], StringComparison.Ordinal);
    }

    [Fact]
    public async Task TraceFlagChanges_AsOfBeforeTheOnlyRun_AnswersAsOfThen_NotAsOfNow()
    {
        /* #5633 review: the empty reason came from the newest successful run EVER, so an as_of call before the collector had run said
           "No trace flags are enabled" on the strength of a run that had not happened yet. */
        await LogRunAsync("trace_flags", DateTime.UtcNow.AddMinutes(-20), 0);
        var service = new LocalDataService(_duckDb);

        var asOfThen = await McpConfigHistoryTools.GetTraceFlagChanges(service, _serverManager, ServerName, as_of: DateTime.UtcNow.AddHours(-3).ToString("o"));
        var now = await McpConfigHistoryTools.GetTraceFlagChanges(service, _serverManager, ServerName);

        /* #13036: no run is logged at or before that range, so the answer says only that. */
        Assert.Contains("cannot show", Field(asOfThen, "message"));
        Assert.DoesNotContain("No trace flags are enabled", Field(asOfThen, "message"), StringComparison.Ordinal);
        Assert.Contains("No trace flags are enabled", Field(now, "message"));
    }

    [Fact]
    public async Task CollectorRunFacts_WithAnAnchor_IgnoreRunsAfterIt()
    {
        var anchor = DateTime.UtcNow.AddHours(-3);
        await LogRunAsync("procedure_stats", anchor.AddMinutes(-30), 2);
        await LogRunAsync("procedure_stats", anchor.AddMinutes(-10), 0);
        await LogRunAsync("procedure_stats", DateTime.UtcNow.AddMinutes(-5), 9);
        var service = new LocalDataService(_duckDb);

        var anchored = await service.GetCollectorRunFactsAsync(_serverId, "procedure_stats", asOfUtc: anchor);
        var live = await service.GetCollectorRunFactsAsync(_serverId, "procedure_stats");

        Assert.Equal(2, anchored.SuccessfulRuns);
        Assert.Equal(0, anchored.LastSuccessRows);
        Assert.True(anchored.LastSuccessUtc < DateTime.UtcNow.AddHours(-2));
        Assert.Equal(9, live.LastSuccessRows);
    }

    [Theory]
    [InlineData("min server memory (MB)", 0, 16, true)]
    [InlineData("min server memory (MB)", 0, 0, true)]
    [InlineData("min server memory (MB)", 0, 32, false)]
    [InlineData("min server memory (MB)", 16, 0, false)]
    [InlineData("max server memory (MB)", 0, 16, false)]
    [InlineData("max degree of parallelism", 8, 4, false)]
    public void MinServerMemoryZeroRunsAsSixteen_OnlyForThatSetting(string name, long configured, long inUse, bool expected)
    {
        var row = new ServerConfigRow { ConfigurationName = name, ValueConfigured = configured, ValueInUse = inUse };

        Assert.Equal(expected, row.ValuesMatch);
    }
}
