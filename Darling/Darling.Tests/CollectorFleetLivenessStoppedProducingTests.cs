/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12147: the fleet form of get_collection_health reads a collector that stored rows and then only empty successes the way the
/// one-server read does (stopped_producing, regressed_from_productive), and a succeeding row with no failure is compact.
/// </summary>
public sealed class CollectorFleetLivenessStoppedProducingTests
{
    private const int SqlServerEdition = 2;

    private static readonly DateTime Now = new(2026, 12, 19, 12, 0, 0, DateTimeKind.Utc);

    private static CollectorFleetLiveness.ServerFacts Server(int id, string name) =>
        new(id, name, null, SqlServerEdition, MonitoredEngineKind.SqlServer, AwsRdsKind.None, 16);

    /// <summary>A server whose newest runs are successes: the last productive run is <paramref name="productiveAge"/> old and outside the 24 hours when older than that.</summary>
    private static CollectorFleetLiveness.RunFacts Run(int id, TimeSpan productiveAge, ObservedQuietGaps? streak, long failures = 0) =>
        new(
            id, Now.AddMinutes(-5), failures > 0 ? Now.AddHours(-20) : null, 200, failures, failures > 0 ? "ERROR" : null, failures > 0 ? "boom" : null,
            SuccessRuns: 200 - failures, ErrorRuns: failures,
            LastRunUtc: Now.AddMinutes(-5), LastNonSkipUtc: Now.AddMinutes(-5),
            LastProductiveUtc: productiveAge < TimeSpan.FromHours(24) ? Now - productiveAge : null,
            EmptySuccessStreak: streak, StreakLastProductiveUtc: Now - productiveAge);

    private static (JsonElement Root, Dictionary<string, JsonElement> Rows) Build(
        string collector, IReadOnlyList<CollectorFleetLiveness.ServerFacts> servers, IReadOnlyList<CollectorFleetLiveness.RunFacts> runs, bool fullDetail = false)
    {
        var root = JsonDocument.Parse(CollectorFleetLiveness.Build(collector, 24, Now.AddHours(-24), Now, servers, runs, fullDetail: fullDetail)).RootElement;
        return (root, root.GetProperty("servers").EnumerateArray().ToDictionary(r => r.GetProperty("server_name").GetString()!));
    }

    [Fact]
    public void ACollectorThatStoredRowsThenOnlyEmptySuccesses_ReadsStoppedProducing_WithItsLastProductiveRunFromTheSevenDays()
    {
        var servers = new[] { Server(1, "stopped"), Server(2, "short-streak"), Server(3, "producing") };
        var runs = new[]
        {
            Run(1, TimeSpan.FromHours(30), new ObservedQuietGaps(120, 30 * 60, [])),
            Run(2, TimeSpan.FromMinutes(15), new ObservedQuietGaps(2, 10, [])),
            Run(3, TimeSpan.FromMinutes(5), null),
        };

        var (root, rows) = Build("wait_stats", servers, runs);

        Assert.Equal("stopped_producing", rows["stopped"].GetProperty("outcome").GetString());
        Assert.True(rows["stopped"].GetProperty("regressed_from_productive").GetBoolean());
        Assert.Equal(120, rows["stopped"].GetProperty("empty_success_runs_since").GetInt64());
        Assert.Equal(Now.AddHours(-30), rows["stopped"].GetProperty("last_productive_at").GetDateTime().ToUniversalTime());
        Assert.Equal("succeeding", rows["short-streak"].GetProperty("outcome").GetString());
        Assert.Equal("succeeding", rows["producing"].GetProperty("outcome").GetString());
        Assert.Equal(1, root.GetProperty("servers_stopped_producing").GetInt32());
        Assert.Equal(0, root.GetProperty("servers_failing").GetInt32());
        Assert.Equal(3, root.GetProperty("servers_with_a_success").GetInt32());
    }

    [Fact]
    public void AnEventCaptureAtRest_WithTheSameRuns_StaysSucceeding()
    {
        var (root, rows) = Build("deadlocks", [Server(1, "resting")], [Run(1, TimeSpan.FromHours(30), new ObservedQuietGaps(120, 30 * 60, []))]);

        Assert.Equal("succeeding", rows["resting"].GetProperty("outcome").GetString());
        Assert.Equal(0, root.GetProperty("servers_stopped_producing").GetInt32());
    }

    [Fact]
    public void AnActivityCollector_IsJudgedOnTheQuietTheServiceObserved_NotOnTheHoursItWasDown()
    {
        /* Both produced 80 hours ago. "watched" ran empty across the whole stretch; "down" has ten hours of runs and one 70 hour gap the service was stopped for. */
        var servers = new[] { Server(1, "watched"), Server(2, "down") };
        var runs = new[]
        {
            Run(1, TimeSpan.FromHours(80), new ObservedQuietGaps(4_000, 80 * 60, [])),
            Run(2, TimeSpan.FromHours(80), new ObservedQuietGaps(600, 10 * 60, [70 * 60])),
        };

        var (root, rows) = Build("query_snapshots", servers, runs);

        Assert.Equal("stopped_producing", rows["watched"].GetProperty("outcome").GetString());
        Assert.Equal("succeeding", rows["down"].GetProperty("outcome").GetString());
        Assert.Equal(1, root.GetProperty("servers_stopped_producing").GetInt32());
    }

    [Fact]
    public void ASucceedingRowWithNoFailure_IsCompact_AndARowWithAFailureOrFullDetailKeepsEveryField()
    {
        /* "quiet-since" last succeeded 20 hours ago and has not run since: its outcome is succeeding, and its compact row keeps the age. */
        var servers = new[] { Server(1, "clean"), Server(2, "recovered"), Server(3, "quiet-since") };
        var runs = new[]
        {
            Run(1, TimeSpan.FromMinutes(5), null),
            Run(2, TimeSpan.FromMinutes(5), null, failures: 3),
            Run(3, TimeSpan.FromHours(20), null) with { LastSuccessUtc = Now.AddHours(-20), LastRunUtc = Now.AddHours(-20), LastNonSkipUtc = Now.AddHours(-20) },
        };

        var (root, rows) = Build("wait_stats", servers, runs);

        Assert.Equal("succeeding", rows["quiet-since"].GetProperty("outcome").GetString());
        Assert.Equal(Now.AddHours(-20), rows["quiet-since"].GetProperty("last_success_at").GetDateTime().ToUniversalTime());
        Assert.False(rows["quiet-since"].TryGetProperty("runs", out _));

        Assert.Equal("succeeding", rows["clean"].GetProperty("outcome").GetString());
        Assert.Equal(Now.AddMinutes(-5), rows["clean"].GetProperty("last_success_at").GetDateTime().ToUniversalTime());
        Assert.False(rows["clean"].TryGetProperty("runs", out _));
        Assert.Equal("succeeding", rows["recovered"].GetProperty("outcome").GetString());
        Assert.Equal(3, rows["recovered"].GetProperty("failures").GetInt64());
        Assert.Equal("boom", rows["recovered"].GetProperty("last_failure_message").GetString());
        Assert.Equal(2, root.GetProperty("servers_compacted").GetInt32());

        var (fullRoot, fullRows) = Build("wait_stats", servers, runs, fullDetail: true);

        Assert.Equal(200, fullRows["clean"].GetProperty("runs").GetInt64());
        Assert.NotEqual(JsonValueKind.Null, fullRows["clean"].GetProperty("last_success_at").ValueKind);
        Assert.False(fullRows["clean"].GetProperty("regressed_from_productive").GetBoolean());
        Assert.Equal(0, fullRoot.GetProperty("servers_compacted").GetInt32());
    }

    [Fact]
    public void AWindowOfYieldedRunsOnly_ReadsNoCompletedRun_AndIsNotCountedAsFailing()
    {
        /* "yielded" succeeded three days ago, outside the 24 hours. "refused" failed inside them. "setup" has only runs that found no extension. */
        var servers = new[] { Server(1, "yielded"), Server(2, "refused"), Server(3, "setup"), Server(4, "absent") };
        var newest = Now.AddMinutes(-5);
        var runs = new[]
        {
            new CollectorFleetLiveness.RunFacts(1, null, null, 40, 0, null, null, SuccessRuns: 1, LastRunUtc: newest, LastNonSkipUtc: newest, LastProductiveUtc: Now.AddDays(-3), BandRuns: 41),
            new CollectorFleetLiveness.RunFacts(2, null, newest, 40, 1, "ERROR", "boom", ErrorRuns: 1, LastRunUtc: newest, LastNonSkipUtc: newest),
            new CollectorFleetLiveness.RunFacts(3, null, newest, 40, 40, "EXTENSION_MISSING", "absent", ExtensionMissingRuns: 40, LastRunUtc: newest),
        };

        var (root, rows) = Build("wait_stats", servers, runs);

        Assert.Equal("no_completed_run", rows["yielded"].GetProperty("outcome").GetString());
        Assert.Equal(40, rows["yielded"].GetProperty("runs").GetInt64());
        Assert.Equal("failing", rows["refused"].GetProperty("outcome").GetString());
        Assert.Equal("needs_setup", rows["setup"].GetProperty("outcome").GetString());
        Assert.Equal("no_run_in_window", rows["absent"].GetProperty("outcome").GetString());
        Assert.Equal(1, root.GetProperty("servers_failing").GetInt32());
        Assert.Equal(1, root.GetProperty("servers_with_no_completed_run").GetInt32());
        Assert.Equal(1, root.GetProperty("servers_with_no_run").GetInt32());
    }
}
