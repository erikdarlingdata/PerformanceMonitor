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
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11954: the fleet Overview painted its cards 13.6 to 16.5 s after launch, all at once, when the slowest server's summary read returned, and wrote
/// no slow-load line for that first paint. <see cref="FleetOverviewLoad"/> is the load with no window and no store, so each test holds the summary
/// reads it wants held and reads what the load painted and wrote.
/// </summary>
public sealed class ViewerFleetOverviewFirstPaintTests
{
    private static readonly string[] Names = ["alpha", "bravo", "charlie"];

    private static List<DarlingServer> Fleet() =>
        Names.Select((n, i) => new DarlingServer(i + 1, n + ".invalid", n, true, null)).ToList();

    /// <summary>The reads of a load: instant tiers and totals, and a summary read per server that waits on its own gate.</summary>
    private static (FleetOverviewLoad.Reads Reads, Dictionary<int, TaskCompletionSource<ServerSummaryItem>> Gates) HeldReads(IEnumerable<DarlingServer> servers)
    {
        var gates = servers.ToDictionary(s => s.ServerId, _ => new TaskCompletionSource<ServerSummaryItem>(TaskCreationOptions.RunContinuationsAsynchronously));
        var reads = new FleetOverviewLoad.Reads(
            () => Task.FromResult(DeadlockRateThresholds.Default),
            () => Task.FromResult(BlockingBandThresholds.Default),
            (server, _, _) => gates[server.ServerId].Task,
            () => Task.FromResult(new FleetTotals()));
        return (reads, gates);
    }

    /// <summary>What the load painted, in order. The reads here finish on pool threads, so the list is guarded.</summary>
    private sealed class Paints
    {
        private readonly List<IReadOnlyList<ServerSummaryItem>> _all = new();

        public void Add(IReadOnlyList<ServerSummaryItem> cards)
        {
            lock (_all)
            {
                _all.Add(cards);
            }
        }

        public IReadOnlyList<IReadOnlyList<ServerSummaryItem>> Snapshot()
        {
            lock (_all)
            {
                return _all.ToList();
            }
        }
    }

    private static ServerSummaryItem Card(DarlingServer server) => new() { ServerId = server.ServerId, ServerName = server.ServerName, DisplayName = server.DisplayName, IsOnline = true };

    [Fact]
    public async Task WithTheServerListAnsweredAndEveryLaneReadHeld_TheOverviewShowsEveryCardAsLoading()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var painted = new Paints();
        var finished = new List<ServerSummaryItem>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, painted.Add, finished.AddRange, _ => { });

        Assert.False(load.IsCompleted);
        var first = painted.Snapshot()[0];
        Assert.Equal(Names, first.Select(c => c.DisplayName));
        Assert.All(first, c => Assert.True(c.IsLoading));
        Assert.All(first, c => Assert.Equal("Loading…", c.StatusDisplay));
        Assert.Empty(finished);

        foreach (var server in servers)
        {
            gates[server.ServerId].SetResult(Card(server));
        }

        await load;
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
        Assert.All(finished, c => Assert.False(c.IsLoading));
    }

    [Fact]
    public async Task WithOneLaneReadHeld_TheOtherCardsFillAndTheHeldOneStaysLoading()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var painted = new Paints();
        var finished = new List<ServerSummaryItem>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, painted.Add, finished.AddRange, _ => { });

        gates[1].SetResult(Card(servers[0]));
        gates[3].SetResult(Card(servers[2]));
        /* The two lanes paint from pool threads, so the paint that shows both filled is looked for among those painted, not taken as the last one. */
        var untilFilled = DateTime.UtcNow.AddSeconds(10);
        IReadOnlyList<ServerSummaryItem>? latest = null;
        while (latest is null && DateTime.UtcNow < untilFilled)
        {
            latest = painted.Snapshot().FirstOrDefault(p => p.Count == 3 && !p[0].IsLoading && p[1].IsLoading && !p[2].IsLoading);
            if (latest is null)
            {
                await Task.Delay(10);
            }
        }

        Assert.NotNull(latest);
        Assert.Equal(Names, latest.Select(c => c.DisplayName));
        Assert.Equal([false, true, false], latest.Select(c => c.IsLoading));
        Assert.False(load.IsCompleted);

        gates[2].SetResult(Card(servers[1]));
        await load;
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
    }

    [Fact]
    public async Task AFailedLaneRead_LeavesNoCardForThatServer_AsBefore()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var painted = new Paints();
        var finished = new List<ServerSummaryItem>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, painted.Add, finished.AddRange, _ => { });
        gates[1].SetResult(Card(servers[0]));
        gates[2].SetException(new InvalidOperationException("read failed"));
        gates[3].SetResult(Card(servers[2]));
        await load;

        Assert.Equal(["alpha", "charlie"], finished.Select(c => c.DisplayName));
    }

    [Fact]
    public async Task ARefreshWithCardsOnScreen_PaintsNothingUntilItsReadsAreIn()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var painted = new Paints();
        var finished = new List<ServerSummaryItem>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, false, painted.Add, finished.AddRange, _ => { });
        gates[1].SetResult(Card(servers[0]));
        await Task.Yield();

        Assert.Empty(painted.Snapshot());
        gates[2].SetResult(Card(servers[1]));
        gates[3].SetResult(Card(servers[2]));
        await load;
        Assert.Empty(painted.Snapshot());
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
    }

    [Fact]
    public async Task TheFirstPaintsSlowLoadLine_NamesEveryReadItWaitedFor_WhenAHeldReadKeepsItPastTheThreshold()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var lines = new List<string>();
        var firstOpen = new ViewerFirstOpen { SlowThresholdMs = 200 };

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, _ => { }, _ => { }, _ => { }, firstOpen.Take(), lines.Add);
        gates[1].SetResult(Card(servers[0]));
        gates[3].SetResult(Card(servers[2]));
        await Task.Delay(400);
        Assert.Empty(lines);
        gates[2].SetResult(Card(servers[1]));
        await load;

        var line = Assert.Single(lines);
        Assert.Contains("first open > Overview", line);
        foreach (var read in new[] { "deadlock tiers", "blocking tiers", "fleet totals", "server summary alpha", "server summary bravo", "server summary charlie" })
        {
            Assert.Contains(read + " ", line);
        }

        Assert.Contains("cards painted from the server list", line);
        /* The held read is the long one, and its time is in the line. */
        var held = System.Text.RegularExpressions.Regex.Match(line, @"server summary bravo (\d+) ms");
        Assert.True(held.Success && long.Parse(held.Groups[1].Value) >= 300, line);
    }

    [Fact]
    public async Task AFastLoad_WritesNoSlowLoadLine()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var lines = new List<string>();
        var firstOpen = new ViewerFirstOpen { SlowThresholdMs = 60000 };

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, _ => { }, _ => { }, _ => { }, firstOpen.Take(), lines.Add);
        foreach (var server in servers)
        {
            gates[server.ServerId].SetResult(Card(server));
        }

        await load;
        Assert.Empty(lines);
    }
}
