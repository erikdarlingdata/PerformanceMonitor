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
            /* The fleet read fails, so the load takes the per-server reads these tests hold (#11968). */
            (_, _, _) => Task.FromException<FleetOverviewLoad.FleetCards>(new InvalidOperationException("fleet read failed")),
            [],
            (server, _, _) => gates[server.ServerId].Task,
            () => Task.FromResult(new FleetTotals()));
        return (reads, gates);
    }

    /// <summary>The reads of a load whose fleet read answers every server at once, counting the per-server reads it makes. The one extras part
    /// (unless <paramref name="parts"/> is given) stamps a chip on each card it is applied to and records the id: <c>Stamped</c> is the servers it reached.
    /// <paramref name="fleet"/> holds the fleet read when given.</summary>
    private static (FleetOverviewLoad.Reads Reads, List<int> SummaryCalls, List<int> Stamped) FleetReads(
        IReadOnlyList<DarlingServer> servers, ISet<int>? whole = null, IReadOnlyList<FleetOverviewLoad.ExtrasPart>? parts = null,
        Task? fleet = null)
    {
        var summaryCalls = new List<int>();
        var stamped = new List<int>();
        var reads = new FleetOverviewLoad.Reads(
            () => Task.FromResult(DeadlockRateThresholds.Default),
            () => Task.FromResult(BlockingBandThresholds.Default),
            async (_, _, _) =>
            {
                if (fleet is not null)
                {
                    await fleet;
                }

                return new FleetOverviewLoad.FleetCards(servers.ToDictionary(s => s.ServerId, Card), (whole ?? new HashSet<int>()).ToHashSet());
            },
            parts ??
            [
                new FleetOverviewLoad.ExtrasPart("extras test", _ => Task.FromResult<Action<ServerSummaryItem>>(card =>
                {
                    lock (stamped)
                    {
                        stamped.Add(card.ServerId);
                    }

                    card.DatabaseProtectionChipValue = "stamped";
                })),
            ],
            (server, _, _) =>
            {
                lock (summaryCalls)
                {
                    summaryCalls.Add(server.ServerId);
                }

                return Task.FromResult(Card(server));
            },
            () => Task.FromResult(new FleetTotals()));
        return (reads, summaryCalls, stamped);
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
        Assert.All(first, c => Assert.Equal("Loading…", c.StatusLine));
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

    [Fact]
    public async Task WithTheFleetReadAnswering_TheCardsFillFromItAndNoServerIsReadOnItsOwn()
    {
        var servers = Fleet();
        var (reads, summaryCalls, stamped) = FleetReads(servers);
        var painted = new Paints();
        var finished = new List<ServerSummaryItem>();

        await FleetOverviewLoad.RunAsync(servers, reads, true, painted.Add, finished.AddRange, _ => { });

        /* #11968: the summary read is not called once per server on a load. */
        Assert.Empty(summaryCalls);
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
        Assert.All(finished, c => Assert.False(c.IsLoading));
        Assert.Equal(servers.Select(s => s.ServerId).Order(), stamped.Order());
        var all = painted.Snapshot();
        Assert.All(all[0], c => Assert.True(c.IsLoading));
        Assert.Contains(all, p => p.Count == 3 && p.All(c => !c.IsLoading));
    }

    [Fact]
    public async Task ACardTheFleetReadReturnedWhole_IsNotReadAgainForItsExtras()
    {
        var servers = Fleet();
        var (reads, summaryCalls, stamped) = FleetReads(servers, whole: new HashSet<int> { 2 });
        var finished = new List<ServerSummaryItem>();

        await FleetOverviewLoad.RunAsync(servers, reads, false, null, finished.AddRange, _ => { });

        Assert.Empty(summaryCalls);
        Assert.Equal([1, 3], stamped.Order());
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
    }

    [Fact]
    public async Task TheExtrasStartWhileTheFleetReadIsHeld_AndAFailedPartLeavesOnlyItsOwnFactOff()
    {
        var servers = Fleet();
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new List<string>();
        FleetOverviewLoad.ExtrasPart Part(string phase, bool fails) => new(phase, _ =>
        {
            lock (started)
            {
                started.Add(phase);
            }

            return fails
                ? Task.FromException<Action<ServerSummaryItem>>(new InvalidOperationException("read failed"))
                : Task.FromResult<Action<ServerSummaryItem>>(card => card.DatabaseProtectionChipValue = phase);
        });
        var (reads, _, _) = FleetReads(servers, parts: [Part("one", false), Part("broken", true), Part("two", false)], fleet: held.Task);
        var painted = new Paints();
        var finished = new List<ServerSummaryItem>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, painted.Add, finished.AddRange, _ => { });

        /* The fleet read has not answered: the extras were asked for already, and no card has any of them yet. */
        Assert.Equal(["broken", "one", "two"], started.Order());
        Assert.False(load.IsCompleted);
        held.SetResult();
        await load;

        /* The failed part drops no card and none of the others' facts: every server is still shown, stamped by the parts that read. */
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
        Assert.All(finished, c => Assert.Equal("two", c.DatabaseProtectionChipValue));
        Assert.All(finished, c => Assert.False(c.IsLoading));

        /* And once the fleet read filled the cards, no later paint put one back to Loading or took it away. */
        var all = painted.Snapshot();
        var filledAt = all.ToList().FindIndex(p => p.Count == 3 && p.All(c => !c.IsLoading));
        Assert.True(filledAt >= 0);
        Assert.All(all.Skip(filledAt), p =>
        {
            Assert.Equal(3, p.Count);
            Assert.All(p, c => Assert.False(c.IsLoading));
        });
    }

    [Fact]
    public async Task AFailedFleetRead_FallsBackToTheServerReadsAndStillShowsEveryCard()
    {
        var servers = Fleet();
        var (reads, gates) = HeldReads(servers);
        var finished = new List<ServerSummaryItem>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, _ => { }, finished.AddRange, _ => { });
        foreach (var server in servers)
        {
            gates[server.ServerId].SetResult(Card(server));
        }

        await load;
        Assert.Equal(Names, finished.Select(c => c.DisplayName));
    }
}
