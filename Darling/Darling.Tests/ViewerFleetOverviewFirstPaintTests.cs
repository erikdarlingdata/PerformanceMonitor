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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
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
                }), _ => { }, "test"),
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
        }, _ => { }, phase);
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

    [Fact]
    public async Task AnExtrasPartStillReading_HoldsNeitherTheCardsNorTheFleetTotals_AndStampsItsFactWhenItLands()
    {
        var servers = Fleet();
        var held = new TaskCompletionSource<Action<ServerSummaryItem>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var parts = new[]
        {
            new FleetOverviewLoad.ExtrasPart("quick", _ => Task.FromResult<Action<ServerSummaryItem>>(card => card.DatabaseProtectionChipValue = "quick"), _ => { }, "quick"),
            new FleetOverviewLoad.ExtrasPart("slow", _ => held.Task, _ => { }, "slow"),
        };
        var (reads, _, _) = FleetReads(servers, parts: parts);
        var shown = new List<List<ServerSummaryItem>>();
        var rolledUp = new List<FleetTotals?>();

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, _ => { }, cards => shown.Add(cards.ToList()), rolledUp.Add);

        /* The slow part has not landed: the cards are shown whole with the part that read, and the totals are in. */
        Assert.False(load.IsCompleted);
        Assert.Single(shown);
        Assert.Equal(Names, shown[0].Select(c => c.DisplayName));
        Assert.All(shown[0], c => Assert.Equal("quick", c.DatabaseProtectionChipValue));
        Assert.All(shown[0], c => Assert.Null(c.DatabaseStates));
        Assert.Single(rolledUp);
        Assert.NotNull(rolledUp[0]);

        held.SetResult(card => card.DatabaseStates = new DatabaseStateRead(true, Array.Empty<DatabaseStateDeviation>()));
        await load;

        /* Its fact is stamped on the same cards and they are shown again with the totals. */
        Assert.Equal(2, shown.Count);
        Assert.All(shown[1], c => Assert.NotNull(c.DatabaseStates));
        Assert.Equal(2, rolledUp.Count);
        Assert.All(shown[1], c => Assert.Equal("quick", c.DatabaseProtectionChipValue));
    }

    [Fact]
    public async Task AnExtrasPartThatFailsAfterTheCardsAreShown_LeavesOnlyItsOwnFactOff_AndTheLoadEnds()
    {
        var servers = Fleet();
        var held = new TaskCompletionSource<Action<ServerSummaryItem>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var parts = new[]
        {
            new FleetOverviewLoad.ExtrasPart("quick", _ => Task.FromResult<Action<ServerSummaryItem>>(card => card.DatabaseProtectionChipValue = "quick"), _ => { }, "quick"),
            new FleetOverviewLoad.ExtrasPart("hung", _ => held.Task, _ => { }, "hung"),
        };
        var (reads, _, _) = FleetReads(servers, parts: parts);
        var shown = new List<List<ServerSummaryItem>>();
        var load = FleetOverviewLoad.RunAsync(servers, reads, false, null, cards => shown.Add(cards.ToList()), _ => { });

        Assert.Single(shown);
        held.SetException(new TimeoutException("the read ran to its deadline"));
        await load;

        Assert.Single(shown);
        Assert.All(shown[0], c => Assert.Equal("quick", c.DatabaseProtectionChipValue));
        Assert.All(shown[0], c => Assert.Null(c.DatabaseStates));
    }

    [Fact]
    public async Task TheExtrasGate_LetsAtMostItsLimitOfReadsHoldAConnection_AndFreesAPermitWhenAReadFails()
    {
        var gate = new ViewerExtrasGate(ViewerExtrasGate.MaxAtOnce);
        var releases = Enumerable.Range(0, 10).Select(_ => new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously)).ToList();
        var started = 0;
        var reads = releases.Select(r => gate.RunAsync(() =>
        {
            Interlocked.Increment(ref started);
            return r.Task;
        })).ToList();

        /* Ten asked, four hold a permit: the rest wait for one, so the pool's other connections stay free for the tiers and the summaries. */
        Assert.Equal(ViewerExtrasGate.MaxAtOnce, started);

        for (var i = 0; i < releases.Count - 1; i++)
        {
            releases[i].SetResult(i);
        }

        /* A read that fails gives its permit back: the last one still runs. */
        releases[^1].SetException(new InvalidOperationException("read failed"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => reads[^1]);
        await Task.WhenAll(reads.Take(reads.Count - 1));

        Assert.Equal(10, started);
        Assert.Equal(ViewerExtrasGate.MaxAtOnce, gate.Peak);
    }

    /// <summary>One load over one extras part whose read the test holds. <c>Shown</c> is what the page had at each showing of the cards: the protection
    /// chip per server, the parts named as still loading, and the parts named as not read.</summary>
    private static (Task Load, TaskCompletionSource<FleetOverviewLoad.ExtrasRead> Read, List<(Dictionary<int, string?> Chips, int Attention, string[] Loading, string[] NotRead)> Shown)
        HeldLoad(IReadOnlyList<DarlingServer> servers, FleetOverviewLoad.KeptFacts kept)
    {
        var read = new TaskCompletionSource<FleetOverviewLoad.ExtrasRead>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (reads, _, _) = FleetReads(servers, parts:
        [
            new FleetOverviewLoad.ExtrasPart("held", _ => read.Task, card => card.DatabaseProtectionChipValue = null, "database protection"),
        ]);
        var shown = new List<(Dictionary<int, string?>, int, string[], string[])>();
        string[] loading = [];
        string[] missing = [];
        var load = FleetOverviewLoad.RunAsync(servers, reads, false, null,
            cards => shown.Add((cards.ToDictionary(c => c.ServerId, c => c.DatabaseProtectionChipValue), FleetRollup.Build(cards, null).WorstServers.Count, loading, missing)),
            _ => { }, kept: kept, stillReading: parts => loading = parts.ToArray(), notRead: parts => missing = parts.ToArray());
        return (load, read, shown);
    }

    /// <summary>A part's answer: <paramref name="value"/> on the servers in <paramref name="overdue"/>, nothing on the others.</summary>
    private static FleetOverviewLoad.ExtrasRead Protection(string value, params int[] overdue) =>
        new(card => card.DatabaseProtectionChipValue = overdue.Contains(card.ServerId) ? value : null, new HashSet<int>());

    private static async Task<FleetOverviewLoad.KeptFacts> AfterAFirstLoad(IReadOnlyList<DarlingServer> servers)
    {
        var kept = new FleetOverviewLoad.KeptFacts();
        var (load, read, _) = HeldLoad(servers, kept);
        read.SetResult(Protection("old", 1, 2));
        await load;
        return kept;
    }

    [Fact]
    public async Task AReloadWithTheReadHeld_ShowsTheEarlierFactAndTheSameAttentionCount_ButNotOnAServerTheEarlierReadDidNotCover()
    {
        var servers = Fleet();
        var kept = await AfterAFirstLoad(servers);
        /* The same id with another registration: another server. */
        servers[1] = new DarlingServer(2, "bravo.invalid", "bravo", true, null, registeredAt: new DateTime(2000, 1, 1));

        var (load, read, shown) = HeldLoad(servers, kept);

        Assert.False(load.IsCompleted);
        Assert.Equal("old", shown[0].Chips[1]);
        Assert.Null(shown[0].Chips[2]);
        Assert.Null(shown[0].Chips[3]);
        Assert.Equal(1, shown[0].Attention);
        Assert.Equal(["database protection"], shown[0].Loading);
        read.SetResult(Protection("old", 1, 2));
        await load;
        Assert.Equal(2, shown[^1].Attention);
    }

    [Fact]
    public async Task AReloadsReadThatEndsWithAnotherAnswer_ShowsIt_AndTakesTheFactOffAServerNoLongerOverdue()
    {
        var servers = Fleet();
        var kept = await AfterAFirstLoad(servers);

        var (load, read, shown) = HeldLoad(servers, kept);
        Assert.Equal(2, shown[0].Attention);
        Assert.Empty(shown[0].Loading);
        read.SetResult(Protection("new", 1));
        await load;

        Assert.Equal("new", shown[^1].Chips[1]);
        Assert.Null(shown[^1].Chips[2]);
        Assert.Equal(1, shown[^1].Attention);
    }

    [Fact]
    public async Task AReloadsReadThatFails_TakesTheEarlierFactOff_AndTheNextReloadDoesNotBringItBack()
    {
        var servers = Fleet();
        var kept = await AfterAFirstLoad(servers);

        var (load, read, shown) = HeldLoad(servers, kept);
        Assert.Equal("old", shown[0].Chips[1]);
        read.SetException(new TimeoutException("the read ran to its deadline"));
        await load;

        Assert.All(shown[^1].Chips.Values, Assert.Null);
        var (next, nextRead, nextShown) = HeldLoad(servers, kept);
        Assert.All(nextShown[0].Chips.Values, Assert.Null);
        nextRead.SetResult(Protection("new", 1));
        await next;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OnTheFirstOpen_ThePartStillBeingReadIsNamed_UntilItEndsOrFails(bool fails)
    {
        var (load, read, shown) = HeldLoad(Fleet(), new FleetOverviewLoad.KeptFacts());

        Assert.Equal(["database protection"], shown[0].Loading);
        if (fails)
        {
            read.SetException(new TimeoutException("the read ran to its deadline"));
        }
        else
        {
            read.SetResult(Protection("new", 1));
        }

        await load;
        Assert.Empty(shown[^1].Loading);
    }

    /// <summary>#13925: a fact that was not read is named, so the page does not call the fleet healthy without it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APartNotReadForAServerOrForTheFleet_IsNamed_UntilALaterLoadReadsIt(bool wholePart)
    {
        var servers = Fleet();
        var kept = new FleetOverviewLoad.KeptFacts();
        var (load, read, shown) = HeldLoad(servers, kept);
        Assert.Empty(shown[0].NotRead);
        if (wholePart)
        {
            read.SetException(new TimeoutException("the read ran to its deadline"));
        }
        else
        {
            read.SetResult(Protection("old", 1) with { NotRead = new HashSet<int> { 2 } });
        }

        await load;

        Assert.Empty(shown[^1].Loading);
        var named = Assert.Single(shown[^1].NotRead);
        Assert.StartsWith("database protection", named, StringComparison.Ordinal);
        Assert.Equal(!wholePart, named.Contains("1 of 3", StringComparison.Ordinal));

        /* The server that was not read has no earlier fact to show, so the reload's read is named as still loading. */
        var (next, nextRead, nextShown) = HeldLoad(servers, kept);
        Assert.Equal(["database protection"], nextShown[0].Loading);
        nextRead.SetResult(Protection("new", 1));
        await next;

        Assert.Empty(nextShown[^1].Loading);
        Assert.Empty(nextShown[^1].NotRead);
    }

    [Fact]
    public async Task OnTheFirstOpen_ThePartIsNamedBeforeTheReadCardsArePainted()
    {
        var servers = Fleet();
        var read = new TaskCompletionSource<Action<ServerSummaryItem>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var (reads, _, _) = FleetReads(servers, parts: [new FleetOverviewLoad.ExtrasPart("held", _ => read.Task, _ => { }, "database protection")]);
        var paints = new List<(bool Read, int Loading)>();
        var loading = 0;

        var load = FleetOverviewLoad.RunAsync(servers, reads, true, cards => paints.Add((cards.All(c => !c.IsLoading), loading)), _ => { }, _ => { },
            stillReading: parts => loading = parts.Count);
        read.SetResult(_ => { });
        await load;

        Assert.Contains(paints, p => p.Read);
        Assert.All(paints.Where(p => p.Read), p => Assert.Equal(1, p.Loading));
    }

    [Fact]
    public async Task TheDatabaseProtectionStep_TakesAnEarlierChipOffACardWithNoneNow()
    {
        Assert.True(ViewerDataService.TryCreate("Host=store.invalid;Username=u;Database=d", 1, out var service, out _));
        var step = (await service!.ReadDatabaseProtectionExtraAsync([], DateTime.UtcNow)).Step;
        var card = new ServerSummaryItem { ServerId = 1, DatabaseProtectionChipValue = "1 overdue", DatabaseProtectionOverdueCount = 1, DatabaseProtectionChipDetail = "d" };

        step(card);

        Assert.Null(card.DatabaseProtectionChipValue);
        Assert.Null(card.DatabaseProtectionChipDetail);
        Assert.Equal(0, card.DatabaseProtectionOverdueCount);
    }
}
