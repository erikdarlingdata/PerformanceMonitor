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
using System.Windows.Threading;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #11954: the fleet Overview's load, with no window and no store of its own so a test drives it with held reads. The first load of a wide fleet
/// used to paint nothing until the slowest of every server's summary read had returned (13.6 to 16.5 s after launch in the field). Now the
/// cards are painted from the server list at once, each as a "Loading" card, and each one is replaced by its own read's card the moment that
/// read returns, so one slow read holds one card. The cards the load finally hands over are the same cards, in the same order, as before.
/// The whole load runs on one <see cref="ViewerLoadTimer"/> that names every read and writes the slow-load line, so the log says which read held it.
/// </summary>
internal static class FleetOverviewLoad
{
    /// <summary>The cards one fleet read returned (#11968): a card per server, and the ids whose card is already whole (read per server, with the
    /// facts <see cref="Reads.Extras"/> would add).</summary>
    internal sealed record FleetCards(IReadOnlyDictionary<int, ServerSummaryItem> Cards, IReadOnlySet<int> Whole);

    /// <summary>One kind of fact the fleet read leaves off a card (#11968), read for every listed server at once. <see cref="Read"/> returns the step that
    /// stamps the fact on a card. A part that fails leaves only its own fact off the cards, and the others stand.</summary>
    internal sealed record ExtrasPart(string Phase, Func<IReadOnlyList<DarlingServer>, Task<Action<ServerSummaryItem>>> Read);

    /// <summary>
    /// The reads the Overview waits for. <see cref="Fleet"/> reads every server's card in one set-based pass (#11968) and stamps the registry facts on
    /// each. <see cref="Extras"/> are the facts the pass leaves off, each read for the whole fleet beside the pass (none needs its answer) and stamped on the
    /// cards once both are in. <see cref="Summary"/> reads one server whole: it is the path a failed fleet read falls back to.
    /// </summary>
    internal sealed record Reads(
        Func<Task<DeadlockRateThresholds>> DeadlockTiers,
        Func<Task<BlockingBandThresholds>> BlockingTiers,
        Func<IReadOnlyList<DarlingServer>, DeadlockRateThresholds, BlockingBandThresholds, Task<FleetCards>> Fleet,
        IReadOnlyList<ExtrasPart> Extras,
        Func<DarlingServer, DeadlockRateThresholds, BlockingBandThresholds, Task<ServerSummaryItem>> Summary,
        Func<Task<FleetTotals>> Totals);

    /// <summary>The card shown for <paramref name="server"/> until its own read returns.</summary>
    internal static ServerSummaryItem Placeholder(DarlingServer server) => new()
    {
        IsLoading = true,
        ServerId = server.ServerId,
        ServerName = server.ServerName,
        DisplayName = server.DisplayName,
    };

    /// <summary>The phase name of one server's summary read in the slow-load line.</summary>
    internal static string SummaryPhase(DarlingServer server) => $"server summary {server.DisplayName}";

    /// <summary>
    /// Runs the load. <paramref name="paint"/> gets the cards in fleet order (placeholders and finished cards) when <paramref name="progressive"/>,
    /// once at the start and after every finished read. <paramref name="cardsRead"/> gets the finished cards, in fleet order and without the servers
    /// whose read failed, once every summary read is in. <paramref name="totalsRead"/> gets the fleet totals (null when that read failed).
    /// Every callback runs on the caller's context, one at a time.
    /// </summary>
    internal static async Task RunAsync(
        IReadOnlyList<DarlingServer> servers,
        Reads reads,
        bool progressive,
        Action<IReadOnlyList<ServerSummaryItem>>? paint,
        Action<List<ServerSummaryItem>> cardsRead,
        Action<FleetTotals?> totalsRead,
        ViewerLoadTimer? timer = null,
        Action<string>? slowLoadSink = null,
        Dispatcher? dispatcher = null)
    {
        /* #11968: the extras start with the load, beside the tiers and the fleet read. The cards and the totals do not wait for them, and the load
           does not end before they have: a part that is slow stamps its own fact when it lands. */
        var lanes = ViewerReadFanOut.Lanes(servers);
        using var readFanOut = ViewerReadFanOut.Of(lanes.Count);
        var extras = reads.Extras.Select(part => ReadPartAsync(timer, part, servers)).ToList();
        try
        {
            await RunLoadAsync(servers, reads, lanes, readFanOut, extras, progressive, paint, cardsRead, totalsRead, timer, slowLoadSink, dispatcher);
        }
        finally
        {
            await Task.WhenAll(extras);
        }
    }

    /// <summary>One extras part's read. A failure is logged and is a null step: that part's fact stays off the cards and nothing else changes.
    /// A cancellation is not caught, so a cancelled load still ends.</summary>
    private static async Task<Action<ServerSummaryItem>?> ReadPartAsync(ViewerLoadTimer? timer, ExtrasPart part, IReadOnlyList<DarlingServer> servers)
    {
        try
        {
            return await Tracked(timer, part.Phase, part.Read(servers));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Overview", $"{part.Phase} read failed, leaving it off the cards: {ex.Message}");
            return null;
        }
    }

    private static async Task RunLoadAsync(
        IReadOnlyList<DarlingServer> servers,
        Reads reads,
        IReadOnlyList<IReadOnlyList<DarlingServer>> lanes,
        ViewerReadFanOut.Scope readFanOut,
        List<Task<Action<ServerSummaryItem>?>> extras,
        bool progressive,
        Action<IReadOnlyList<ServerSummaryItem>>? paint,
        Action<List<ServerSummaryItem>> cardsRead,
        Action<FleetTotals?> totalsRead,
        ViewerLoadTimer? timer,
        Action<string>? slowLoadSink,
        Dispatcher? dispatcher)
    {
        var slots = new ServerSummaryItem?[servers.Count];
        if (progressive)
        {
            for (var i = 0; i < slots.Length; i++)
            {
                slots[i] = Placeholder(servers[i]);
            }

            Run(timer, "paint cards from the server list", () => paint?.Invoke(Snapshot(slots)));
            timer?.BookPhaseEndingNow("cards painted from the server list", 0);
        }

        var indexOf = new Dictionary<int, int>(servers.Count);
        for (var i = 0; i < servers.Count; i++)
        {
            indexOf[servers[i].ServerId] = i;
        }

        /* #3016: pool-many lanes, not fleet-many reads. A fleet wider than the pool used to render SHORT here rather than slowly: the per-server
           catch below turned each pool-exhaustion failure into an absent card. Lanes are contiguous, so a lane's servers read one after another
           and the cards stay in fleet order. */
        /* #3368, #6927: the band tiers, read once for the whole refresh, so every card agrees on the same numbers. A failed read falls back to
           the shipped pair rather than emptying the panel. */
        DeadlockRateThresholds deadlockTiers;
        try
        {
            deadlockTiers = await Tracked(timer, "deadlock tiers", reads.DeadlockTiers());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            deadlockTiers = DeadlockRateThresholds.Default;
        }

        BlockingBandThresholds blockingTiers;
        try
        {
            blockingTiers = await Tracked(timer, "blocking tiers", reads.BlockingTiers());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            blockingTiers = BlockingBandThresholds.Default;
        }

        /* #11968: every card from one fleet read, then the remaining facts from the extras read beside it. A failed fleet read is the per-server reads
           this load used to make, so one failure blanks nothing and a server whose read fails is an absent card, as before. */
        FleetCards? fleet = null;
        IReadOnlySet<int> wholeIds = new HashSet<int>();
        var stamped = new HashSet<Task<Action<ServerSummaryItem>?>>();

        /* Stamps the parts that have finished and were not stamped yet. Returns whether any part stamped something. */
        bool StampFinishedParts()
        {
            var steps = new List<Action<ServerSummaryItem>>();
            foreach (var part in extras.Where(t => t.IsCompletedSuccessfully && stamped.Add(t)))
            {
                if (part.Result is { } step)
                {
                    steps.Add(step);
                }
            }

            if (steps.Count == 0)
            {
                return false;
            }

            foreach (var server in servers.Where(s => !wholeIds.Contains(s.ServerId)))
            {
                if (slots[indexOf[server.ServerId]] is { } shown)
                {
                    foreach (var step in steps)
                    {
                        try
                        {
                            step(shown);
                        }
                        catch (Exception ex)
                        {
                            ViewerLogger.Warn("Overview", $"stamping extras on {server.DisplayName} failed: {ex.Message}");
                        }
                    }
                }
            }

            return true;
        }

        try
        {
            fleet = await Tracked(timer, "fleet summaries", reads.Fleet(servers, deadlockTiers, blockingTiers));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Overview", $"fleet summary read failed, reading each server instead: {ex.Message}");
        }

        if (fleet is not null)
        {
            foreach (var server in servers)
            {
                Set(slots, indexOf[server.ServerId], fleet.Cards.TryGetValue(server.ServerId, out var card) ? card : null);
            }

            if (progressive)
            {
                paint?.Invoke(Snapshot(slots));
            }

            /* #11968: the extras were started with the load, so they are usually in by now. Each part that has read stamps its fact on the cards in place:
               a card that is showing keeps its values and gains these, and one failed part leaves only its own fact off. A part still reading is NOT
               waited for: the cards and the fleet totals go on without it, and its fact is stamped when it arrives (see the end of this method). A card the
               fleet read returned whole already carries them. */
            wholeIds = fleet.Whole;
            StampFinishedParts();

            if (progressive)
            {
                paint?.Invoke(Snapshot(slots));
            }
        }
        else
        {
            await Task.WhenAll(lanes.Select(async lane =>
            {
                foreach (var server in lane)
                {
                    ServerSummaryItem? summary = null;
                    try
                    {
                        summary = await Tracked(timer, SummaryPhase(server), reads.Summary(server, deadlockTiers, blockingTiers));
                    }
                    catch
                    {
                        /* A per-server read failure shouldn't blank the whole grid (Lite logs + continues). */
                        summary = null;
                    }

                    Set(slots, indexOf[server.ServerId], summary);
                    if (progressive)
                    {
                        paint?.Invoke(Snapshot(slots));
                    }
                }
            }));
        }

        /* The per-server reads are done; the fleet-totals read below does not contend with them. */
        readFanOut.Release();

        var built = Snapshot(slots);
        Run(timer, "show the cards", () => cardsRead(built));

        FleetTotals? totals;
        try
        {
            totals = await Tracked(timer, "fleet totals", reads.Totals());
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Overview", $"fleet totals read failed: {ex.Message}");
            totals = null;
        }

        Run(timer, "roll-up", () => totalsRead(totals));

        if (timer is not null)
        {
            if (dispatcher is not null)
            {
                await timer.SettleLayoutAsync(dispatcher);
            }

            timer.FinishAndLog("Overview", slowLoadSink);
        }

        /* #11968: a part that was still reading when the cards and the totals went out stamps its fact when it lands, and the cards and the roll-up are
           shown again with it. A part that never lands (it ends at its read deadline, failed) leaves only its own fact off. */
        if (fleet is not null)
        {
            var late = extras.Where(t => !stamped.Contains(t)).ToList();
            while (late.Count > 0)
            {
                var landed = await Task.WhenAny(late);
                late.Remove(landed);
                if (StampFinishedParts())
                {
                    var withFact = Snapshot(slots);
                    Run(null, "show the cards", () => cardsRead(withFact));
                    Run(null, "roll-up", () => totalsRead(totals));
                }
            }
        }
    }

    /// <summary>Puts <paramref name="card"/> in a slot (#11968). A card that is showing values is never put back to Loading, or taken away, by a later step of
    /// the same load: only a slot still holding its placeholder takes a new card.</summary>
    private static void Set(ServerSummaryItem?[] slots, int slot, ServerSummaryItem? card)
    {
        if (slots[slot] is { IsLoading: false })
        {
            return;
        }

        slots[slot] = card;
    }

    private static List<ServerSummaryItem> Snapshot(ServerSummaryItem?[] slots) => slots.Where(s => s is not null).Select(s => s!).ToList();

    private static Task<T> Tracked<T>(ViewerLoadTimer? timer, string phase, Task<T> read) => timer is null ? read : timer.Track(phase, read);

    private static void Run(ViewerLoadTimer? timer, string step, Action work)
    {
        if (timer is null)
        {
            work();
            return;
        }

        timer.Step(step, work);
    }
}
