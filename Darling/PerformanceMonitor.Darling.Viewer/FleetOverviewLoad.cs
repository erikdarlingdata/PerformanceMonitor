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

    /// <summary>
    /// The reads the Overview waits for. <see cref="Fleet"/> reads every server's card in one set-based pass (#11968) and stamps the registry facts on
    /// each. <see cref="Extras"/> adds the facts the pass leaves off, one server at a time, after the cards are showing. <see cref="Summary"/> reads one
    /// server whole: it is the path a failed fleet read falls back to.
    /// </summary>
    internal sealed record Reads(
        Func<Task<DeadlockRateThresholds>> DeadlockTiers,
        Func<Task<BlockingBandThresholds>> BlockingTiers,
        Func<IReadOnlyList<DarlingServer>, DeadlockRateThresholds, BlockingBandThresholds, Task<FleetCards>> Fleet,
        Func<ServerSummaryItem, Task> Extras,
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

    /// <summary>The phase name of one server's extra facts in the slow-load line (#11968).</summary>
    internal static string ExtrasPhase(DarlingServer server) => $"server extras {server.DisplayName}";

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
        var lanes = ViewerReadFanOut.Lanes(servers);
        using var readFanOut = ViewerReadFanOut.Of(lanes.Count);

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

        /* #11968: every card from one fleet read, then each card's remaining facts one server at a time. A failed fleet read is the per-server reads
           this load used to make, so one failure blanks nothing and a server whose read fails is an absent card, as before. */
        FleetCards? fleet = null;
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
                slots[indexOf[server.ServerId]] = fleet.Cards.TryGetValue(server.ServerId, out var card) ? card : null;
            }

            if (progressive)
            {
                paint?.Invoke(Snapshot(slots));
            }
        }

        await Task.WhenAll(lanes.Select(async lane =>
        {
            foreach (var server in lane)
            {
                var slot = indexOf[server.ServerId];
                ServerSummaryItem? summary = null;
                try
                {
                    if (fleet is null)
                    {
                        summary = await Tracked(timer, SummaryPhase(server), reads.Summary(server, deadlockTiers, blockingTiers));
                    }
                    else if (slots[slot] is { } card)
                    {
                        summary = card;
                        if (!fleet.Whole.Contains(server.ServerId))
                        {
                            await Tracked(timer, ExtrasPhase(server), reads.Extras(card));
                        }
                    }
                }
                catch
                {
                    /* A per-server read failure shouldn't blank the whole grid (Lite logs + continues). */
                    summary = null;
                }

                slots[slot] = summary;
                if (progressive)
                {
                    paint?.Invoke(Snapshot(slots));
                }
            }
        }));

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
    }

    private static List<ServerSummaryItem> Snapshot(ServerSummaryItem?[] slots) => slots.Where(s => s is not null).Select(s => s!).ToList();

    private static Task<T> Tracked<T>(ViewerLoadTimer? timer, string phase, Task<T> read) => timer is null ? read : timer.Track(phase, read);

    private static Task Tracked(ViewerLoadTimer? timer, string phase, Task read) => timer is null ? read : timer.Track(phase, read);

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
