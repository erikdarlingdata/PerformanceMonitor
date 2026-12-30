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
/// #11954: the fleet Overview's load, with no window and no store of its own so a test drives it with held reads. Cards
/// paint from the server list at once as "Loading" cards, and each is replaced by its own read's card as it returns, so one
/// slow read holds one card. One <see cref="ViewerLoadTimer"/> names every read and writes the slow-load line.
/// </summary>
internal static class FleetOverviewLoad
{
    /// <summary>The cards one fleet read returned (#11968): a card per server, and the ids whose card is already whole (read per server, with the
    /// facts <see cref="Reads.Extras"/> would add).</summary>
    internal sealed record FleetCards(IReadOnlyDictionary<int, ServerSummaryItem> Cards, IReadOnlySet<int> Whole);

    /// <summary>One kind of fact the fleet read leaves off a card (#11968), read for every listed server at once. <see cref="Read"/> returns the step that
    /// stamps the fact on a card, or takes it off a card that has none. <see cref="Clear"/> takes it off when the read fails. A part that fails leaves only
    /// its own fact off the cards, and the others stand. <see cref="Label"/> names the part while it is still being read, and when it could not be read.</summary>
    internal sealed record ExtrasPart(
        string Phase, Func<IReadOnlyList<DarlingServer>, Task<ExtrasRead>> Read, Action<ServerSummaryItem> Clear, string Label)
    {
        /// <summary>A part whose read answers for every server or fails as a whole.</summary>
        internal ExtrasPart(
            string phase, Func<IReadOnlyList<DarlingServer>, Task<Action<ServerSummaryItem>>> read, Action<ServerSummaryItem> clear, string label)
            : this(phase, async servers => new ExtrasRead(await read(servers), new HashSet<int>()), clear, label)
        {
        }
    }

    /// <summary>One part's answer: the step that stamps its fact, and the ids of the servers the read could not answer for (#13925).</summary>
    internal sealed record ExtrasRead(Action<ServerSummaryItem> Step, IReadOnlySet<int> NotRead);

    /// <summary>One part's last good step, and the registrations its read covered. A server that was not in it gets no kept fact.</summary>
    internal sealed record KeptStep(Action<ServerSummaryItem> Step, IReadOnlySet<(int ServerId, DateTime? RegisteredAt)> Covered)
    {
        internal bool Covers(DarlingServer server) => Covered.Contains((server.ServerId, server.RegisteredAt));
    }

    /// <summary>#13911: each part's last good step, by <see cref="ExtrasPart.Phase"/>, stamped on a reload's cards until that part's new read ends. One
    /// per store (<see cref="ViewerDataService.OverviewFacts"/>), so a fact of one store never reaches another's cards.</summary>
    internal sealed class KeptFacts
    {
        private readonly Dictionary<string, KeptStep> _steps = new(StringComparer.Ordinal);

        internal KeptStep? Get(string phase)
        {
            lock (_steps)
            {
                return _steps.GetValueOrDefault(phase);
            }
        }

        internal void Set(string phase, KeptStep? step)
        {
            lock (_steps)
            {
                if (step is null)
                {
                    _steps.Remove(phase);
                }
                else
                {
                    _steps[phase] = step;
                }
            }
        }

        /// <summary>Drops the steps of parts that this load does not read, so a part that comes back later starts without an old fact.</summary>
        internal void KeepOnly(IEnumerable<string> phases)
        {
            lock (_steps)
            {
                foreach (var gone in _steps.Keys.Except(phases, StringComparer.Ordinal).ToList())
                {
                    _steps.Remove(gone);
                }
            }
        }
    }

    /// <summary>
    /// The reads the Overview waits for. <see cref="Fleet"/> reads every server's card in one set-based pass (#11968). It starts with the
    /// tier reads and awaits them only to stamp the cards (#13938), so a card it returns carries both. A tier read that fails gives the shipped tiers.
    /// <see cref="Extras"/> are facts the pass leaves off, each read for the whole fleet beside it. <see cref="Summary"/>
    /// reads one server whole and is the fallback when the fleet read fails.
    /// </summary>
    internal sealed record Reads(
        Func<Task<DeadlockRateThresholds>> DeadlockTiers,
        Func<Task<BlockingBandThresholds>> BlockingTiers,
        Func<IReadOnlyList<DarlingServer>, Task<DeadlockRateThresholds>, Task<BlockingBandThresholds>, Task<FleetCards>> Fleet,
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

    /// <summary>The phase name of the fleet read in the slow-load line.</summary>
    internal const string FleetPhase = "fleet summaries";

    /// <summary>The phase name of one server's summary read in the slow-load line.</summary>
    internal static string SummaryPhase(DarlingServer server) => $"server summary {server.DisplayName}";

    /// <summary>
    /// Runs the load. <paramref name="paint"/> gets the cards in fleet order (placeholders and finished) when
    /// <paramref name="progressive"/>, at the start and after every finished read. <paramref name="cardsRead"/> gets the
    /// finished cards once every summary read is in, without servers whose read failed. <paramref name="totalsRead"/> gets
    /// the fleet totals (null when that read failed). <paramref name="layOut"/> builds and lays out the cards, so the slow-load line names that
    /// apart from the drawing (#13958). Callbacks run on the caller's context, one at a time.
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
        Dispatcher? dispatcher = null,
        KeptFacts? kept = null,
        Action<IReadOnlyList<string>>? stillReading = null,
        Action<IReadOnlyList<string>>? notRead = null,
        Action? layOut = null)
    {
        /* #13911: taken before the reads start, as a read that ends replaces or drops its entry. */
        kept?.KeepOnly(reads.Extras.Select(part => part.Phase));
        var earlier = reads.Extras.Select(part => kept?.Get(part.Phase)).ToList();

        /* #11968: the extras start with the load, beside the tiers and the fleet read. The cards and the totals do not wait for them, and the load
           does not end before they have: a part that is slow stamps its own fact when it lands. */
        var lanes = ViewerReadFanOut.Lanes(servers);
        using var readFanOut = ViewerReadFanOut.Of(lanes.Count);
        var extras = reads.Extras.Select(part => ReadPartAsync(timer, part, servers, kept)).ToList();
        try
        {
            await RunLoadAsync(servers, reads, lanes, readFanOut, extras, earlier, progressive, paint, cardsRead, totalsRead, timer, slowLoadSink, dispatcher, stillReading, notRead, layOut);
        }
        finally
        {
            await Task.WhenAll(extras);
        }
    }

    /// <summary>One extras part's read. A failure is logged and is null: that part's fact stays off the cards and nothing else changes.
    /// A cancellation is not caught, so a cancelled load still ends.</summary>
    private static async Task<ExtrasRead?> ReadPartAsync(
        ViewerLoadTimer? timer, ExtrasPart part, IReadOnlyList<DarlingServer> servers, KeptFacts? kept)
    {
        try
        {
            var read = await Tracked(timer, part.Phase, part.Read(servers));
            kept?.Set(part.Phase, new KeptStep(
                read.Step, servers.Where(s => !read.NotRead.Contains(s.ServerId)).Select(s => (s.ServerId, s.RegisteredAt)).ToHashSet()));
            return read;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Overview", $"{part.Phase} read failed, leaving it off the cards: {ex.Message}");
            kept?.Set(part.Phase, null);
            return null;
        }
    }

    private static async Task RunLoadAsync(
        IReadOnlyList<DarlingServer> servers,
        Reads reads,
        IReadOnlyList<IReadOnlyList<DarlingServer>> lanes,
        ViewerReadFanOut.Scope readFanOut,
        List<Task<ExtrasRead?>> extras,
        List<KeptStep?> earlier,
        bool progressive,
        Action<IReadOnlyList<ServerSummaryItem>>? paint,
        Action<List<ServerSummaryItem>> cardsRead,
        Action<FleetTotals?> totalsRead,
        ViewerLoadTimer? timer,
        Action<string>? slowLoadSink,
        Dispatcher? dispatcher,
        Action<IReadOnlyList<string>>? stillReading,
        Action<IReadOnlyList<string>>? notRead,
        Action? layOut)
    {
        var slots = new ServerSummaryItem?[servers.Count];
        /* Told apart over every server of the load, so a server whose own read fails still counts as another one with the name. */
        var shownNames = ServerPickerLabels.Of(servers.Select(s => (s.DisplayName, s.ServerName)).ToList());
        if (progressive)
        {
            for (var i = 0; i < slots.Length; i++)
            {
                Set(slots, i, Placeholder(servers[i]), shownNames[i]);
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
        /* #12862, #13938: the tiers, the fleet totals and the fleet read start together. No card shows before both tiers have ended,
           as the bands come from them. */
        var deadlockRead = ReadOrAsync(timer, "deadlock tiers", reads.DeadlockTiers, DeadlockRateThresholds.Default);
        var blockingRead = ReadOrAsync(timer, "blocking tiers", reads.BlockingTiers, BlockingBandThresholds.Default);
        var totalsReading = ReadTotalsAsync(timer, reads.Totals);
        var fleetRead = ReadFleetAsync(timer, () => reads.Fleet(servers, deadlockRead, blockingRead));
        var deadlockTiers = await deadlockRead;
        var blockingTiers = await blockingRead;

        /* #11968: every card from one fleet read, then the remaining facts from the extras read beside it. A failed fleet read is the per-server reads
           this load used to make, so one failure blanks nothing and a server whose read fails is an absent card, as before. */
        var fleet = await fleetRead;
        IReadOnlySet<int> wholeIds = new HashSet<int>();
        var stamped = new HashSet<Task<ExtrasRead?>>();

        void Stamp(Action<ServerSummaryItem> step, Func<DarlingServer, bool>? only = null)
        {
            foreach (var server in servers.Where(s => !wholeIds.Contains(s.ServerId) && only?.Invoke(s) != false))
            {
                if (slots[indexOf[server.ServerId]] is { } shown)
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

        /* Stamps the parts that have finished and were not stamped yet. A failed part takes off the earlier fact its cards were given.
           Returns whether any card changed. */
        bool StampFinishedParts()
        {
            var changed = false;
            for (var i = 0; i < extras.Count; i++)
            {
                if (!extras[i].IsCompletedSuccessfully || !stamped.Add(extras[i]))
                {
                    continue;
                }

                if (extras[i].Result is { } read)
                {
                    Stamp(read.Step);
                    changed = true;
                }
                else if (earlier[i] is not null)
                {
                    Stamp(reads.Extras[i].Clear);
                    changed = true;
                }
            }

            /* #13958: a card on screen keeps its container, so it reads the new facts only when its item says so. */
            if (changed)
            {
                Stamp(card => card.NotifyStamped());
            }

            return changed;
        }

        /* #13925: the name of a finished part that some card has no answer from, null when every card has one. A card the fleet read returned whole
           does not need the part. */
        string? NotReadName(int i)
        {
            var read = extras[i].Result;
            var count = servers.Count(s => !wholeIds.Contains(s.ServerId) && read?.NotRead.Contains(s.ServerId) != false);
            var label = reads.Extras[i].Label;
            return count == 0 ? null : read is null || count == servers.Count ? label : $"{label} ({count} of {servers.Count} servers)";
        }

        /* Says the parts still being read that have no earlier fact for every card, and the finished parts that were not read for every card. After a
           failed fleet read both are empty: the per-server reads carry these facts. Returns whether either differs from the one said last. */
        IReadOnlyList<string> saidReading = [];
        IReadOnlyList<string> saidNotRead = [];
        bool SayWhatIsMissing()
        {
            var reading = new List<string>();
            var missing = new List<string>();
            for (var i = 0; fleet is not null && i < extras.Count; i++)
            {
                if (stamped.Contains(extras[i]))
                {
                    if (NotReadName(i) is { } name)
                    {
                        missing.Add(name);
                    }
                }
                else if (servers.Any(s => !wholeIds.Contains(s.ServerId) && earlier[i]?.Covers(s) != true))
                {
                    reading.Add(reads.Extras[i].Label);
                }
            }

            var differs = (stillReading is not null && !reading.SequenceEqual(saidReading, StringComparer.Ordinal))
                || (notRead is not null && !missing.SequenceEqual(saidNotRead, StringComparer.Ordinal));
            saidReading = reading;
            saidNotRead = missing;
            stillReading?.Invoke(reading);
            notRead?.Invoke(missing);
            return differs;
        }

        if (fleet is not null)
        {
            foreach (var server in servers)
            {
                var slot = indexOf[server.ServerId];
                Set(slots, slot, fleet.Cards.TryGetValue(server.ServerId, out var card) ? card : null, shownNames[slot]);
            }

            wholeIds = fleet.Whole;
            if (progressive)
            {
                SayWhatIsMissing();
                paint?.Invoke(Snapshot(slots));
            }

            /* #11968: the extras were started with the load, so they are usually in by now. Each part that has read stamps its fact on the cards in place:
               a card that is showing keeps its values and gains these, and one failed part leaves only its own fact off. A part still reading is NOT
               waited for: the cards and the fleet totals go on without it, and its fact is stamped when it arrives (see the end of this method). A card the
               fleet read returned whole already carries them. */
            StampFinishedParts();

            /* #13911: a part still reading shows its last good fact until it ends, on the servers that fact was read for. */
            for (var i = 0; i < extras.Count; i++)
            {
                if (!stamped.Contains(extras[i]) && earlier[i] is { } last)
                {
                    Stamp(last.Step, last.Covers);
                }
            }

            if (progressive)
            {
                SayWhatIsMissing();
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

                    var slot = indexOf[server.ServerId];
                    Set(slots, slot, summary, shownNames[slot]);
                    if (progressive)
                    {
                        paint?.Invoke(Snapshot(slots));
                    }
                }
            }));
        }

        /* The per-server reads are done. */
        readFanOut.Release();

        var built = Snapshot(slots);
        SayWhatIsMissing();
        Run(timer, "show the cards", () => cardsRead(built));

        var totals = await totalsReading;

        Run(timer, "roll-up", () => totalsRead(totals));

        if (timer is not null)
        {
            if (layOut is not null)
            {
                timer.Step("build and lay out the cards", layOut);
            }

            if (dispatcher is not null)
            {
                await timer.SettleLayoutAsync(dispatcher);
            }

            timer.FinishAndLog("Overview", slowLoadSink);
        }

        /* #11968: a part that was still reading when the cards and the totals went out stamps its fact when it lands, and the cards and the roll-up are
           shown again with it. A part that fails leaves only its own fact off. */
        if (fleet is not null)
        {
            var late = extras.Where(t => !stamped.Contains(t)).ToList();
            while (late.Count > 0)
            {
                var landed = await Task.WhenAny(late);
                late.Remove(landed);
                var changed = StampFinishedParts();
                if (SayWhatIsMissing() | changed)
                {
                    var withFact = Snapshot(slots);
                    Run(null, "show the cards", () => cardsRead(withFact));
                    Run(null, "roll-up", () => totalsRead(totals));
                }
            }
        }
    }

    /// <summary>A tiers read that falls back to <paramref name="fallback"/> when it fails. A cancellation is not caught.</summary>
    private static async Task<T> ReadOrAsync<T>(ViewerLoadTimer? timer, string phase, Func<Task<T>> read, T fallback)
    {
        try
        {
            return await Tracked(timer, phase, read());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return fallback;
        }
    }

    /// <summary>The fleet read's cards, null when it failed. A cancellation is not caught.</summary>
    private static async Task<FleetCards?> ReadFleetAsync(ViewerLoadTimer? timer, Func<Task<FleetCards>> read)
    {
        try
        {
            return await Tracked(timer, FleetPhase, read());
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Overview", $"fleet summary read failed, reading each server instead: {ex.Message}");
            return null;
        }
    }

    /// <summary>The fleet totals, null when the read failed.</summary>
    private static async Task<FleetTotals?> ReadTotalsAsync(ViewerLoadTimer? timer, Func<Task<FleetTotals>> read)
    {
        try
        {
            return await Tracked(timer, "fleet totals", read());
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("Overview", $"fleet totals read failed: {ex.Message}");
            return null;
        }
    }

    /// <summary>Puts <paramref name="card"/> in a slot (#11968). A card that is showing values is never put back to Loading, or taken away, by a later step of
    /// the same load: only a slot still holding its placeholder takes a new card.</summary>
    private static void Set(ServerSummaryItem?[] slots, int slot, ServerSummaryItem? card, string shownName)
    {
        if (slots[slot] is { IsLoading: false })
        {
            return;
        }

        card?.ShownName = shownName;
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
