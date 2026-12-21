using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitorLite.Database;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>One timed step of a collection cycle: the name the log line and the collection_log row use, and its length.</summary>
internal readonly record struct CycleStep(string Name, long ElapsedMs);

/// <summary>
/// #5643: the collection loop's report of a cycle that missed collection slots. The same text is the Warning log
/// line and the <c>error_message</c> of the per-server <c>collection_log</c> row.
/// </summary>
/// <param name="SlotsSkipped">Whole collection intervals that passed with no cycle: the row's <c>fanout_item_count</c>.</param>
/// <param name="CycleMs">The late cycle's total length: the row's <c>duration_ms</c>.</param>
/// <param name="SlowestStep">The slowest step, or <c>wait</c> when the wait was longer: the row's <c>slowest_item</c>.</param>
/// <param name="SlowestStepMs">The slowest step's length: the row's <c>slowest_item_ms</c>.</param>
/// <param name="Message">The Warning line and the row's <c>error_message</c>.</param>
internal sealed record CycleSkipReport(int SlotsSkipped, int CycleMs, string SlowestStep, int SlowestStepMs, string Message);

/// <summary>
/// #5643: detects the slots a late cycle skipped and words the report. The loop skips a missed grid slot instead of
/// replaying it (<see cref="CollectionBackgroundService.WaitForNextCycleAsync"/>, #4728). Static with no clock, so a
/// test drives it with the stamps a fake-clock wait returns.
/// </summary>
internal static class CollectionCycleSkip
{
    /// <summary>The <c>collection_log.collector_name</c> of a skipped-slots row. Not a collector: readers that summarise
    /// the log leave it out of collector lists, rates, streaks and "last success". The row reads (the Collection Log grid
    /// and <c>get_collection_log</c>) show it, filterable by <c>status = SKIPPED</c>, and <c>get_collection_log</c> counts
    /// it in <c>skipped_cycle_rows</c> and not in <c>run_count</c> (#5731).</summary>
    internal const string CollectorName = CollectionRunSql.CycleRowCollectorName;

    /// <summary>The <c>collection_log.status</c> of a skipped-slots row.</summary>
    internal const string Status = "SKIPPED";

    /// <summary>The step name the row carries when the cycle was short and the wait between cycles overran.</summary>
    internal const string WaitStepName = "wait";

    /// <summary>
    /// The whole intervals between the expected next slot and the stamp the wait returned. 0 for a stamp less than one
    /// interval off or before the expected slot (#4732: a backward clock step re-anchors the grid, not a skipped slot).
    /// </summary>
    internal static int CountSkippedSlots(DateTime previousCycleStart, DateTime nextCycleStart, TimeSpan interval)
    {
        if (interval <= TimeSpan.Zero)
        {
            return 0;
        }

        var expected = previousCycleStart + interval;
        var ahead = nextCycleStart - expected;
        if (ahead < interval)
        {
            return 0;
        }

        return (int)Math.Min(int.MaxValue, ahead.Ticks / interval.Ticks);
    }

    /// <summary>
    /// The report for a cycle that skipped <paramref name="slotsSkipped"/> slots, or null for none. The cycle is a cause
    /// when it ran a whole interval or more, the wait when it ran past its slot by a whole interval or more (sleep,
    /// hibernate, forward clock step). <paramref name="housekeeping"/> (from <see cref="HousekeepingLedger.Overlapping"/>)
    /// and <paramref name="storeLockHolder"/> each add a sentence naming them.
    /// </summary>
    internal static CycleSkipReport? Build(
        int slotsSkipped, TimeSpan cycleElapsed, TimeSpan waitElapsed, IReadOnlyList<CycleStep> steps, TimeSpan interval,
        DateTime? previousCycleStart = null, DateTime? nextCycleStart = null,
        IReadOnlyList<HousekeepingEntry>? housekeeping = null, StoreLockHolder? storeLockHolder = null)
    {
        var report = BuildCycleReport(slotsSkipped, cycleElapsed, waitElapsed, steps, interval, previousCycleStart, nextCycleStart);
        if (report == null || housekeeping == null || housekeeping.Count == 0)
        {
            return report;
        }

        /* #5731: housekeeping runs on its own loops, so the cycle's own steps no longer show it. Only a gap that a
           housekeeping step overlapped gets the extra sentences; with none the message is the cycle's alone. */
        return report with { Message = report.Message + HousekeepingSentence(housekeeping, storeLockHolder) };
    }

    /// <summary>
    /// " Housekeeping in that window: archival 252s, retention 3s." The longest four by name (a name that ran twice is
    /// summed), then the store write-lock holder. No equals sign: the baseline marker read keys on one.
    /// </summary>
    private static string HousekeepingSentence(IReadOnlyList<HousekeepingEntry> entries, StoreLockHolder? holder)
    {
        var byName = entries
            .GroupBy(e => e.Name)
            .Select(g => (Name: g.Key, Ms: (long)g.Sum(e => e.Length.TotalMilliseconds),
                Failed: g.Any(e => e.Failed), Running: g.Any(e => e.Running)))
            .OrderByDescending(g => g.Ms)
            .Take(4)
            .Select(g => g.Name.Replace('_', ' ') + " " + Format(g.Ms)
                + (g.Failed ? " (failed)" : "") + (g.Running ? " (still running)" : ""));
        var sentence = " Housekeeping in that window: " + string.Join(", ", byName) + ".";
        if (holder != null)
        {
            sentence += " The store " + (holder.Write ? "write" : "read") + " lock was held by " + holder.Name + " for "
                + Format((long)holder.Held.TotalMilliseconds) + " when this was written.";
        }

        return sentence;
    }

    private static CycleSkipReport? BuildCycleReport(
        int slotsSkipped, TimeSpan cycleElapsed, TimeSpan waitElapsed, IReadOnlyList<CycleStep> steps, TimeSpan interval,
        DateTime? previousCycleStart, DateTime? nextCycleStart)
    {
        if (slotsSkipped <= 0)
        {
            return null;
        }

        var cycleMs = ClampMs(cycleElapsed.TotalMilliseconds);
        var waitMs = ClampMs(waitElapsed.TotalMilliseconds);
        var intervalText = Format((long)interval.TotalMilliseconds);

        var timeLeftAfterCycle = interval > cycleElapsed ? interval - cycleElapsed : TimeSpan.Zero;
        var cycleCaused = cycleElapsed >= interval;
        var waitCaused = waitElapsed - timeLeftAfterCycle >= interval;

        var slowest = steps.Where(s => s.ElapsedMs > 0).OrderByDescending(s => s.ElapsedMs).Take(3).ToList();
        var listed = slowest.Count == 0
            ? "none timed"
            : string.Join(", ", slowest.Select(s => s.Name.Replace('_', ' ') + " " + Format(s.ElapsedMs)));
        var top = slowest.Count == 0 ? new CycleStep("collectors", 0) : slowest[0];
        var gap = GapSentence(previousCycleStart, nextCycleStart);

        if (cycleCaused && waitCaused)
        {
            var both = string.Create(CultureInfo.InvariantCulture,
                $"Collection cycle took {Format(cycleMs)} and the wait overran, so {CountText.Plural(slotsSkipped, "collection slot")} {(slotsSkipped == 1 ? "was" : "were")} skipped across the two. Slowest steps: {listed}. The wait lasted {Format(waitMs)} against a {intervalText} interval; the computer may have slept or hibernated, or the clock stepped forward.{gap}");
            return waitMs > top.ElapsedMs
                ? new CycleSkipReport(slotsSkipped, cycleMs, WaitStepName, waitMs, both)
                : new CycleSkipReport(slotsSkipped, cycleMs, top.Name, ClampMs(top.ElapsedMs), both);
        }

        if (cycleCaused)
        {
            var message = string.Create(CultureInfo.InvariantCulture,
                $"Collection cycle took {Format(cycleMs)}, so {CountText.Plural(slotsSkipped, "collection slot")} {(slotsSkipped == 1 ? "was" : "were")} skipped. Slowest steps: {listed}.{gap}");
            return new CycleSkipReport(slotsSkipped, cycleMs, top.Name, ClampMs(top.ElapsedMs), message);
        }

        var overran = string.Create(CultureInfo.InvariantCulture,
            $"Collection wait overran: it lasted {Format(waitMs)} against a {intervalText} interval, so {CountText.Plural(slotsSkipped, "collection slot")} {(slotsSkipped == 1 ? "was" : "were")} skipped. The cycle itself took {Format(cycleMs)}; the computer may have slept or hibernated, or the clock stepped forward.{gap}");
        return new CycleSkipReport(slotsSkipped, cycleMs, WaitStepName, waitMs, overran);
    }

    /// <summary>" The gap ran from X UTC to Y UTC.", or nothing when either stamp is missing. No equals sign: the baseline
    /// marker read keys on one.</summary>
    private static string GapSentence(DateTime? from, DateTime? to)
        => from.HasValue && to.HasValue
            ? string.Create(CultureInfo.InvariantCulture,
                $" The gap ran from {from.Value:yyyy-MM-dd HH:mm:ss} UTC to {to.Value:yyyy-MM-dd HH:mm:ss} UTC.")
            : "";

    /// <summary>Milliseconds below one second, one decimal below ten seconds, whole seconds from ten seconds up.</summary>
    internal static string Format(long ms)
    {
        if (ms < 1000)
        {
            return ms.ToString(CultureInfo.InvariantCulture) + "ms";
        }

        return ms < 10_000
            ? (ms / 1000.0).ToString("0.#", CultureInfo.InvariantCulture) + "s"
            : Math.Round(ms / 1000.0).ToString("0", CultureInfo.InvariantCulture) + "s";
    }

    private static int ClampMs(double ms) => (int)Math.Clamp(ms, 0, int.MaxValue);
}
