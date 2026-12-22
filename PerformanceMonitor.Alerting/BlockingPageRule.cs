using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// #7083: when a Blocking Detected alert pages, for SQL Server (<see cref="AlertEngine"/>) and the PostgreSQL
/// target path alike. A blocking event is one blocked session with its longest wait, so the figures here are
/// events and the longest wait among them, never raw reports.
///
/// <para>Two separate reasons to page:</para>
/// <list type="bullet">
/// <item><b>Count arm:</b> at least <c>countThreshold</c> events in the window (default 3) AND the worst wait
/// among them at least <see cref="CountArmWorstWaitFloorMs"/> (15 seconds, fixed), with a wait that long that no page has
/// covered yet. Three two-second blips do not page.</item>
/// <item><b>Long-event route:</b> any one event whose own wait is at or over the wait bar
/// (<c>blockingWaitSecondsThreshold</c>, 60 seconds by default) that no page has covered yet, whatever the count or
/// its watermark. A bar of 0 turns the route off, together with the snapshot wait arm it is the same setting for.</item>
/// </list>
/// The window is the rolling <see cref="AlertEngine.RollingCountWindowHours"/>. The count arm's edge trigger and watermark
/// are <see cref="RollingCountAlertGate"/>'s, and one cooldown covers both arms. Each arm remembers the start of the newest
/// wait of its kind that a page covered (#12630): the wait bar for the long-event arm, 15 seconds for the count arm. A page by
/// either arm moves both, so a wait that goes on is one page and a later short block is none.
/// </summary>
public static class BlockingPageRule
{
    /// <summary>The shipped count bar since #7083 (it was 1). One place for Darling, Lite, the Viewer and the web form.</summary>
    public const int CountThresholdDefault = 3;

    /// <summary>The shipped wait bar since #7083, in seconds (it was 0, off).</summary>
    public const int WaitSecondsThresholdDefault = 60;

    /// <summary>The worst wait the count arm needs among its events (#7083). A fixed rule, not a setting.</summary>
    public const long CountArmWorstWaitFloorMs = 15_000;

    /// <summary>One sweep's answer: <see cref="RollingCountAlertGate.Decision"/>'s three values and the two covered-wait marks
    /// to keep (<see cref="NewestLongWaitStamp"/>, <see cref="NewestCountWaitStamp"/>).</summary>
    public readonly record struct Decision(bool Fire, bool Active, int Watermark, int LongWaitMark, int CountWaitMark);

    /// <summary>
    /// Runs the gate for one sweep. When the count reaches the threshold but neither arm is met, or the only waits that met
    /// one are covered by an earlier page, no page is raised and no incident is opened. An incident that is already open
    /// stays open, so the Cleared row still arrives when the count falls under the threshold.
    /// <paramref name="newestLongWaitStamp"/> is this window's newest wait at the bar and <paramref name="longWaitMark"/> the
    /// newest one a page has covered. <paramref name="newestCountWaitStamp"/> and <paramref name="countWaitMark"/> are the
    /// same pair for waits at <see cref="CountArmWorstWaitFloorMs"/>. The marks move only on a fire, so a wait that arrives
    /// inside the cooldown pages when it elapses.
    /// </summary>
    public static Decision Evaluate(
        int count, int countThreshold, long worstWaitMs, int waitBarSeconds,
        int watermark, bool cooldownElapsed, bool suppressed, bool wasActive,
        int newestLongWaitStamp, int longWaitMark,
        int newestCountWaitStamp, int countWaitMark)
    {
        bool longEvent = waitBarSeconds > 0 && count > 0 && worstWaitMs >= waitBarSeconds * 1000L;
        bool countArm = count >= countThreshold && worstWaitMs >= CountArmWorstWaitFloorMs;
        /* An empty window forgets the marks, so a stamp from a clock that ran ahead cannot hold an arm shut. */
        int keptMark = count == 0 ? 0 : longWaitMark;
        int keptCountMark = count == 0 ? 0 : countWaitMark;
        int tolerance = (int)NewEventAdvance.TotalSeconds;

        if (longEvent || countArm)
        {
            bool countNew = countArm && newestCountWaitStamp > keptCountMark + tolerance;
            bool longDue = longEvent && newestLongWaitStamp > keptMark + tolerance;
            bool fire = ((countNew && count > watermark) || longDue) && cooldownElapsed && !suppressed;
            return new Decision(
                fire,
                /* Covered waits open nothing, so no Cleared follows a page that never went out. A watermark above 0 is a
                   page not yet cleared: a restart forgets wasActive and keeps the watermark. */
                Active: wasActive || watermark > 0 || countNew || longDue,
                Watermark: fire ? count : Math.Min(watermark, count),
                LongWaitMark: fire ? Math.Max(keptMark, newestLongWaitStamp) : keptMark,
                CountWaitMark: fire ? Math.Max(keptCountMark, newestCountWaitStamp) : keptCountMark);
        }

        if (count >= countThreshold)
        {
            return new Decision(
                Fire: false, Active: wasActive, Watermark: wasActive ? Math.Min(watermark, count) : 0, keptMark, keptCountMark);
        }

        var gate = RollingCountAlertGate.Evaluate(count, countThreshold, watermark, cooldownElapsed, suppressed);
        return new Decision(gate.Fire, gate.Active, gate.Watermark, keptMark, keptCountMark);
    }

    /* Seconds since 2020 fit the watermark's integer column past 2080. */
    private static readonly DateTime LongWaitStampEpoch = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// The start (event time minus wait time) of the newest of <paramref name="events"/> whose wait is at or over the bar,
    /// in whole seconds since 2020. 0 when the route is off or none meets it.
    /// </summary>
    public static int NewestLongWaitStamp(IEnumerable<BlockedProcessAlertRow> events, int waitBarSeconds)
    {
        if (waitBarSeconds <= 0)
        {
            return 0;
        }

        int newest = 0;
        foreach (var e in events)
        {
            if (e.EventTime is { } time && e.WaitTimeMs >= waitBarSeconds * 1000L)
            {
                newest = Math.Max(newest, LongWaitStamp(time.AddMilliseconds(-e.WaitTimeMs)));
            }
        }

        return newest;
    }

    /// <summary><see cref="NewestLongWaitStamp"/> at the count arm's <see cref="CountArmWorstWaitFloorMs"/>.</summary>
    public static int NewestCountWaitStamp(IEnumerable<BlockedProcessAlertRow> events) =>
        NewestLongWaitStamp(events, (int)(CountArmWorstWaitFloorMs / 1000));

    /// <summary>A wait start as a covered-wait mark stores it.</summary>
    public static int LongWaitStamp(DateTime waitStart) =>
        (int)Math.Clamp((waitStart - LongWaitStampEpoch).TotalSeconds, 0, int.MaxValue - 60);

    /// <summary>
    /// #7083: true when the count reached the count bar but no page is due, because every event's wait is under
    /// <see cref="CountArmWorstWaitFloorMs"/> and none is at the long-event bar. That window is held for the digest.
    /// False when a count bar of 0 turns the arm off, when the server is silenced (<paramref name="suppressed"/>), and
    /// when a Blocking Detected incident is already open (<paramref name="wasActive"/>). A page only waiting out its
    /// cooldown or watermark is not this case, since its worst wait is over the floor.
    /// </summary>
    public static bool IsHeldBack(
        int count, int countThreshold, long worstWaitMs, int waitBarSeconds, bool wasActive, bool suppressed)
    {
        if (countThreshold <= 0 || count < countThreshold || wasActive || suppressed)
        {
            return false;
        }

        bool longEvent = waitBarSeconds > 0 && worstWaitMs >= waitBarSeconds * 1000L;
        return !longEvent && worstWaitMs < CountArmWorstWaitFloorMs;
    }

    /// <summary>
    /// How much newer than the last held row's observation an event must be to count as new: the two seconds
    /// <see cref="BlockingWaits.WaitStartToleranceMs"/> uses, so a continuing wait whose derived start wobbles by report
    /// jitter is not a new event.
    /// </summary>
    public static readonly TimeSpan NewEventAdvance = TimeSpan.FromMilliseconds(BlockingWaits.WaitStartToleranceMs);

    /// <summary>
    /// The held-fire gate for one server: true, and both stamps written, when <see cref="IsHeldBack"/> holds, no held
    /// row was written for <paramref name="key"/> inside <paramref name="cooldown"/>, and the window holds an event newer
    /// than the one the last held row was written for. The count and worst wait come from the rolling hour, so without the
    /// observation one burst would be re-recorded every cooldown until it aged out (#7083). Neither stamp is the page
    /// cooldown, so a real page right after a held row goes out at once. <paramref name="newestEventUtc"/> is the start
    /// of the newest wait in the window (the newest capture on the PostgreSQL path). A restart forgets both stamps.
    /// </summary>
    public static bool TryHold(
        ConcurrentDictionary<string, DateTime> lastHold, ConcurrentDictionary<string, DateTime> lastHoldObservation,
        string key, DateTime now, TimeSpan cooldown, DateTime newestEventUtc,
        int count, int countThreshold, long worstWaitMs, int waitBarSeconds, bool wasActive, bool suppressed)
    {
        if (!IsHeldBack(count, countThreshold, worstWaitMs, waitBarSeconds, wasActive, suppressed))
        {
            return false;
        }

        if (LastFiredStamp.TryGet(lastHold, key, now, out var last) && now - last < cooldown)
        {
            return false;
        }

        if (lastHoldObservation.TryGetValue(key, out var observed) && newestEventUtc <= observed + NewEventAdvance)
        {
            return false;
        }

        lastHold[key] = now;
        lastHoldObservation[key] = newestEventUtc;
        return true;
    }

    /// <summary>
    /// The start of the newest wait among <paramref name="events"/> (event time minus wait time), the observation a held row
    /// is written against. A row with no event time is left out, and <see cref="DateTime.MinValue"/> is returned when none
    /// has one. Real rows always carry one: the blocked-process-report collector keeps only events with a timestamp and the
    /// DMV snapshot collector stamps <c>event_time</c> with the collection time (#7083).
    /// </summary>
    public static DateTime NewestWaitStart(IEnumerable<BlockedProcessAlertRow> events)
    {
        var newest = DateTime.MinValue;
        foreach (var e in events)
        {
            if (e.EventTime is { } time)
            {
                var start = time.AddMilliseconds(-Math.Max(0, e.WaitTimeMs));
                if (start > newest)
                {
                    newest = start;
                }
            }
        }

        return newest;
    }

    /// <summary>
    /// The digest line for a held fire: "14 blocking events, worst wait 9 s, longest chain 2". On the PostgreSQL path
    /// the events are root blockers (<paramref name="rootBlockers"/>).
    /// </summary>
    public static string HoldReason(int count, long worstWaitMs, int longestChain, bool rootBlockers = false)
    {
        string noun = rootBlockers
            ? (count == 1 ? "root blocker" : "root blockers")
            : (count == 1 ? "blocking event" : "blocking events");
        string seconds = (Math.Max(0, worstWaitMs) / 1000.0).ToString("0.#", CultureInfo.InvariantCulture);
        return $"{count} {noun}, worst wait {seconds} s, longest chain {Math.Max(1, longestChain)}";
    }

    /// <summary>
    /// The longest blocking chain among the events of one window, in blocked sessions stacked behind a root
    /// (A blocks B is 1, A blocks B blocks C is 2). A pair naming the same session twice is a self-wait and is skipped,
    /// and a loop stops at the first session seen twice. Zero when there are no usable pairs.
    /// </summary>
    public static int LongestChain(IEnumerable<(int Blocked, int Blocking)> pairs)
    {
        var blockerOf = new Dictionary<int, int>();
        foreach (var (blocked, blocking) in pairs)
        {
            if (blocked != blocking)
            {
                blockerOf.TryAdd(blocked, blocking);
            }
        }

        int best = 0;
        foreach (var start in blockerOf.Keys)
        {
            var seen = new HashSet<int> { start };
            int length = 0;
            int current = start;
            while (blockerOf.TryGetValue(current, out var blocker) && seen.Add(blocker))
            {
                length++;
                current = blocker;
            }

            best = Math.Max(best, length);
        }

        return best;
    }

    /// <summary>
    /// The Cleared text: says what clears the alert. It is the rolling window and not the length of the
    /// blocking that sets the timing, so the text names the window.
    /// </summary>
    public static string ClearedMessage(string serverName, int countThreshold, int waitBarSeconds)
    {
        int windowMinutes = AlertEngine.RollingCountWindowHours * 60;
        string longClause = waitBarSeconds > 0 ? $" and none of them waited {waitBarSeconds}s" : "";
        return $"{serverName}: Blocking cleared. The alert clears when the last {windowMinutes} minutes hold fewer than "
            + $"{countThreshold} blocked events{longClause}, so it can arrive up to {windowMinutes} minutes after the blocking ended";
    }
}
