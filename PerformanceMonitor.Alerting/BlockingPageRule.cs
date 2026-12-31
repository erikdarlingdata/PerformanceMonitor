using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// #7083: when a Blocking Detected alert pages, for SQL Server (<see cref="AlertEngine"/>) and PostgreSQL targets. An
/// event is one blocked session with its longest wait.
/// <list type="bullet">
/// <item><b>Count arm:</b> <c>countThreshold</c> events in the window with a worst wait of at least
/// <see cref="CountArmWorstWaitFloorMs"/> that no page has covered.</item>
/// <item><b>Long-event route:</b> any one uncovered wait at or over <c>blockingWaitSecondsThreshold</c>. A bar of 0
/// turns it off.</item>
/// </list>
/// The window is <see cref="AlertEngine.RollingCountWindowHours"/> and one cooldown covers both arms. A page by either
/// arm marks both arms' newest covered wait (#12630), so a continuing wait pages once.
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
    /// Runs the gate for one sweep. A count over the threshold with no arm met, or only covered waits, raises no page and
    /// opens no incident, but an open incident stays open so its Cleared row arrives. Marks move only on a fire, so a wait
    /// arriving inside the cooldown pages when it elapses.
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

    /// <summary>True when a wait of 15 seconds or more, or one at the wait bar, is newer than the marks of the last page.</summary>
    internal static bool HasNewWait(int newestLongWaitStamp, int longWaitMark, int newestCountWaitStamp, int countWaitMark)
    {
        int tolerance = (int)NewEventAdvance.TotalSeconds;
        return newestLongWaitStamp > longWaitMark + tolerance || newestCountWaitStamp > countWaitMark + tolerance;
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
    /// #7083: true when the count reached the bar but every wait is under <see cref="CountArmWorstWaitFloorMs"/> and the
    /// long-event bar, so the window is held for the digest. False when the count arm is off, the server is silenced or an
    /// incident is open.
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
    /// True, and both stamps written, when <see cref="IsHeldBack"/> holds, no held row for <paramref name="key"/> is inside
    /// <paramref name="cooldown"/> and the window has an event newer than the last held row's (else one burst re-records
    /// until it ages out, #7083). Separate from the page cooldown. A restart forgets both stamps.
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
    /// and a loop stops at the first session seen twice. Zero when there are no usable pairs. Sessions of two scopes
    /// (<see cref="BlockedProcessAlertRow.SessionScope"/>) are never the same session.
    /// </summary>
    public static int LongestChain(IEnumerable<(string Scope, int Blocked, int Blocking)> pairs)
    {
        var blockerOf = new Dictionary<(string Scope, int Session), (string Scope, int Session)>();
        foreach (var (scope, blocked, blocking) in pairs)
        {
            if (blocked != blocking)
            {
                blockerOf.TryAdd((scope, blocked), (scope, blocking));
            }
        }

        int best = 0;
        foreach (var start in blockerOf.Keys)
        {
            var seen = new HashSet<(string Scope, int Session)> { start };
            int length = 0;
            var current = start;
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
