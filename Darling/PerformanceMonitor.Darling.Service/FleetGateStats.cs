/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// What the fleet collection gate did over a window (#4732): collector slots that ran, slots that came due and were skipped
/// because the run was late, and how long bodies queued for a gate slot.
/// </summary>
/// <param name="Run">Collector slots that ran.</param>
/// <param name="Skipped">Slots that came due but never ran, because a run landed after the next slot was already due
/// (<see cref="CollectorCadence.SkippedSlots"/>), counted only while the sweep loop was running
/// (<see cref="SkipCreditFloor"/>).</param>
/// <param name="QueueWaits">Collection bodies that waited for, and got, a fleet gate slot.</param>
/// <param name="QueueWaitTotal">The sum of those waits.</param>
/// <param name="QueueWaitMax">The longest single wait.</param>
internal readonly record struct FleetGateSnapshot(
    long Run,
    long Skipped,
    long QueueWaits,
    TimeSpan QueueWaitTotal,
    TimeSpan QueueWaitMax)
{
    /// <summary>Slots that came due: the ones that ran plus the ones skipped.</summary>
    public long Due => Run + Skipped;

    /// <summary>The share of due slots that were skipped, as a percentage; 0 when nothing came due.</summary>
    public double SkippedPercent => Due == 0 ? 0 : 100.0 * Skipped / Due;

    /// <summary>The mean queue wait; zero when no body waited.</summary>
    public TimeSpan QueueWaitAverage => QueueWaits == 0 ? TimeSpan.Zero : TimeSpan.FromTicks(QueueWaitTotal.Ticks / QueueWaits);
}

/// <summary>
/// One hour of fleet-gate health in per-minute buckets (#4732), for the "Collection Falling Behind" alert and hourly
/// log line. Thread-safe, one per worker, injected clock. A bucket ahead of the clock (backward step) folds into the
/// current minute.
/// <para>#5597: each count is kept in full and as "judged", which leaves out the first
/// <see cref="DarlingSelfAlertEvaluator.FleetGateStartupMinutes"/> minutes, decided on monotonic uptime.</para>
/// </summary>
internal sealed class FleetGateStats
{
    /// <summary>The window every read covers: the current minute and the 59 before it.</summary>
    internal const int WindowMinutes = 60;

    private readonly Func<DateTime> _utcNow;
    private readonly Func<TimeSpan?>? _uptime;
    private readonly object _lock = new();
    private readonly Bucket[] _buckets = new Bucket[WindowMinutes];

    /// <param name="utcNow">The wall clock the minute buckets are stamped on.</param>
    /// <param name="uptime">#5597: how long the service has run, on a monotonic clock (<see cref="SkipCreditFloor.Uptime"/>); null
    /// before the first tick. A slot recorded while it is under <see cref="DarlingSelfAlertEvaluator.FleetGateStartupMinutes"/>
    /// (or null, or no clock given) is left out of the judged counts (<see cref="SnapshotJudged"/>) and stays in the shared ones.</param>
    public FleetGateStats(Func<DateTime> utcNow, Func<TimeSpan?>? uptime = null)
    {
        ArgumentNullException.ThrowIfNull(utcNow);
        _utcNow = utcNow;
        _uptime = uptime;
    }

    /// <summary>
    /// #5597: whether a slot recorded now belongs in the judged counts: the monotonic uptime is at least
    /// <see cref="DarlingSelfAlertEvaluator.FleetGateStartupMinutes"/>. Decided when the slot is recorded, so a later wall-clock
    /// step cannot change it.
    /// </summary>
    private bool IsJudgedNow()
    {
        var uptime = _uptime?.Invoke();
        return uptime is not null && uptime.Value >= TimeSpan.FromMinutes(DarlingSelfAlertEvaluator.FleetGateStartupMinutes);
    }

    /// <summary>
    /// Records one collector slot the grid served (#4732), and how many slots it stepped over on the way. A slot the
    /// repeat-failure backoff then held back (#6186, #8891) is counted like any other, because the gate measures whether the
    /// sweep loop keeps cadence, not whether the collector ran. <paramref name="skipped"/> is
    /// <see cref="SkipCreditFloor.Skipped"/> for that step, 0 for a run on time.
    /// </summary>
    public void RecordSlot(long skipped)
    {
        var judged = IsJudgedNow();
        lock (_lock)
        {
            ref var bucket = ref BucketFor(_utcNow());
            var counted = Math.Max(0, skipped);
            bucket.Run++;
            bucket.Skipped += counted;
            if (judged)
            {
                bucket.JudgedRun++;
                bucket.JudgedSkipped += counted;
            }
        }
    }

    /// <summary>
    /// #4938: records slots that were skipped and never ran, with no slot that ran beside them. A collector with a run time that
    /// the pass could not hand off inside its hour loses that day's run, and <see cref="RecordSlot"/> would count a run that did
    /// not happen. Pass <see cref="DarlingWorker.StepRunTimeCollector"/>'s count: 1 for a day lost while the sweep loop was
    /// running, 0 after a sleep, a pause or a stopped service, which records nothing.
    /// </summary>
    public void RecordSkippedSlots(long skipped)
    {
        if (skipped <= 0)
        {
            return;
        }

        var judged = IsJudgedNow();
        lock (_lock)
        {
            ref var bucket = ref BucketFor(_utcNow());
            bucket.Skipped += skipped;
            if (judged)
            {
                bucket.JudgedSkipped += skipped;
            }
        }
    }

    /// <summary>
    /// #4938: moves one slot from run to skipped, for a daily collector counted as run at dispatch and then refused at its
    /// single-flight gate. Takes the run from the newest minute holding one, so no count goes below zero.
    /// </summary>
    public void MoveRunToSkipped()
    {
        var judged = IsJudgedNow();
        lock (_lock)
        {
            ref var current = ref BucketFor(_utcNow());
            var minute = current.Minute;
            var source = -1;
            var sourceMinute = long.MinValue;
            for (var i = 0; i < _buckets.Length; i++)
            {
                ref var bucket = ref _buckets[i];
                if (bucket.Run > 0 && bucket.Minute > minute - WindowMinutes && bucket.Minute > sourceMinute)
                {
                    source = i;
                    sourceMinute = bucket.Minute;
                }
            }

            if (source >= 0)
            {
                ref var from = ref _buckets[source];
                from.Run--;
                if (judged && from.JudgedRun > 0)
                {
                    from.JudgedRun--;
                }
            }

            current.Skipped++;
            if (judged)
            {
                current.JudgedSkipped++;
            }
        }
    }

    /// <summary>Records how long one collection body waited for a fleet gate slot.</summary>
    public void RecordQueueWait(TimeSpan wait)
    {
        var ticks = Math.Max(0, wait.Ticks);
        var judged = IsJudgedNow();
        lock (_lock)
        {
            ref var bucket = ref BucketFor(_utcNow());
            bucket.QueueWaits++;
            bucket.QueueWaitTicks += ticks;
            bucket.QueueWaitMaxTicks = Math.Max(bucket.QueueWaitMaxTicks, ticks);
            if (judged)
            {
                bucket.JudgedQueueWaits++;
                bucket.JudgedQueueWaitTicks += ticks;
                bucket.JudgedQueueWaitMaxTicks = Math.Max(bucket.JudgedQueueWaitMaxTicks, ticks);
            }
        }
    }

    /// <summary>
    /// The slots that ran and the slots skipped over the current minute and the <c>minutes - 1</c> before it (#5592): the same
    /// buckets the self-alert is judged on, read over a shorter window and under one lock, so the retention drain's "is
    /// collection behind" test counts exactly what "Collection Falling Behind" counts. The window is capped at
    /// <see cref="WindowMinutes"/>. 0 or less reads nothing.
    /// </summary>
    public (long Run, long Skipped) SlotsInLastMinutes(int minutes)
    {
        if (minutes <= 0)
        {
            return (0, 0);
        }

        minutes = Math.Min(minutes, WindowMinutes);
        lock (_lock)
        {
            var minute = MinuteOf(_utcNow());
            FoldBucketsAheadOf(minute);
            long run = 0, skipped = 0;
            foreach (var bucket in _buckets)
            {
                if (bucket.Minute > minute - minutes)
                {
                    run += bucket.Run;
                    skipped += bucket.Skipped;
                }
            }

            return (run, skipped);
        }
    }

    /// <summary>The counts over the current minute and the 59 before it.</summary>
    public FleetGateSnapshot Snapshot() => Read(judged: false);

    /// <summary>
    /// The counts over the current minute and the 59 before it, limited to what was recorded once the service had run
    /// <see cref="DarlingSelfAlertEvaluator.FleetGateStartupMinutes"/> minutes (#5597). The "Collection Falling Behind" alert
    /// judges this. The hourly log line keeps <see cref="Snapshot"/>. The window is the same 60 buckets, so a wall-clock step moves
    /// the same counts either way.
    /// </summary>
    public FleetGateSnapshot SnapshotJudged() => Read(judged: true);

    private FleetGateSnapshot Read(bool judged)
    {
        lock (_lock)
        {
            var minute = MinuteOf(_utcNow());
            FoldBucketsAheadOf(minute);
            long run = 0, skipped = 0, waits = 0, waitTicks = 0, waitMaxTicks = 0;
            foreach (var bucket in _buckets)
            {
                /* No bucket is ahead of the clock here: FoldBucketsAheadOf moved each into the current minute. */
                if (bucket.Minute > minute - WindowMinutes)
                {
                    run += judged ? bucket.JudgedRun : bucket.Run;
                    skipped += judged ? bucket.JudgedSkipped : bucket.Skipped;
                    waits += judged ? bucket.JudgedQueueWaits : bucket.QueueWaits;
                    waitTicks += judged ? bucket.JudgedQueueWaitTicks : bucket.QueueWaitTicks;
                    waitMaxTicks = Math.Max(waitMaxTicks, judged ? bucket.JudgedQueueWaitMaxTicks : bucket.QueueWaitMaxTicks);
                }
            }

            return new FleetGateSnapshot(run, skipped, waits, TimeSpan.FromTicks(waitTicks), TimeSpan.FromTicks(waitMaxTicks));
        }
    }

    private ref Bucket BucketFor(DateTime now)
    {
        var minute = MinuteOf(now);
        FoldBucketsAheadOf(minute);
        ref var bucket = ref _buckets[(int)(minute % WindowMinutes)];
        if (bucket.Minute != minute)
        {
            bucket = new Bucket { Minute = minute };
        }

        return ref bucket;
    }

    /// <summary>
    /// Folds buckets stamped ahead of the clock (a backward step, #4732) into the current minute rather than losing them.
    /// Only those inside the window at the step. Runs under the lock before every read and write.
    /// </summary>
    private void FoldBucketsAheadOf(long minute)
    {
        var newest = minute;
        foreach (var bucket in _buckets)
        {
            newest = Math.Max(newest, bucket.Minute);
        }

        if (newest == minute)
        {
            return;
        }

        var folded = default(Bucket);
        for (var i = 0; i < _buckets.Length; i++)
        {
            ref var ahead = ref _buckets[i];
            if (ahead.Minute <= minute)
            {
                continue;
            }

            if (ahead.Minute > newest - WindowMinutes)
            {
                folded.Add(in ahead);
            }

            ahead = default;
        }

        ref var current = ref _buckets[(int)(minute % WindowMinutes)];
        if (current.Minute != minute)
        {
            current = new Bucket { Minute = minute };
        }

        current.Add(in folded);
    }

    private static long MinuteOf(DateTime utc) => utc.Ticks / TimeSpan.TicksPerMinute;

    private struct Bucket
    {
        public long Minute;
        public long Run;
        public long Skipped;
        public long JudgedRun;
        public long JudgedSkipped;
        public long QueueWaits;
        public long QueueWaitTicks;
        public long QueueWaitMaxTicks;
        public long JudgedQueueWaits;
        public long JudgedQueueWaitTicks;
        public long JudgedQueueWaitMaxTicks;

        /// <summary>Adds another bucket's counts to this one; the minute is left alone.</summary>
        public void Add(in Bucket other)
        {
            Run += other.Run;
            Skipped += other.Skipped;
            JudgedRun += other.JudgedRun;
            JudgedSkipped += other.JudgedSkipped;
            QueueWaits += other.QueueWaits;
            QueueWaitTicks += other.QueueWaitTicks;
            QueueWaitMaxTicks = Math.Max(QueueWaitMaxTicks, other.QueueWaitMaxTicks);
            JudgedQueueWaits += other.JudgedQueueWaits;
            JudgedQueueWaitTicks += other.JudgedQueueWaitTicks;
            JudgedQueueWaitMaxTicks = Math.Max(JudgedQueueWaitMaxTicks, other.JudgedQueueWaitMaxTicks);
        }
    }
}

/// <summary>The one-line summary the worker logs (#4732): the last hour's counts and the gate's width.</summary>
internal static class FleetGateLine
{
    /// <summary>
    /// #5597: how many minutes the counts of the line cover: the hour, or the minutes the service has run
    /// (<see cref="SkipCreditFloor.Uptime"/>, a monotonic clock) while that is under an hour, rounded up to a whole minute, at
    /// least 1. 60 when the loop has not ticked yet.
    /// </summary>
    internal static int SpanMinutes(TimeSpan? uptime)
    {
        if (uptime is not { } ran)
        {
            return FleetGateStats.WindowMinutes;
        }

        var whole = (ran.Ticks + TimeSpan.TicksPerMinute - 1) / TimeSpan.TicksPerMinute;
        return (int)Math.Clamp(whole, 1, FleetGateStats.WindowMinutes);
    }

    internal static string Describe(FleetGateSnapshot snapshot, int gateWidth, int spanMinutes = FleetGateStats.WindowMinutes) => string.Create(
        CultureInfo.InvariantCulture,
        $"fleet collection gate, last {spanMinutes} minutes{(spanMinutes < FleetGateStats.WindowMinutes ? ", since the service started" : string.Empty)}: {snapshot.Run:N0} collector slots ran, {snapshot.Skipped:N0} skipped ({snapshot.SkippedPercent:0.#}%); {snapshot.QueueWaits:N0} bodies queued for a gate slot (average {snapshot.QueueWaitAverage.TotalMilliseconds:N0} ms, longest {snapshot.QueueWaitMax.TotalMilliseconds:N0} ms); gate width {gateWidth}");
}

/// <summary>
/// When the worker writes its fleet-gate log line (#4732): once an hour, and at once when the behind/not-behind state
/// changes. The first call only arms the hourly clock, so a service that has just started does not log a line about a minute
/// of data.
/// </summary>
internal sealed class FleetGateLogCadence
{
    internal static readonly TimeSpan Interval = TimeSpan.FromHours(1);

    private bool _lastBehind;
    private DateTime _next = DateTime.MinValue;

    /// <summary>True when the caller should log now. A due time more than one interval ahead (a wall clock that
    /// stepped back) counts as due, the same clamp the collector schedule uses.</summary>
    public bool ShouldLog(bool behind, DateTime nowUtc)
    {
        if (_next == DateTime.MinValue)
        {
            _next = nowUtc + Interval;
        }

        if (behind == _lastBehind && nowUtc < CollectorCadence.ClampDue(_next, nowUtc, Interval))
        {
            return false;
        }

        _lastBehind = behind;
        _next = nowUtc + Interval;
        return true;
    }
}

/// <summary>
/// The instant before which a due collector slot is not counted as skipped (#4732), so a slept host, a clock step or
/// a pause does not fire "Collection Falling Behind" and blame <c>max_concurrent_sweeps</c>.
/// <para>The loop raises the floor after a stretch it was not running: a tick gap over <see cref="MaxTickGap"/> or
/// negative on the due stamps' wall clock, or a pause (<see cref="Resume"/>). Skipped slots count from the later of
/// due time and floor (<see cref="Skipped"/>).</para>
/// <para>#5735: the <c>collection_cycle</c> row (<see cref="CycleSkipAccumulator"/>) never counts them either. Lite
/// differs: its wait overrun records a slept computer.</para>
/// <para>Thread-safe: the loop thread ticks, thread-pool bodies read the floor.</para>
/// </summary>
internal sealed class SkipCreditFloor
{
    /// <summary>The longest gap between two loop ticks that still counts as the loop running. The loop ticks every 15
    /// seconds, so this is eight ticks in a row missing.</summary>
    internal static readonly TimeSpan MaxTickGap = TimeSpan.FromMinutes(2);

    private static readonly long s_processOrigin = Stopwatch.GetTimestamp();

    private readonly Func<TimeSpan> _monotonic;
    private long _floorTicks;
    private long _lastTickTicks;
    private long _firstMonotonicTicks = -1;
    private bool _ticked;

    /// <summary>The floor reads time on the process's monotonic clock (a stopwatch), which a wall-clock step cannot move.</summary>
    public SkipCreditFloor() : this(static () => Stopwatch.GetElapsedTime(s_processOrigin))
    {
    }

    /// <summary>A floor with a monotonic clock of the caller's own, so a test moves the two clocks apart.</summary>
    internal SkipCreditFloor(Func<TimeSpan> monotonic) => _monotonic = monotonic;

    /// <summary>The instant before which no slot counts as skipped: <see cref="DateTime.MinValue"/> until the loop
    /// first comes back from a stretch it was not running.</summary>
    public DateTime Floor => new(Interlocked.Read(ref _floorTicks), DateTimeKind.Utc);

    /// <summary>
    /// Called on every pass of the sweep loop, paused or not, before the pass does anything else. Raises the floor to
    /// <paramref name="nowUtc"/> when the time since the previous tick is over <see cref="MaxTickGap"/> or negative. The floor
    /// follows the clock down after a backward step, because a floor ahead of the clock would hide every real skip. The first
    /// call also stamps the service start on the monotonic clock (<see cref="Uptime"/>).
    /// </summary>
    public void Tick(DateTime nowUtc)
    {
        var previous = _lastTickTicks;
        var hadPrevious = _ticked;
        _lastTickTicks = nowUtc.Ticks;
        _ticked = true;

        if (!hadPrevious)
        {
            Interlocked.Exchange(ref _firstMonotonicTicks, _monotonic().Ticks);
            return;
        }

        var gap = nowUtc.Ticks - previous;
        if (gap > MaxTickGap.Ticks || gap < 0)
        {
            Interlocked.Exchange(ref _floorTicks, nowUtc.Ticks);
        }
    }

    /// <summary>
    /// #5597: how long the sweep loop has run since its first tick, on a monotonic clock, or null before the first tick. Only a
    /// service start gets the start-up minutes the alert leaves out. A floor raise, the end of a pause and the memory launch
    /// guard's release do not start them again, because a store that stalls or is held off every 20 minutes is behind and the
    /// alert has to see it.
    /// </summary>
    public TimeSpan? Uptime
    {
        get
        {
            var first = Interlocked.Read(ref _firstMonotonicTicks);
            return first < 0 ? null : TimeSpan.FromTicks(Math.Max(0, _monotonic().Ticks - first));
        }
    }

    /// <summary>
    /// #5597: a per-server seed stamp that is ahead of <paramref name="nowUtc"/> because the clock stepped back after it was
    /// written, brought down to now. Counting from an instant that has not happened leaves no slot due, so every slot of every
    /// server that connected inside the step would go uncounted until the clock caught up.
    /// </summary>
    internal static long ClampSeedStamp(long stampTicks, DateTime nowUtc) => Math.Min(stampTicks, nowUtc.Ticks);

    /// <summary>The same clamp on the stored stamp: the stamp itself moves down, so the later passes count from it.</summary>
    internal static long ClampSeedStamp(ref long stampTicks, DateTime nowUtc)
    {
        var stamp = Interlocked.Read(ref stampTicks);
        var clamped = ClampSeedStamp(stamp, nowUtc);
        if (clamped != stamp)
        {
            Interlocked.CompareExchange(ref stampTicks, clamped, stamp);
        }

        return clamped;
    }

    /// <summary>Called on the first pass that runs collection after a pause, however short the pause was: the ticks
    /// kept coming through it, so <see cref="Tick"/> saw no gap, but nothing was collected.</summary>
    public void Resume(DateTime nowUtc) => Interlocked.Exchange(ref _floorTicks, nowUtc.Ticks);

    /// <summary>
    /// <see cref="CollectorCadence.SkippedSlots"/> for the slot at <paramref name="due"/> running at
    /// <paramref name="nowUtc"/>, counting only the slots that came due at or after the floor. 0 when the floor is at or after
    /// <paramref name="nowUtc"/>.
    /// </summary>
    public long Skipped(DateTime due, DateTime nowUtc, TimeSpan interval) => Skipped(due, nowUtc, interval, default);

    /// <summary>
    /// #5597: the same count with a floor of the caller's own. A server's connect body seeds its collectors' first due stamps
    /// before it runs its on-load snapshots, and the slots that came due while it ran could not have run, so the pass counts
    /// from the instant the seeding finished (<paramref name="notBefore"/>) when that is later than <see cref="Floor"/>.
    /// </summary>
    public long Skipped(DateTime due, DateTime nowUtc, TimeSpan interval, DateTime notBefore)
    {
        var floor = Floor;

        if (notBefore > floor)
        {
            floor = notBefore;
        }

        return CollectorCadence.SkippedSlots(due < floor ? floor : due, nowUtc, interval);
    }
}

/// <summary>
/// What a collector slot's watermark remembers while the memory launch guard holds collection off (#5479): the due stamp the
/// count was made against, the interval it was counted at, how many lost slots were already counted, and the earliest slot
/// the count may reach back to. An interval change mid-hold restarts the mark at the change, because the due stamp keeps its
/// place and the shorter interval would count every slot of the hold so far at once. Written only by the sweep loop thread.
/// </summary>
internal readonly record struct HeldSlotMark(DateTime Due, long Counted, TimeSpan Interval = default, DateTime Floor = default);

/// <summary>
/// #5479: skipped slots while the launch guard holds collection off. No body records them, and "0 ran, 0 skipped"
/// would clear "Collection Falling Behind" during an outage.
/// <para>The due stamp does not move in a hold, so the loss is a function of the clock (<see cref="Lost"/>) and a
/// <see cref="HeldSlotMark"/> keeps what was counted (<see cref="Newly"/>). A slot is lost once the next is due
/// (a run-time collector's once the grace passes). The stamp's own slot is the run after the hold.</para>
/// <para>On release the loop calls <see cref="SkipCreditFloor.Resume"/> so nothing counts twice.</para>
/// </summary>
internal static class HeldSlots
{
    /// <summary>
    /// How many slots of one collector are lost by <paramref name="nowUtc"/>, for a due stamp that has not moved since
    /// <paramref name="due"/>: the slots at <c>due + k * interval</c> that are not before <paramref name="floor"/> and whose
    /// <paramref name="serveWindow"/> has passed. Pass the interval as the window for a collector on the grid, the run-time grace
    /// for one with a run time.
    /// </summary>
    public static long Lost(DateTime due, DateTime nowUtc, DateTime floor, TimeSpan interval, TimeSpan serveWindow)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);

        var first = due;
        if (due < floor)
        {
            first = due + TimeSpan.FromTicks(interval.Ticks * (long)Math.Ceiling((floor - due).Ticks / (double)interval.Ticks));
        }

        var lostAt = first + serveWindow;
        if (nowUtc < lostAt)
        {
            return 0;
        }

        return (long)Math.Floor((nowUtc - lostAt).Ticks / (double)interval.Ticks) + 1;
    }

    /// <summary>
    /// The slots to add this pass: the lost total less the mark. The mark follows the total even when it falls, so nothing
    /// counts twice. A mark for another due stamp is dropped (a body ran and counted its own). One for another interval
    /// restarts at <paramref name="nowUtc"/> so earlier slots are not invented.
    /// </summary>
    public static long Newly(
        DateTime due, DateTime nowUtc, DateTime floor, TimeSpan interval, TimeSpan serveWindow, ref HeldSlotMark mark)
    {
        long counted;
        DateTime markFloor;
        if (mark.Due != due)
        {
            counted = 0;
            markFloor = DateTime.MinValue;
        }
        else if (mark.Interval != interval)
        {
            counted = 0;
            markFloor = nowUtc;
        }
        else
        {
            counted = mark.Counted;
            markFloor = mark.Floor;
        }

        var total = Lost(due, nowUtc, floor > markFloor ? floor : markFloor, interval, serveWindow);
        mark = new HeldSlotMark(due, total, interval, markFloor);
        return Math.Max(0, total - counted);
    }
}
