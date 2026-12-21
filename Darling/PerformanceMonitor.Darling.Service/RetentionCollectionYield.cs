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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One cheap in-process read of whether collection is keeping up (#5592), so a test can fake it. It is read between every
/// batch, so an implementation must not touch the store or a monitored server.
/// </summary>
public interface ICollectionPressure
{
    /// <summary>Null when collection is keeping up; otherwise a short reason, for the log line that says why the drain waits.</summary>
    string? BehindReason();
}

/// <summary>
/// The real signal (#5592): collection is "behind" when either arm holds. Both read state the worker already keeps, so there
/// is no second counter beside the one "Collection Falling Behind" (#4732) is judged on.
/// <list type="number">
/// <item><description><b>Skipping a real share of slots</b>: over the last <see cref="SkipWindowMinutes"/> minutes at least
/// <see cref="SkipMinCount"/> slots were skipped and they are at least <see cref="SkipSharePerMille"/> thousandths of the slots
/// that came due. It uses the same per-minute buckets and two-part test as <c>FleetGateReport.IsBehind</c>
/// (<see cref="FleetGateStats.SlotsInLastMinutes"/>) on a shorter window. A rule on any single skipped slot or any body running
/// 30 s read "behind" in most windows of a normal day, so a drain that backs off for it never finishes.
/// <list type="bullet">
/// <item><description><b>Share, 2.5%</b>: half the alert's 5% (<c>DarlingSelfAlertEvaluator.FleetGateBehindPercent</c>), so the
/// drain backs off before the alert fires and a normal day does not hold it.</description></item>
/// <item><description><b>Window, 10 minutes.</b> The stats keep whole minutes, so the read covers 9 to 10 minutes. A shorter
/// window lets the minimum decide, and a longer one averages a burst away.</description></item>
/// <item><description><b>Minimum, 3 slots.</b> It matters only on a small fleet, where 2.5% of a thin window is under one slot.
/// The alert counts 20 skipped slots over 60 minutes, which is six disjoint windows, so a drain held just under the minimum
/// lets 6 x (minimum - 1 + 1 slot of slop between reads) skip an hour: 18 at 3, 24 at 4. Three is the largest that stays under 20.
/// It does not decide whether a real hang holds the drain, since one hang skips about 19 slots. It only keeps a one- or
/// two-slot blip from doing so.</description></item>
/// </list>
/// A wait from this arm lasts until the skips age out of the window, and the drain's own cap
/// (<see cref="RetentionCollectionYield.MaxWaitSeconds"/>) lets one batch through every five minutes. A pass's waits together
/// stop at half its budget (<see cref="RetentionCollectionYield.WaitBudgetFraction"/>).</description></item>
/// <item><description><b>The service is still settling</b>: collection started less than <see cref="SettleWindow"/> ago. The
/// clock is monotonic and starts when the sweep loop starts collecting (<see cref="MarkCollectionStarted"/>), after the store
/// retries and migrations. Until then the signal reads settling. The first collections after a start run heavy, and the share
/// cannot see them early: first bodies are spread over <see cref="DarlingWorker.ColdStartSpreadSeconds"/> seconds, then queue
/// behind the gate, and a slot counts as skipped only when its run ends.</description></item>
/// </list>
/// There is no arm for a body that runs long. Any limit low enough to catch a hang early fires on a normal day, and the skip
/// share counts a long body the moment it ends.
/// </summary>
internal sealed class CollectionPressure : ICollectionPressure
{
    /// <summary>The window skipped slots are counted over. The stats keep whole minutes, so this reads 9 to 10 minutes back.</summary>
    internal const int SkipWindowMinutes = 10;

    /// <summary>
    /// The fewest skipped slots in the window that can count as behind. The largest value whose worst case stays under the
    /// alert's 20 an hour (see the type's remarks).
    /// </summary>
    internal const long SkipMinCount = 3;

    /// <summary>
    /// The share of due slots (ran plus skipped) that must be skipped, in thousandths: half the self-alert's percentage,
    /// so the drain backs off before the hour reaches the alert. Integer arithmetic, so 2.5% exactly counts and 2.49% does not.
    /// </summary>
    internal const long SkipSharePerMille = DarlingSelfAlertEvaluator.FleetGateBehindPercent * 10 / 2;

    /// <summary>How long after the service starts collection counts as settling.</summary>
    internal static readonly TimeSpan SettleWindow = TimeSpan.FromMinutes(10);

    private readonly FleetGateStats? _stats;
    private readonly Func<double> _secondsClock;
    private long _startedBits = NotStarted;

    private static readonly long NotStarted = BitConverter.DoubleToInt64Bits(double.NaN);

    /// <param name="stats">The fleet gate's counts; null reads no skipped slots (a worker built without them).</param>
    /// <param name="secondsClock">A monotonic clock in seconds, injected so a test does not wait; null takes the stopwatch.</param>
    internal CollectionPressure(FleetGateStats? stats, Func<double>? secondsClock = null)
    {
        _stats = stats;
        _secondsClock = secondsClock ?? (() => Stopwatch.GetTimestamp() / (double)Stopwatch.Frequency);
    }

    /// <summary>
    /// Stamps the start of the settle window: called when the sweep loop starts collecting (#5595), not when the worker
    /// is built, because the store retries and migrations before the loop can take minutes. The first call wins.
    /// </summary>
    internal void MarkCollectionStarted() =>
        Interlocked.CompareExchange(ref _startedBits, BitConverter.DoubleToInt64Bits(_secondsClock()), NotStarted);

    /// <summary>The test: at least <see cref="SkipMinCount"/> skipped AND at least <see cref="SkipSharePerMille"/> thousandths of the due slots.</summary>
    internal static bool IsBehind(long run, long skipped) =>
        skipped >= SkipMinCount && skipped * 1000 >= (run + skipped) * SkipSharePerMille;

    /// <inheritdoc />
    public string? BehindReason()
    {
        var started = BitConverter.Int64BitsToDouble(Interlocked.Read(ref _startedBits));
        if (double.IsNaN(started))
        {
            return "collection has not started yet";
        }

        var sinceStart = _secondsClock() - started;
        if (sinceStart < SettleWindow.TotalSeconds)
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"collection started {Math.Max(0, sinceStart):F0} s ago and is still settling");
        }

        var (run, skipped) = _stats?.SlotsInLastMinutes(SkipWindowMinutes) ?? (0, 0);
        if (IsBehind(run, skipped))
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"{skipped} of {run + skipped} collector slots were skipped in the last {SkipWindowMinutes} minutes ({100.0 * skipped / (run + skipped):F1}%)");
        }

        return null;
    }
}

/// <summary>
/// Makes the retention drain give way to collection (#5592). One instance per pass, carried on the pass's
/// <see cref="RetentionWalPacer"/> (<see cref="RetentionWalPacer.Yield"/>), so the paced drain loop in
/// <see cref="DarlingRetention"/> (<c>DrainBatchesAsync</c>) is the single place it applies. The WAL pacer alone does not
/// bound the reads and index work each batch does, and those compete with the collectors' writes.
///
/// <para>Three rules, all pure over the injected signal, clock and delay:</para>
/// <list type="number">
/// <item><description><b>Before each batch</b>, wait while collection is behind (<see cref="ICollectionPressure"/>),
/// re-checking every <see cref="RecheckSeconds"/>. One wait is bounded by <see cref="MaxWaitSeconds"/>, so a fleet that is
/// behind for its own reasons still sees a batch every few minutes. A pass's waits together stop at half its budget
/// (<see cref="WaitBudgetFraction"/>), or a pass that is always behind would spend its budget before the first batch of
/// most tables. The first batch of a table is not exempt, because the small tables are where skips showed up.</description></item>
/// <item><description><b>After each batch</b>, pause for the batch's run time times <see cref="PauseFactor"/> (1, so the drain
/// deletes at most half the time), at most <see cref="MaxPauseSeconds"/>. The pause comes before the WAL pacer's wait, and that
/// wait refills by elapsed time, so the two overlap and do not add.</description></item>
/// <item><description><b>A wall budget</b> (<see cref="DefaultWallBudget"/>): a pass that has run that long, waits included,
/// stops at the next batch boundary. That is normal control flow: the run record and the Query Store warm-up still run, and
/// the next pass continues from the rows left.</description></item>
/// </list>
/// </summary>
internal sealed class RetentionCollectionYield
{
    /// <summary>How often a wait looks at the signal again.</summary>
    internal const double RecheckSeconds = 5;

    /// <summary>
    /// The longest one batch waits for collection before it goes anyway: half of the skipped-slot window
    /// (<see cref="CollectionPressure.SkipWindowMinutes"/> minutes), so a fleet that is behind for its own reasons still gets
    /// a batch every five minutes.
    /// </summary>
    internal const double MaxWaitSeconds = 300;

    /// <summary>
    /// The share of a pass's wall budget its waits may use in all (#5595). Once the waits reach it the pass stops waiting
    /// and keeps only the pause after each batch, so a fleet that stays behind still walks every table.
    /// </summary>
    internal const double WaitBudgetFraction = 0.5;

    /// <summary>The pause after a batch, as a multiple of the batch's own run time. 1 means the drain deletes at most half the time.</summary>
    internal const double PauseFactor = 1.0;

    /// <summary>The longest pause after one batch, so a batch that spent minutes in a timed-out attempt does not stall the pass for as long again.</summary>
    internal const double MaxPauseSeconds = 60;

    /// <summary>
    /// The default wall budget of one pass. The daily purge and <c>purge_now</c> run the same chores behind the purge in the
    /// same task (findings cleanup, the log sweep, the module-map refresh, the chunk-interval reconcile). Thirty minutes is
    /// about 2% of the 24-hour cadence, and a large first drain takes several passes. Waits are capped at half of it
    /// (<see cref="WaitBudgetFraction"/>), so even a pass that is always behind keeps 15 minutes of work.
    /// </summary>
    internal static readonly TimeSpan DefaultWallBudget = TimeSpan.FromMinutes(30);

    private readonly ICollectionPressure _pressure;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly Func<double> _secondsClock;
    private readonly ILogger? _logger;
    private readonly double _pauseFactor;
    private readonly double _startSeconds;
    private bool _loggedFirstWait;
    private bool _loggedWaitCap;
    private bool _stopPending;
    private bool _firstStopWasEntrySkip;
    private double? _shareEndSeconds;
    private bool _shareStopPending;

    internal RetentionCollectionYield(
        ICollectionPressure pressure,
        TimeSpan wallBudget,
        ILogger? logger = null,
        Func<TimeSpan, CancellationToken, Task>? delay = null,
        Func<double>? secondsClock = null,
        double pauseFactor = PauseFactor)
    {
        ArgumentNullException.ThrowIfNull(pressure);
        _pressure = pressure;
        WallBudget = wallBudget;
        _logger = logger;
        _delay = delay ?? ((wait, cancellationToken) => Task.Delay(wait, cancellationToken));
        _secondsClock = secondsClock ?? (() => Stopwatch.GetTimestamp() / (double)Stopwatch.Frequency);
        _pauseFactor = Math.Max(0, pauseFactor);
        _startSeconds = _secondsClock();
    }

    /// <summary>The wall time this pass may run before it stops at a batch boundary.</summary>
    internal TimeSpan WallBudget { get; }

    /// <summary>The seconds spent waiting for collection so far.</summary>
    internal double TotalWaitSeconds { get; private set; }

    /// <summary>The seconds spent in pauses between batches so far.</summary>
    internal double TotalPauseSeconds { get; private set; }

    /// <summary>True once any table's drain stopped, or was never started, because the budget was spent.</summary>
    internal bool StoppedOnBudget { get; private set; }

    /// <summary>The first table the budget stopped, or never let start, or null.</summary>
    internal string? FirstStoppedTable { get; private set; }

    /// <summary>
    /// Where the pass stopped, for the run record and the log: "in &lt;table&gt;" when the budget ran out inside that table's
    /// drain, "before &lt;table&gt;" when it was spent at the table's entry (#5595). Null when the pass did not stop.
    /// </summary>
    internal string? StoppedPlace =>
        FirstStoppedTable is null ? null : (_firstStopWasEntrySkip ? "before " : "in ") + FirstStoppedTable;

    /// <summary>The most the waits may add up to in one pass: <see cref="WaitBudgetFraction"/> of the wall budget.</summary>
    internal double WaitCapSeconds => WallBudget.TotalSeconds * WaitBudgetFraction;

    /// <summary>True once this pass's waits have reached <see cref="WaitCapSeconds"/>: from then on it only pauses.</summary>
    internal bool WaitsCapped => TotalWaitSeconds >= WaitCapSeconds;

    /// <summary>
    /// Tables the budget kept from deleting a row: the ones whose drain was never started because the budget was already
    /// spent, and one whose drain stopped on the budget before it deleted a row.
    /// </summary>
    internal int TablesNotReached { get; private set; }

    /// <summary>
    /// The first table counted in <see cref="TablesNotReached"/> (#9980), in the pass's order, or null. A pass that stops in a
    /// table after deleting rows from it, with no table after it, has reached every table.
    /// </summary>
    internal string? FirstTableNotReached { get; private set; }

    /// <summary>
    /// Tables that still have rows to drain because of the budget: never started, stopped part-way (#5592), or stopped at
    /// their share (#9956). The worker reads it to schedule the continuation pass.
    /// </summary>
    internal int TablesLeft { get; private set; }

    /// <summary>Tables whose drain stopped at its share of the budget (#9956), while the pass's own budget was left.</summary>
    internal int TablesStoppedOnShare { get; private set; }

    /// <summary>The first table that stopped at its share, or null.</summary>
    internal string? FirstShareStoppedTable { get; private set; }

    /// <summary>The seconds of the last share a table was given (<see cref="BeginTableShare"/>).</summary>
    internal double ShareSeconds { get; private set; }

    /// <summary>True between a drain's stop at its share and <see cref="FinishTable"/>: the table's drain stopped on its share.</summary>
    internal bool ShareStopPending => _shareStopPending;

    /// <summary>True between a drain's stop on the pass's budget and <see cref="FinishTable"/>.</summary>
    internal bool BudgetStopPending => _stopPending;

    /// <summary>
    /// Gives the table whose drain starts now <paramref name="fraction"/> of the wall budget (#9956). Once it has passed, the
    /// drain stops at its next batch boundary (<see cref="BeforeBatchAsync"/>) and <see cref="FinishTable"/> counts the table
    /// as left without stopping the pass. <see cref="EndTableShare"/> ends it.
    /// </summary>
    internal void BeginTableShare(double fraction)
    {
        ShareSeconds = WallBudget.TotalSeconds * Math.Max(0, fraction);
        _shareEndSeconds = _secondsClock() + ShareSeconds;
        _shareStopPending = false;
    }

    /// <summary>
    /// Ends the share <see cref="BeginTableShare"/> gave, whether or not the table's drain finished. A stop at the share stays
    /// noted for <see cref="FinishTable"/>.
    /// </summary>
    internal void EndTableShare() => _shareEndSeconds = null;

    /// <summary>True while a table has a share and it has passed.</summary>
    internal bool ShareSpent => _shareEndSeconds is { } end && _secondsClock() >= end;

    /// <summary>The clock a batch's run time is measured on.</summary>
    internal double NowSeconds => _secondsClock();

    /// <summary>True once the pass has run for its whole budget.</summary>
    internal bool BudgetSpent => _secondsClock() - _startSeconds >= WallBudget.TotalSeconds;

    /// <summary>
    /// Waits, in re-checks of <see cref="RecheckSeconds"/>, while collection is behind, then returns true so the batch runs.
    /// Returns false when the pass's budget or the table's share (<see cref="BeginTableShare"/>) is spent, checked first and at
    /// every re-check because a wait counts against them. A wait that reaches <see cref="MaxWaitSeconds"/> returns true too.
    /// Honors <paramref name="cancellationToken"/> before the read and during every delay.
    /// </summary>
    internal async Task<bool> BeforeBatchAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (BudgetSpent)
        {
            return false;
        }

        if (ShareSpent)
        {
            _shareStopPending = true;
            return false;
        }

        /* #5595: the pass has waited as long as it may. Not even a table's first batch waits any more, so a pass that is
           behind the whole time still reaches every table; the pause after each batch stays. */
        if (WaitsCapped)
        {
            return true;
        }

        var reason = _pressure.BehindReason();
        if (reason is null)
        {
            return true;
        }

        if (!_loggedFirstWait)
        {
            _loggedFirstWait = true;
            _logger?.LogInformation(
                "Retention drain is waiting for collection to catch up ({Reason}); it resumes on its own", reason);
        }
        else
        {
            _logger?.LogDebug("Retention drain is waiting for collection to catch up ({Reason})", reason);
        }

        var waited = 0.0;
        while (waited < MaxWaitSeconds)
        {
            var wait = Math.Min(Math.Min(RecheckSeconds, MaxWaitSeconds - waited), WaitCapSeconds - TotalWaitSeconds);
            await _delay(TimeSpan.FromSeconds(wait), cancellationToken);
            waited += wait;
            TotalWaitSeconds += wait;

            cancellationToken.ThrowIfCancellationRequested();
            if (BudgetSpent)
            {
                return false;
            }

            if (ShareSpent)
            {
                _shareStopPending = true;
                return false;
            }

            if (_pressure.BehindReason() is null)
            {
                _logger?.LogDebug("Retention drain resumed after waiting {Seconds:F0} s for collection", waited);
                return true;
            }

            if (WaitsCapped)
            {
                if (!_loggedWaitCap)
                {
                    _loggedWaitCap = true;
                    _logger?.LogInformation(
                        "Retention drain has waited {Seconds:F0} s for collection in this pass, half of its {Budget:F0}-minute budget; it stops waiting and keeps only the pause after each batch",
                        TotalWaitSeconds, WallBudget.TotalMinutes);
                }

                return true;
            }
        }

        _logger?.LogDebug(
            "Retention drain waited {Seconds:F0} s for collection and goes ahead with one batch so the pass keeps moving", waited);
        return true;
    }

    /// <summary>
    /// Pauses for the batch's run time times <see cref="PauseFactor"/>, at most <see cref="MaxPauseSeconds"/>.
    /// <paramref name="batchStartedSeconds"/> is <see cref="NowSeconds"/> from just before the batch, so the pause never
    /// includes a wait. A spent budget skips the pause: the next <see cref="BeforeBatchAsync"/> ends the pass.
    /// </summary>
    internal async Task AfterBatchAsync(double batchStartedSeconds, CancellationToken cancellationToken)
    {
        if (BudgetSpent)
        {
            return;
        }

        var pause = Math.Min(Math.Max(0, _secondsClock() - batchStartedSeconds) * _pauseFactor, MaxPauseSeconds);
        if (pause <= 0)
        {
            return;
        }

        await _delay(TimeSpan.FromSeconds(pause), cancellationToken);
        TotalPauseSeconds += pause;
    }

    /// <summary>
    /// Called by the drain loop when <see cref="BeforeBatchAsync"/> said stop. The table is recorded by
    /// <see cref="FinishTable"/>, which knows its name. A stop at the table's share is already noted and is not the pass's.
    /// </summary>
    internal void NoteBudgetStop()
    {
        if (!_shareStopPending)
        {
            _stopPending = true;
        }
    }

    /// <summary>
    /// Entry check for a table's purge: true when the budget is already spent, so the table is not started (no
    /// connection, no statement). Records the table as not reached and the pass as stopped.
    /// </summary>
    internal bool SkipTableOnBudget(string tableName)
    {
        if (!BudgetSpent)
        {
            return false;
        }

        StoppedOnBudget = true;
        if (FirstStoppedTable is null)
        {
            FirstStoppedTable = tableName;
            _firstStopWasEntrySkip = true;
        }

        TablesNotReached++;
        FirstTableNotReached ??= tableName;
        TablesLeft++;
        return true;
    }

    /// <summary>
    /// Called after a table's drain returned. A drain that stopped on the budget is recorded as the place the pass stopped
    /// (the first is kept), and a stop that deleted nothing counts the table as not reached. A stop at the table's share
    /// (#9956) counts it as left and the pass goes on.
    /// </summary>
    internal void FinishTable(string tableName, int rowsDeleted)
    {
        if (_shareStopPending)
        {
            _shareStopPending = false;
            TablesStoppedOnShare++;
            FirstShareStoppedTable ??= tableName;
            TablesLeft++;
            return;
        }

        if (!_stopPending)
        {
            return;
        }

        _stopPending = false;
        StoppedOnBudget = true;
        FirstStoppedTable ??= tableName;
        TablesLeft++;
        if (rowsDeleted <= 0)
        {
            TablesNotReached++;
            FirstTableNotReached ??= tableName;
        }
    }

    /// <summary>
    /// The sentence the run record and the log carry when the pass waited for collection, stopped on its budget or stopped a
    /// drain at its share (#9956). Null when none of these happened. The ordinary pause between batches is not pressure and is
    /// named only when the sentence is written for another reason.
    /// </summary>
    internal string? Describe()
    {
        var inv = CultureInfo.InvariantCulture;
        if (!StoppedOnBudget && TotalWaitSeconds <= 0 && TablesStoppedOnShare == 0)
        {
            return null;
        }

        var text = TotalWaitSeconds > 0
            ? string.Create(
                inv,
                $"yielded to collection: waited {TotalWaitSeconds:F0} s while it was behind, paused {TotalPauseSeconds:F0} s between batches")
            : string.Create(inv, $"paused {TotalPauseSeconds:F0} s between batches");
        if (WaitsCapped)
        {
            text += string.Create(
                inv,
                $"; stopped waiting at {WaitCapSeconds / 60:F0} minutes, half the time budget, and kept only the pauses");
        }

        if (TablesStoppedOnShare > 0)
        {
            text += string.Create(
                inv,
                $"; the drain of {FirstShareStoppedTable} stopped at its {ShareSeconds / 60:F0}-minute share of the time budget - the next pass continues from the rows left");
        }

        if (StoppedOnBudget)
        {
            text += string.Create(
                inv,
                $"; stopped at its {WallBudget.TotalMinutes:F0}-minute time budget {StoppedPlace}, with {CountText.Plural(TablesNotReached, "table")} not reached - the next pass continues from the rows left");
        }

        return text;
    }
}
