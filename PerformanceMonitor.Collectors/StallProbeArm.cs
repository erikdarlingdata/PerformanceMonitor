/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Arms one out-of-band wait sample against a server-scoped read still in flight (#2880), disarmed when the read ends.
///
/// <para>One wait (<see cref="StallWaitProbePolicy.TriggerElapsedFor"/>), one
/// <see cref="StallWaitProbePolicy.Decide"/>, one probe, never a loop, which would query a struggling target every
/// cycle.</para>
///
/// <para>Neither the read nor anyone joins the probe's task, and the sample gets its own row, so it cannot inflate
/// <c>duration_ms</c> or delay the next collector. Disposal cancels the arm, never a fired probe, which has its own
/// <see cref="StallWaitProbePolicy.HardBudget"/> and must outlive the read.</para>
/// </summary>
public sealed class StallProbeArm : IDisposable
{
    private readonly CancellationTokenSource _disarm;
    private int _fires;
    private int _delays;
    private int _disposed;

    private StallProbeArm(CancellationTokenSource disarm) => _disarm = disarm;

    /// <summary>
    /// How many times the arm waited for its trigger. One on any armed read; zero when the collector declared
    /// no budget or the target is not SQL Server. Never more than one — see the type comment.
    /// </summary>
    public int Delays => Volatile.Read(ref _delays);

    /// <summary>How many probes this arm dispatched. Zero or one, for the life of the arm.</summary>
    public int Fires => Volatile.Read(ref _fires);

    /// <summary>
    /// Arms a read. Always returns a non-null arm to dispose; <see cref="Delays"/> says whether a timer started.
    /// </summary>
    /// <param name="engine">The target's engine; only SQL Server is armed.</param>
    /// <param name="wallClockBudget">The collector's <c>PerItemWallClockBudget</c>; null leaves the arm inert.</param>
    /// <param name="observe">
    /// Reads live client state at the trigger, once, from the arm's task, so it must be safe while the drain reads.
    /// </param>
    /// <param name="fire">
    /// Dispatches the probe. Not awaited, so it handles its own failures; synchronous throws are swallowed.
    /// </param>
    /// <param name="onDecision">Optional: told every decision with the policy's reason, so the arm needs no logger.</param>
    /// <param name="delay">
    /// Optional: how the arm waits, default <see cref="Task.Delay(TimeSpan, CancellationToken)"/>; injectable for tests.
    /// </param>
    public static StallProbeArm Start(
        CollectorTargetEngine engine,
        TimeSpan? wallClockBudget,
        Func<StallProbeObservation> observe,
        Func<StallProbeObservation, Task> fire,
        Action<StallProbeDecision>? onDecision = null,
        Func<TimeSpan, CancellationToken, Task>? delay = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(observe);
        ArgumentNullException.ThrowIfNull(fire);

        var arm = new StallProbeArm(CancellationTokenSource.CreateLinkedTokenSource(cancellationToken));

        if (engine != CollectorTargetEngine.SqlServer ||
            StallWaitProbePolicy.TriggerElapsedFor(wallClockBudget) is not { } trigger)
        {
            /* Inert. Deliberately without calling observe or fire, and without reporting a decision: a
               collector that is not a candidate is not a diagnosis, and an onDecision line per unbudgeted
               collector per server per cycle is ~25,000 log lines an hour saying nothing happened. */
            return arm;
        }

        _ = arm.RunAsync(engine, wallClockBudget, trigger, observe, fire, onDecision, delay ?? Task.Delay);
        return arm;
    }

    private async Task RunAsync(
        CollectorTargetEngine engine,
        TimeSpan? wallClockBudget,
        TimeSpan trigger,
        Func<StallProbeObservation> observe,
        Func<StallProbeObservation, Task> fire,
        Action<StallProbeDecision>? onDecision,
        Func<TimeSpan, CancellationToken, Task> delay)
    {
        try
        {
            Interlocked.Increment(ref _delays);
            await delay(trigger, _disarm.Token).ConfigureAwait(false);

            /* Observed ONCE. The probe row records the same observation the decision was made on, so
               "why did this fire" is answerable from the stored row rather than from a second, later
               reading of a counter that has moved since. */
            var observation = observe();
            var decision = StallWaitProbePolicy.Decide(engine, wallClockBudget, observation);
            onDecision?.Invoke(decision);

            if (!decision.Fire)
            {
                return;
            }

            Interlocked.Increment(ref _fires);

            /* Not awaited: the probe outlives this arm by design. Its own budget bounds it and its own
               failure handling records what happened, so there is nothing here to wait for and nothing to
               report if we did. */
            _ = fire(observation);
        }
        catch (OperationCanceledException)
        {
            /* The read finished before the trigger, or the service is stopping. Both are the ordinary path
               for ~99% of runs and neither is worth a word. */
        }
        catch (Exception)
        {
            /* An arm must never be able to fault a collection sweep. There is no logger here by design (see
               onDecision), and a diagnostic that cannot be taken is not a collection failure. */
        }
    }

    /// <summary>
    /// Disarms a sample that has not fired. A fired probe is untouched.
    /// Idempotent by necessity: the call site disarms explicitly when the read ends and keeps a <c>using</c> for the exception
    /// paths, so two disposals is the ordinary case and must not throw <see cref="ObjectDisposedException"/>.
    /// </summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _disarm.Cancel();
        _disarm.Dispose();
    }
}
