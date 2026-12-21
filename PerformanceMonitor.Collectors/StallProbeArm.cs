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
/// Arms exactly one out-of-band wait sample against a server-scoped read that is still in flight (#2880), and disarms when the
/// read ends.
///
/// <para>One timer, one evaluation, one probe, never a loop: the arm waits <see cref="StallWaitProbePolicy.TriggerElapsedFor"/>
/// once and asks <see cref="StallWaitProbePolicy.Decide"/> once. A polling loop would put a second query on a struggling target
/// every cycle. <c>StallWaitProbePolicyTests.TheArm_WaitsOnce_FiresOnce_AndNeverRetries</c> counts the delays and fires.</para>
///
/// <para>The read never awaits the probe: <see cref="Start"/> hands <paramref name="fire"/> a task it does not join, and the arm's
/// own task is not joined either. The sample is stored on its own row rather than on the stalled run's <c>collection_log</c> row
/// because a run that waited for its own watchdog would carry the wait in <c>duration_ms</c> and delay the next collector.</para>
///
/// <para>Disposal cancels the arm, never the probe. A fired probe has its own budget (<see cref="StallWaitProbePolicy.HardBudget"/>)
/// and must survive the read ending, which IS the abandon the sample explains.</para>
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
    /// Arms a read. Always returns a non-null arm to dispose when the read ends, and <see cref="Delays"/> says whether a timer was
    /// ever started.
    /// </summary>
    /// <param name="engine">The target's engine; only SQL Server is armed. See <see cref="StallWaitProbePolicy.Decide"/>.</param>
    /// <param name="wallClockBudget">
    /// The collector's <c>PerItemWallClockBudget</c>. Null leaves the arm inert, which is every collector but the four that declare
    /// one.
    /// </param>
    /// <param name="observe">
    /// Reads the live client-side state at the trigger instant. Called at most once, from the arm's own task, so it must be safe to
    /// call while the drain is reading.
    /// </param>
    /// <param name="fire">
    /// Dispatches the probe. Its task is NOT awaited, so it must handle its own failures. Anything it throws synchronously is
    /// swallowed here.
    /// </param>
    /// <param name="onDecision">
    /// Optional: told every decision, fired or not, with the policy's reason. Keeps the arm free of a logger dependency.
    /// </param>
    /// <param name="delay">
    /// Optional: how the arm waits. Defaults to <see cref="Task.Delay(TimeSpan, CancellationToken)"/>. Injectable so a test can
    /// drive the trigger and count the waits.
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
