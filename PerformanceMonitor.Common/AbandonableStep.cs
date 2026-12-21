/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Common;

/// <summary>How one run of an <see cref="AbandonableStep"/> ended.</summary>
public enum AbandonableStepOutcome
{
    /// <summary>The step finished within its deadline.</summary>
    Completed,

    /// <summary>The step threw; the exception rides <see cref="AbandonableStepResult.Exception"/>.</summary>
    Faulted,

    /// <summary>The deadline elapsed first. The step's task is ABANDONED, not cancelled — it may still
    /// be running; the in-flight guard keeps it from being relaunched until it truly ends.</summary>
    Abandoned,

    /// <summary>A previously-abandoned run is still wedged, so this run never started.</summary>
    SkippedStillRunning,

    /// <summary>The caller's token cancelled while waiting.</summary>
    Cancelled,
}

/// <summary>One run's outcome plus the fault when there was one.</summary>
public readonly record struct AbandonableStepResult(AbandonableStepOutcome Outcome, Exception? Exception = null);

/// <summary>
/// A sequential background-loop step that may not hold the loop past a deadline (#2148). Lite's collection ladder ran
/// its steps in sequence, and one step wedged on an Azure elastic pool stopped all collection, because exception
/// handling bounds throws and nothing bounded a hang.
///
/// <para>The step races <see cref="Task.WhenAny(Task, Task)"/> against a deadline, and an in-flight guard clears only
/// when the underlying task truly finishes. An abandoned run is never overlapped by a relaunch, and the step becomes
/// runnable again when it dies. Abandonment is not cancellation: the wedged task already ignored cooperative signals.</para>
///
/// <para>Outcomes are returned, never thrown, so the loop's next steps run. A synchronous throw from the delegate is
/// <see cref="AbandonableStepOutcome.Faulted"/> with the guard released.</para>
/// </summary>
public sealed class AbandonableStep
{
    private int _inFlight;

    /// <summary>Whether a run is currently holding the guard — an abandoned run still counts until its
    /// task truly ends. Exposed for the caller's logging/diagnostics, racy by nature.</summary>
    public bool IsInFlight => Volatile.Read(ref _inFlight) == 1;

    /// <summary>
    /// Runs <paramref name="step"/> unless a prior run is still wedged, waiting at most <paramref name="timeout"/> before
    /// abandoning it and returning control to the loop. <paramref name="onLateFault"/> surfaces an exception thrown by a run
    /// after it was abandoned, which no other path would log. A fault landing between the deadline decision and the
    /// abandonment flag can be missed (never doubled).
    /// <para><paramref name="holdUntilStepEnds"/> is a lease whose lifetime must match the guard's. Ownership transfers to
    /// this call, which disposes it exactly once when the in-flight guard clears: for an abandoned run, when the wedged task
    /// truly ends. A <c>using</c> in the caller's loop iteration would release it while the abandoned work still runs (#2165).
    /// It is released one step behind the guard, so a caller that finds the lease free is never told
    /// <see cref="AbandonableStepOutcome.SkippedStillRunning"/>.</para>
    /// <para><paramref name="cancellationToken"/> is last, per CA1068.</para>
    /// </summary>
    public async Task<AbandonableStepResult> RunAsync(
        Func<Task> step, TimeSpan timeout, Action<Exception>? onLateFault = null,
        IDisposable? holdUntilStepEnds = null, CancellationToken cancellationToken = default)
    {
        if (step is null)
        {
            /* Ownership transferred on entry, so even the argument-validation exit releases. A lease that
               survived a throw from here would hold its gate for the life of the process. */
            ReleaseHold(holdUntilStepEnds);
            throw new ArgumentNullException(nameof(step));
        }

        if (Interlocked.CompareExchange(ref _inFlight, 1, 0) != 0)
        {
            /* This call holds no guard, so it has nothing to hand to a task it never started — the run
               still wedged is an EARLIER one, carrying its own hold. Release now rather than pin this lease
               to a completion that was never ours. */
            ReleaseHold(holdUntilStepEnds);
            return new AbandonableStepResult(AbandonableStepOutcome.SkippedStillRunning);
        }

        Task work;
        try
        {
            work = step();
        }
        catch (Exception ex)
        {
            Interlocked.Exchange(ref _inFlight, 0);
            ReleaseHold(holdUntilStepEnds);
            return new AbandonableStepResult(AbandonableStepOutcome.Faulted, ex);
        }

        var abandoned = new StrongBox<bool>(false);

        /* The guard clears when the task TRULY ends — completion, fault, or cancellation — never when
           the deadline merely moves the loop on. Faults on the abandoned path are observed here (so an
           abandoned-then-faulted task cannot surface as UnobservedTaskException) AND handed to
           onLateFault, because a discarded exception from the wedged run is exactly the diagnostic the
           field report needs. The caller's hold rides this same moment, one step behind the guard — every
           outcome still reachable from here (Completed, Faulted, Abandoned, Cancelled) leaves the release to
           this continuation, because on all four the task itself is what decides when the work is over. */
        _ = work.ContinueWith(
            (t, state) =>
            {
                var self = (AbandonableStep)state!;
                var fault = t.Exception; /* observe unconditionally */
                if (fault is not null && Volatile.Read(ref abandoned.Value))
                {
                    try
                    {
                        onLateFault?.Invoke(fault.GetBaseException());
                    }
                    catch
                    {
                        /* A throwing log callback must not take the continuation down. */
                    }
                }

                Interlocked.Exchange(ref self._inFlight, 0);
                ReleaseHold(holdUntilStepEnds);
            },
            this,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);

        var finished = await Task.WhenAny(work, Task.Delay(timeout, cancellationToken)).ConfigureAwait(false);

        if (finished != work)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return new AbandonableStepResult(AbandonableStepOutcome.Cancelled);
            }

            Volatile.Write(ref abandoned.Value, true);
            return new AbandonableStepResult(AbandonableStepOutcome.Abandoned);
        }

        try
        {
            await work.ConfigureAwait(false);
            return new AbandonableStepResult(AbandonableStepOutcome.Completed);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return new AbandonableStepResult(AbandonableStepOutcome.Cancelled);
        }
        catch (Exception ex)
        {
            return new AbandonableStepResult(AbandonableStepOutcome.Faulted, ex);
        }
    }

    /* Every release of the caller's hold goes through here, so "exactly once on every path" is one call per
       path rather than a Dispose() spelled five ways. Swallows a throwing Dispose for the same reason the
       late-fault callback is wrapped: a caller-supplied disposable must not take the continuation down and
       with it the guard's own release, which would turn one bad Dispose into a permanently dead step. */
    private static void ReleaseHold(IDisposable? hold)
    {
        try
        {
            hold?.Dispose();
        }
        catch
        {
            /* The caller's bug, and not one worth making this loop's hang. */
        }
    }
}
