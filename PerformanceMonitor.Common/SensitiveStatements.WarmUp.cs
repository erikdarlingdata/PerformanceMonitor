/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Common;

/// <summary>
/// The waiting half of the start-up warm-up (#5478). The warm-up itself lives in <c>AlertStatementFilter.WarmUpAsync</c>
/// (Alerting), which Common cannot see, so it registers its task here. Every path that judges a large document asks
/// here whether the warm-up is still running.
/// <para><b>One deadline.</b> Any caller waits at most until the warm-up's start + 3 s, so a hung warm-up costs the
/// process 3 s once, not per caller.</para>
/// <para><b>Size gate.</b> Only a call that will judge at least <see cref="WarmUpWaitGateChars"/> characters waits.
/// Below that a cold walk fits the base budget, and a UI thread firing a small alert is never held.</para>
/// </summary>
public static partial class SensitiveStatements
{
    /// <summary>The longest, counted from the moment the warm-up started, that anyone waits for it.</summary>
    internal static readonly TimeSpan WarmUpWaitLimit = TimeSpan.FromSeconds(3);

    /// <summary>
    /// The text a call must judge, in total, before it waits for a running warm-up: 256 KB. Below it a cold walk of
    /// the filter code fits inside the base budget (<see cref="ReadBudget"/>), so waiting would only delay the call.
    /// </summary>
    internal const int WarmUpWaitGateChars = 256 * 1024;

    /// <summary>The warm-up task and the moment it started, written together so a reader never pairs one warm-up's task
    /// with another's start.</summary>
    private sealed record WarmUpState(Task Task, long StartedTimestamp);

    private static WarmUpState? s_warmUpState;

    /// <summary>True on the warm-up's own async flow, so its own judging calls never wait on it. The flag is async-local:
    /// it follows the warm-up across its awaits and never reaches a caller's thread.</summary>
    private static readonly AsyncLocal<bool> s_insideWarmUp = new();

    /// <summary>
    /// Registers a warm-up and starts <paramref name="body"/> on the thread pool. The registration is written BEFORE
    /// the body can run, so nothing the body does can see an older warm-up. The returned task always completes
    /// normally: a body that throws is swallowed, because the first real call does the same work.
    /// </summary>
    internal static Task StartWarmUp(Func<Task> body)
    {
        ArgumentNullException.ThrowIfNull(body);

        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        SetWarmUp(done.Task, Stopwatch.GetTimestamp());

        _ = Task.Run(async () =>
        {
            s_insideWarmUp.Value = true;
            try
            {
                await body().ConfigureAwait(false);
            }
#pragma warning disable CA1031 // a warm-up that fails changes nothing: the first real call does the same work
            catch (Exception)
#pragma warning restore CA1031
            {
            }
            finally
            {
                done.TrySetResult();
            }
        });

        return done.Task;
    }

    /// <summary>The registered warm-up task, or null. Tests read it to prove the registration comes first.</summary>
    internal static Task? RegisteredWarmUp => Volatile.Read(ref s_warmUpState)?.Task;

    /// <summary>Sets (or, with null, clears) the registered warm-up. Tests stage a fake with it.</summary>
    internal static void SetWarmUp(Task? warmUp, long startedTimestamp) =>
        Volatile.Write(ref s_warmUpState, warmUp is null ? null : new WarmUpState(warmUp, startedTimestamp));

    /// <summary>How many times a caller waited on a running warm-up: a blocking wait or an await that began. A test
    /// seam: it proves the warm-up's own judging calls never wait on it, without timing them.</summary>
    internal static long WarmUpWaits => Interlocked.Read(ref s_warmUpWaits);

    private static long s_warmUpWaits;

    /// <summary>
    /// True only while a call could still be made to wait: a warm-up is registered, not completed, the caller is not
    /// the warm-up itself, and its single deadline has not passed. A cheap read, so callers size a document only when
    /// this is true (#5484). Shares <see cref="IsWarmUpPending"/> with the waits.
    /// </summary>
    internal static bool WarmUpPending
    {
        get
        {
            var state = Volatile.Read(ref s_warmUpState);
            return state is not null && IsWarmUpPending(state.Task, state.StartedTimestamp, WarmUpWaitLimit, out _);
        }
    }

    /// <summary>
    /// The one definition of "a wait could still happen": a warm-up exists, it has not completed, the caller is not the
    /// warm-up, and time is left before start + <paramref name="limit"/>. <paramref name="remaining"/> is the time left.
    /// </summary>
    private static bool IsWarmUpPending(Task? warmUp, long startedTimestamp, TimeSpan limit, out TimeSpan remaining)
    {
        remaining = TimeSpan.Zero;
        if (warmUp is null || warmUp.IsCompleted || s_insideWarmUp.Value)
        {
            return false;
        }

        remaining = limit - Stopwatch.GetElapsedTime(startedTimestamp);
        return remaining > TimeSpan.Zero;
    }

    /// <summary>
    /// Blocks while a warm-up is running, when this call will judge <paramref name="judgedChars"/> characters in total
    /// and that is at least <see cref="WarmUpWaitGateChars"/>, never past the single deadline. For callers already on
    /// a pool thread (the MCP and web sweep) or that carry small text (an alert). Never throws.
    /// </summary>
    internal static void WaitForWarmUp(long judgedChars)
    {
        if (judgedChars < WarmUpWaitGateChars)
        {
            return;
        }

        var state = Volatile.Read(ref s_warmUpState);
        if (state is not null)
        {
            WaitForWarmUp(state.Task, state.StartedTimestamp, WarmUpWaitLimit);
        }
    }

    /// <summary>
    /// The sized form: <paramref name="sizeOfCall"/> (a walk of the whole result, which for an MCP result can copy
    /// megabytes) runs only while <see cref="WarmUpPending"/> is true. Never throws from the wait, but a throw from
    /// <paramref name="sizeOfCall"/> is the caller's.
    /// </summary>
    internal static void WaitForWarmUp(Func<long> sizeOfCall)
    {
        ArgumentNullException.ThrowIfNull(sizeOfCall);

        if (WarmUpPending)
        {
            WaitForWarmUp(sizeOfCall());
        }
    }

    /// <summary>
    /// True when there is nothing to wait for or the warm-up finished, false when the deadline (start + limit)
    /// passed first or the wait failed. Nothing waits when the caller is the warm-up itself. Never throws.
    /// </summary>
    internal static bool WaitForWarmUp(Task? warmUp, long startedTimestamp, TimeSpan limit)
    {
        if (warmUp is null || warmUp.IsCompleted || s_insideWarmUp.Value)
        {
            return true;
        }

        if (!IsWarmUpPending(warmUp, startedTimestamp, limit, out var remaining))
        {
            return false;
        }

        try
        {
            Interlocked.Increment(ref s_warmUpWaits);
            return warmUp.Wait(remaining);
        }
#pragma warning disable CA1031 // a failed wait changes nothing: the call is judged as it would be cold
        catch (Exception)
#pragma warning restore CA1031
        {
            return false;
        }
    }

    /// <summary>
    /// The async twin, for callers on a thread that must not block (the alert engine's fire path, which Lite drives
    /// from its UI thread). Completed in the same cases as the sync wait, otherwise it waits for the warm-up or the
    /// deadline, whichever comes first. Never throws.
    /// </summary>
    internal static Task WhenWarmAsync()
    {
        var state = Volatile.Read(ref s_warmUpState);
        return state is null ? Task.CompletedTask : WhenWarmAsync(state.Task, state.StartedTimestamp, WarmUpWaitLimit);
    }

    internal static Task WhenWarmAsync(Task? warmUp, long startedTimestamp, TimeSpan limit)
    {
        return IsWarmUpPending(warmUp, startedTimestamp, limit, out var remaining)
            ? WaitUpToAsync(warmUp!, remaining)
            : Task.CompletedTask;
    }

    private static async Task WaitUpToAsync(Task warmUp, TimeSpan remaining)
    {
        try
        {
            Interlocked.Increment(ref s_warmUpWaits);
            await warmUp.WaitAsync(remaining).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // a timeout or a failed warm-up changes nothing: the call is judged as it would be cold
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }
}
