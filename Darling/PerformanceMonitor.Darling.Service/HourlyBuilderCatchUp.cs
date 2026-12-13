/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #9993: runs the capped hourly builders of <c>query_stats</c> (the host rollup and the Query Heatmap's cells) one tick at a time, and gives a
/// builder whose tick left work behind further ticks, one after another, until it has caught up or the catch-up budget ends.
///
/// <para>A builder's tick is bounded by its own caps, so a builder that is many hours behind (after an upgrade, or after the service was
/// down) builds one capped slice per hourly tick, and a long read takes every hour not yet built from the raw rows. The catch-up gives it the
/// rest of its compute time in the same hour. Each catch-up tick is the builder's own tick under its own caps.</para>
///
/// <para>One gate covers every tick, the hourly tick's own and the catch-up's, so two builders never read the same raw rows at once and a
/// builder never runs twice at once. Nothing waits at the gate. When a catch-up tick still holds it, the hourly tick records its own tick of
/// that builder as skipped and goes on to its next tenant. When the hourly tick holds it, the catch-up run ends and the hourly tick's own
/// result decides whether another run follows.</para>
///
/// <para>The clock is injected, so no test needs a real wait.</para>
/// </summary>
internal sealed class HourlyBuilderCatchUp
{
    /// <summary>The step row's note on the last catch-up tick of a builder that is still behind when the budget ends.</summary>
    internal const string BudgetEndedDetail = "the catch-up budget ended, the rest waits for the next hourly tick";

    /// <summary>The step row's note on an hourly tick that found a catch-up tick still running.</summary>
    internal const string BusyDetail = "a catch-up tick was still running, so this hour's tick was left to it";

    /// <summary>What one tick reported: the counts for its step row, and whether it left work a further tick would take.</summary>
    internal readonly record struct TickOutcome(StorePassSteps.StepCounts Counts, bool Behind);

    /// <summary>One builder: the step its rows are written under, and one tick of it.</summary>
    internal sealed record Builder(string Step, Func<CancellationToken, Task<TickOutcome>> RunTickAsync);

    /// <summary>Writes one step row around <paramref name="body"/>, as <see cref="StorePassSteps.Recorder.StepAsync"/> does.</summary>
    internal delegate Task StepWriter(string step, Func<Task<StorePassSteps.StepCounts>> body);

    /// <summary>Why a catch-up run ended.</summary>
    internal enum CatchUpEnd
    {
        /// <summary>Every builder it took has caught up, or left the run after a tick that failed.</summary>
        CaughtUp,

        /// <summary>The budget ended with a builder still behind.</summary>
        BudgetEnded,

        /// <summary>The hourly tick was running its own tick of a builder, so the run left the rest to it.</summary>
        HourlyTickRunning,
    }

    /// <summary>What one catch-up run did: the ticks it ran, why it ended, and the builders still behind at its end.</summary>
    internal sealed record CatchUpResult(int Ticks, CatchUpEnd End, IReadOnlyList<string> StillBehind);

    /* 1 while a tick runs, the hourly tick's or the catch-up's. */
    private int _tickRunning;
    private readonly object _behindLock = new();
    private readonly HashSet<string> _behind = new(StringComparer.Ordinal);

    /// <summary>Whether a builder's last hourly tick left work behind that no catch-up run has taken yet.</summary>
    internal bool Wanted
    {
        get
        {
            lock (_behindLock)
            {
                return _behind.Count > 0;
            }
        }
    }

    /// <summary>
    /// Whether a tick of a builder that plans at most <paramref name="planCap"/> hours left work a further tick would take. It did when it stopped
    /// at its time cap with planned hours not started, or when its plan was full, because the plan lists no hour past its cap. A tick that built
    /// nothing gets no further tick: its hours failed or its time went elsewhere, and the next hourly tick plans them again.
    /// </summary>
    internal static bool LeftWorkBehind(int hoursBuilt, int failed, int deferred, int planCap) =>
        hoursBuilt > 0 && (deferred > 0 || hoursBuilt + failed + deferred >= planCap);

    /// <summary>
    /// The hourly tick's own tick of <paramref name="builder"/>, under the gate. When a catch-up tick holds the gate this writes a skipped step
    /// row and returns at once, and the builder counts as behind so a catch-up run follows this hourly tick. A tick that fails goes on to the
    /// caller, as it does without the gate.
    /// </summary>
    internal async Task RunHourlyTickAsync(Builder builder, StepWriter writeStep, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(writeStep);

        cancellationToken.ThrowIfCancellationRequested();
        if (!TryTakeGate())
        {
            SetBehind(builder.Step, true);
            await writeStep(builder.Step, () => Task.FromResult(new StorePassSteps.StepCounts(Skipped: true, Detail: BusyDetail)));
            return;
        }

        try
        {
            SetBehind(builder.Step, false);
            await writeStep(builder.Step, async () =>
            {
                var outcome = await builder.RunTickAsync(cancellationToken);
                SetBehind(builder.Step, outcome.Behind);
                return outcome.Counts;
            });
        }
        finally
        {
            ReleaseGate();
        }
    }

    /// <summary>
    /// One catch-up run: takes the builders of <paramref name="builders"/> whose last hourly tick left work behind and runs their ticks in turn,
    /// each under the gate and each writing its own step row, until every one has caught up. No tick starts once <paramref name="utcNow"/>
    /// reaches <paramref name="deadlineUtc"/>, and the last tick of a builder that is still behind at that point says so in its row. A tick that
    /// fails is logged and its builder leaves the run, and the others go on. The run ends when it finds the hourly tick running a builder.
    /// Cancellation ends the run.
    /// </summary>
    internal async Task<CatchUpResult> RunCatchUpAsync(
        IReadOnlyList<Builder> builders, StepWriter writeStep, Func<DateTime> utcNow, DateTime deadlineUtc, ILogger logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(builders);
        ArgumentNullException.ThrowIfNull(writeStep);
        ArgumentNullException.ThrowIfNull(utcNow);
        ArgumentNullException.ThrowIfNull(logger);

        var pending = TakeBehind(builders);
        var ticks = 0;
        var index = 0;
        while (pending.Count > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (index >= pending.Count)
            {
                index = 0;
            }

            if (utcNow() >= deadlineUtc)
            {
                var stillBehind = pending.ConvertAll(b => b.Step);
                logger.LogInformation(
                    "Hourly builder catch-up: the budget ended after {Ticks} tick(s) with {Behind} still behind, and the next hourly tick takes the rest",
                    ticks, string.Join(", ", stillBehind));
                return new CatchUpResult(ticks, CatchUpEnd.BudgetEnded, stillBehind);
            }

            if (!TryTakeGate())
            {
                var stillBehind = pending.ConvertAll(b => b.Step);
                logger.LogInformation(
                    "Hourly builder catch-up: the hourly tick is running a builder, so the run ended after {Ticks} tick(s) with {Behind} still behind",
                    ticks, string.Join(", ", stillBehind));
                return new CatchUpResult(ticks, CatchUpEnd.HourlyTickRunning, stillBehind);
            }

            var builder = pending[index];
            var behind = false;
            try
            {
                ticks++;
                await writeStep(builder.Step, async () =>
                {
                    var outcome = await builder.RunTickAsync(cancellationToken);
                    behind = outcome.Behind;
                    return behind && utcNow() >= deadlineUtc
                        ? outcome.Counts with { Detail = outcome.Counts.Detail is null ? BudgetEndedDetail : $"{outcome.Counts.Detail}. {BudgetEndedDetail}" }
                        : outcome.Counts;
                });
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                behind = false;
                logger.LogWarning("Hourly builder catch-up: a tick of {Step} could not run and the next hourly tick retries: {Message}", builder.Step, ex.Message);
            }
            finally
            {
                ReleaseGate();
            }

            if (behind)
            {
                index++;
            }
            else
            {
                pending.RemoveAt(index);
            }
        }

        if (ticks > 0)
        {
            logger.LogInformation("Hourly builder catch-up: caught up after {Ticks} tick(s)", ticks);
        }

        return new CatchUpResult(ticks, CatchUpEnd.CaughtUp, Array.Empty<string>());
    }

    /// <summary>
    /// #11499: runs <paramref name="work"/> under the gate, so it never overlaps a builder's tick or a catch-up run. Returns false without running it
    /// when a tick holds the gate. Nothing waits.
    /// </summary>
    internal async Task<bool> TryRunExclusiveAsync(Func<Task> work, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(work);

        cancellationToken.ThrowIfCancellationRequested();
        if (!TryTakeGate())
        {
            return false;
        }

        try
        {
            await work().ConfigureAwait(false);
            return true;
        }
        finally
        {
            ReleaseGate();
        }
    }

    private bool TryTakeGate() => Interlocked.CompareExchange(ref _tickRunning, 1, 0) == 0;

    private void ReleaseGate() => Volatile.Write(ref _tickRunning, 0);

    private void SetBehind(string step, bool behind)
    {
        lock (_behindLock)
        {
            if (behind)
            {
                _behind.Add(step);
            }
            else
            {
                _behind.Remove(step);
            }
        }
    }

    private List<Builder> TakeBehind(IReadOnlyList<Builder> builders)
    {
        var taken = new List<Builder>();
        lock (_behindLock)
        {
            foreach (var builder in builders)
            {
                if (_behind.Remove(builder.Step))
                {
                    taken.Add(builder);
                }
            }
        }

        return taken;
    }
}
