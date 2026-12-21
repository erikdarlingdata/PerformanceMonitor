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

namespace PerformanceMonitor.Ui;

/// <summary>How much a refresh pass covers. A wider scope includes the narrower one.</summary>
internal enum RefreshScope
{
    /// <summary>Only the visible tab's read (a tab or sub-tab switch).</summary>
    VisibleTab = 1,

    /// <summary>The visible tab's read plus the chrome around it: server clock, alert badge, status line.</summary>
    Full = 2,

    /// <summary>
    /// #8647: a <see cref="Full"/> pass without its visible-tab read: the chrome around the tab (server clock, range picker,
    /// alert badge, status line). Only the coordinator asks for it, as the second half of a split <see cref="Full"/> replay.
    /// </summary>
    Surround = 3,
}

/// <summary>
/// <para>One refresh pass in flight at a time, and the newest request that arrives meanwhile runs when it ends (#5371).
/// A timer tick must not start a second full refresh over a tab-switch read, and a tab switch or time-range change that
/// arrives during a refresh must not be dropped, which would leave the combo on the new choice and the charts on the old.</para>
///
/// <para><b>Latest wins.</b> A <see cref="RequestAsync"/> that arrives while a pass runs is remembered (only the newest,
/// with the widest scope among them plus the scope of the pass it superseded, so a timer pass's alert badge and status
/// are not lost). The running pass's token is cancelled so it stops at its next stage boundary, and the remembered request
/// runs once the pass returns. A pass reads the UI's selection and window at its own start, so a replay loads whatever is
/// selected when it begins.</para>
///
/// <para><b>The picked tab goes first (#8647).</b> A tab or sub-tab switch that arrives while a pass runs replays as two
/// passes in the same loop: <see cref="RefreshScope.VisibleTab"/> first, then <see cref="RefreshScope.Surround"/> (the rest
/// of <see cref="RefreshScope.Full"/>), so the tab the user just picked is not read after the clock, range picker and
/// badges. A request during either half cancels it, and the chrome the first half owed is merged into the next replay.
/// Still one pass at a time.</para>
///
/// <para><b>A poll does not queue.</b> <see cref="PollAsync"/> is the timer tick: when a pass is running or remembered the
/// data is being refreshed now, so the tick starts nothing. A user gesture asks for a state the running pass was not
/// started for, so it must run.</para>
///
/// <para><b>Released on failure.</b> The flag is cleared in a <c>finally</c>, and a pass that throws is reported through the
/// fault callback while the loop carries on, so one failed read cannot wedge later refreshes. Nothing here throws to the
/// caller, which is an <c>async void</c> handler.</para>
///
/// <para><b>Not thread-safe, deliberately.</b> Every caller is a dispatcher handler, so requests and continuations are
/// serialised on the UI thread (as <see cref="ScopedLoadGenerations"/>).</para>
/// </summary>
internal sealed class RefreshCoordinator
{
    private readonly Func<RefreshScope, CancellationToken, Task> _pass;
    private readonly Action<Exception> _onFault;

    private bool _running;
    private RefreshScope? _pending;
    private bool _pendingHasSwitch;
    private bool _currentOwesSurround;
    private CancellationTokenSource? _current;
    private RefreshScope _currentScope;
    private TaskCompletionSource? _drained;

    /// <param name="pass">One refresh pass. It must read the selection and window when it starts, and check the token
    /// between its stages (and before painting) so a superseded pass stops.</param>
    /// <param name="onFault">Told about a pass that threw (not one a newer request superseded: whatever it threw, its replay runs and nothing is reported). Must not throw.</param>
    internal RefreshCoordinator(Func<RefreshScope, CancellationToken, Task> pass, Action<Exception> onFault)
    {
        ArgumentNullException.ThrowIfNull(pass);
        ArgumentNullException.ThrowIfNull(onFault);
        _pass = pass;
        _onFault = onFault;
    }

    /// <summary>True while a pass is running.</summary>
    internal bool IsRunning => _running;

    /// <summary>True when a request arrived during the running pass and will run when it ends.</summary>
    internal bool HasPending => _pending is not null;

    /// <summary>
    /// A user gesture or catch-up (tab switch, time-range change, filter change, manual refresh). Starts a pass when idle.
    /// When one is running, remembers this request (latest wins) and supersedes the running pass. The task completes when
    /// the whole run, replay included, has finished.
    /// </summary>
    internal Task RequestAsync(RefreshScope scope)
    {
        if (!_running)
        {
            return RunAsync(scope);
        }

        /* The pass being cancelled still owes its scope: a chrome half owes the chrome, and a tab half that was split off a
           Full replay owes the chrome that was to follow it, so both are carried as Full. */
        var owed = _currentScope == RefreshScope.Surround || _currentOwesSurround ? RefreshScope.Full : _currentScope;
        _pending = Widest(Widest(_pending, scope), owed);
        _pendingHasSwitch |= scope == RefreshScope.VisibleTab;
        _current?.Cancel();
        return _drained!.Task;
    }

    /// <summary>
    /// The timer tick. Starts a <see cref="RefreshScope.Full"/> pass when idle; does nothing, and queues nothing, when a
    /// pass is running or remembered.
    /// </summary>
    internal Task PollAsync() => _running ? _drained!.Task : RunAsync(RefreshScope.Full);

    private static RefreshScope Widest(RefreshScope? a, RefreshScope b) => a.HasValue && a.Value > b ? a.Value : b;

    private async Task RunAsync(RefreshScope first)
    {
        _running = true;
        _drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scope = first;
        var owesSurround = false;
        try
        {
            while (true)
            {
                using var cts = new CancellationTokenSource();
                _current = cts;
                _currentScope = scope;
                _currentOwesSurround = owesSurround;
                _pending = null;
                _pendingHasSwitch = false;

                try
                {
                    await _pass(scope, cts.Token);
                }
                catch (Exception) when (cts.IsCancellationRequested)
                {
                    /* #11933: only RequestAsync cancels this token, so a replay follows and does the work. A superseded pass
                       interrupts the read it waits on, and the store can surface that as its own exception type (DuckDB's
                       "Interrupted!"), not an OperationCanceledException. It is not a fault. */
                }
                catch (Exception ex)
                {
                    try
                    {
                        _onFault(ex);
                    }
                    catch (Exception)
                    {
                        /* The fault callback is logging; losing a log line must not strand the guard. */
                    }
                }

                _current = null;
                if (_pending is { } next)
                {
                    scope = next;
                    owesSurround = false;
                    if (next == RefreshScope.Full && _pendingHasSwitch)
                    {
                        /* #8647: a switch is waiting inside this replay: read the picked tab first, the rest of the Full scope after. */
                        scope = RefreshScope.VisibleTab;
                        owesSurround = true;
                    }
                }
                else if (owesSurround)
                {
                    scope = RefreshScope.Surround;
                    owesSurround = false;
                }
                else
                {
                    break;
                }
            }
        }
        finally
        {
            _current = null;
            _pending = null;
            _pendingHasSwitch = false;
            _currentOwesSurround = false;
            _running = false;
            _drained.TrySetResult();
        }
    }
}
