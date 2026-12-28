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
/// <para>One refresh pass at a time, and the newest request arriving meanwhile runs when it ends (#5371), so a timer tick
/// does not start a second refresh and a tab or range change is not dropped.</para>
/// <para><b>Latest wins.</b> Only the newest request is kept, with the widest scope including the superseded pass's, so a
/// timer pass's badge and status are not lost. The running pass is cancelled at its next stage boundary. A pass reads the UI
/// selection at its own start.</para>
/// <para><b>The picked tab goes first (#8647).</b> A tab switch during a pass replays as <see cref="RefreshScope.VisibleTab"/>
/// then <see cref="RefreshScope.Surround"/>. A request during either cancels it and merges in the chrome still owed.</para>
/// <para><b>The tab's own read runs only while it is on screen (#13886).</b> A pass reads its tab through <see cref="ReadTabAsync"/>.
/// Hiding the tab stops that read and not the pass, so its badges still run, and one read is owed until the tab is shown.
/// A read that outlives its pass runs through <see cref="ReadBesideAsync"/> and is stopped the same way.</para>
/// <para><b>A poll does not queue.</b> <see cref="PollAsync"/> starts nothing while a pass runs or is pending.</para>
/// <para>The flag clears in a <c>finally</c> and a throwing pass goes to the fault callback. Nothing throws to the caller, an
/// <c>async void</c> handler. <b>Not thread-safe:</b> every caller is on the UI dispatcher.</para>
/// </summary>
internal sealed class RefreshCoordinator
{
    private readonly Func<RefreshScope, CancellationToken, Task> _pass;
    private readonly Action<Exception> _onFault;
    private readonly Func<bool> _isShown;

    private bool _running;
    private bool _stopped;
    private bool _tabReadOwed;
    private CancellationTokenSource? _tabRead;
    private CancellationTokenSource? _besideStop;
    private int _besideRunning;
    private RefreshScope? _pending;
    private bool _pendingHasSwitch;
    private bool _currentOwesSurround;
    private CancellationTokenSource? _current;
    private RefreshScope _currentScope;
    private TaskCompletionSource? _drained;

    /// <param name="pass">One refresh pass. It must read the selection and window when it starts, and check the token
    /// between its stages (and before painting) so a superseded pass stops.</param>
    /// <param name="onFault">Told about a pass that threw (not one a newer request superseded: whatever it threw, its replay runs and nothing is reported). Must not throw.</param>
    /// <param name="isShown">Whether the tab is on screen now. Null means always.</param>
    internal RefreshCoordinator(Func<RefreshScope, CancellationToken, Task> pass, Action<Exception> onFault, Func<bool>? isShown = null)
    {
        ArgumentNullException.ThrowIfNull(pass);
        ArgumentNullException.ThrowIfNull(onFault);
        _pass = pass;
        _onFault = onFault;
        _isShown = isShown ?? (static () => true);
    }

    /// <summary>True while a pass is running.</summary>
    internal bool IsRunning => _running;

    /// <summary>True when a request arrived during the running pass and will run when it ends.</summary>
    internal bool HasPending => _pending is not null;

    /// <summary>#13886: true when the newest tab read was stopped because the tab was hidden or closed.</summary>
    internal bool TabReadStopped { get; private set; }

    /// <summary>
    /// #13886: runs the pass's read of its tab on a token of its own, linked to <paramref name="passToken"/>. A hidden tab starts no
    /// read and owes one. False when the read did not run to its end.
    /// </summary>
    internal async Task<bool> ReadTabAsync(Func<CancellationToken, Task> read, CancellationToken passToken)
    {
        if (!_isShown())
        {
            _tabReadOwed = true;
            return false;
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(passToken);
        TabReadStopped = false;
        _tabRead = cts;
        try
        {
            await read(cts.Token);
            return !cts.IsCancellationRequested;
        }
        catch (Exception) when (TabReadStopped)
        {
            /* The store can surface the interrupt as its own exception type, as in RunAsync. */
            return false;
        }
        finally
        {
            _tabRead = null;
        }
    }

    /// <summary>
    /// #13886: runs a read of the tab that can outlive the pass that starts it, such as a strip's. Only hiding or closing the tab
    /// stops it, a newer request does not (#11847), and so does <paramref name="within"/> when given. A stopped read ends quietly.
    /// A hidden tab starts none and owes a read.
    /// </summary>
    internal async Task ReadBesideAsync(Func<CancellationToken, Task> read, CancellationToken within = default)
    {
        /* The tab read that starts this one was stopped, so a read is owed already. */
        if (_stopped || (_tabRead is not null && TabReadStopped))
        {
            return;
        }

        if (!_isShown())
        {
            _tabReadOwed = true;
            return;
        }

        var stop = _besideStop ??= new CancellationTokenSource();
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(stop.Token, within);
        _besideRunning++;
        try
        {
            await read(cts.Token);
        }
        catch (Exception) when (cts.IsCancellationRequested)
        {
            /* The store can surface the interrupt as its own exception type, as in RunAsync. */
        }
        finally
        {
            /* A stop starts a new count, which the reads it stopped are not part of. */
            if (ReferenceEquals(stop, _besideStop))
            {
                _besideRunning--;
            }
        }
    }

    /// <summary>#13886: the tab may have been hidden. Stops its running reads and owes one. No read running: nothing to stop or owe.</summary>
    internal void StopTabReadIfHidden()
    {
        if ((_tabRead is null && _besideRunning == 0) || _isShown())
        {
            return;
        }

        _tabReadOwed = true;
        StopReads();
    }

    private void StopReads()
    {
        var beside = _besideStop;
        _besideStop = null;
        _besideRunning = 0;
        if (_tabRead is { } tabRead)
        {
            TabReadStopped = true;
            tabRead.Cancel();
        }

        beside?.Cancel();
        beside?.Dispose();
    }

    /// <summary>#13886: the hidden tab's rows are out of date, so it reads when it is shown.</summary>
    internal void OweTabRead() => _tabReadOwed = true;

    /// <summary>#13886: true once when the tab is on screen and a read is owed. The caller requests it.</summary>
    internal bool TakeOwedTabRead()
    {
        if (!_tabReadOwed || !_isShown())
        {
            return false;
        }

        _tabReadOwed = false;
        return true;
    }

    /// <summary>#13886: the tab or its window closed. Stops the running pass and reads, and nothing starts after it.</summary>
    internal void Stop()
    {
        _stopped = true;
        _pending = null;
        StopReads();
        _current?.Cancel();
    }

    /// <summary>
    /// A user gesture or catch-up (tab switch, time-range change, filter change, manual refresh). Starts a pass when idle.
    /// When one is running, remembers this request (latest wins) and supersedes the running pass. The task completes when
    /// the whole run, replay included, has finished.
    /// </summary>
    internal Task RequestAsync(RefreshScope scope)
    {
        if (_stopped)
        {
            return Task.CompletedTask;
        }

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
    internal Task PollAsync() => _stopped ? Task.CompletedTask : _running ? _drained!.Task : RunAsync(RefreshScope.Full);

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
                    /* #11933: RequestAsync cancels this token and its replay does the work, or Stop does and nothing follows. A superseded pass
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
                if (_stopped)
                {
                    break;
                }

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
