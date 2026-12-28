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

/// <summary>
/// #13956: the read behind a panel that can be closed. It runs only while the panel is open and on screen, once per <see cref="Renew"/>, and an
/// answer that ends after a newer one began is dropped. Not thread-safe: every caller runs on the UI thread.
/// </summary>
/// <param name="show">Draws an answer, or a sentence in its place, or neither while the panel is closed.</param>
/// <param name="onFailed">Told why a read failed. The panel says that it did not load.</param>
internal sealed class OpenPanelRead<T>(Action<T?, string?> show, Action<Exception> onFailed) where T : class
{
    private Func<CancellationToken, Task<T>>? _read;
    private CancellationTokenSource? _running;
    private object? _choice;
    private object? _drawnChoice;
    private int _pageReads;
    private bool _open;
    private bool _hidden;
    private bool _owed;
    private bool _waits;

    /// <summary>The page has a new answer, so the panel's own is out of date. <paramref name="read"/> gets the new one. What is drawn for the same
    /// <paramref name="choice"/> of range and filters stays until then.</summary>
    internal Task Renew(object choice, Func<CancellationToken, Task<T>> read)
    {
        Stop();
        (_read, _choice, _owed, _waits) = (read, choice, true, false);
        if (!Equals(_drawnChoice, choice))
        {
            Show(null, null);
        }

        return ReadIfOwedAsync();
    }

    /// <summary>The page starts a read of its own: a running panel read stops, so the page does not share the store with it. It is owed until the page
    /// renews it, or until the page's last read ends without that.</summary>
    internal IDisposable WaitForPage()
    {
        _pageReads++;
        _waits = true;
        Stop();
        return new PageRead(this);
    }

    private sealed class PageRead(OpenPanelRead<T> panel) : IDisposable
    {
        public void Dispose()
        {
            if (--panel._pageReads == 0)
            {
                panel._waits = false;
                _ = panel.ReadIfOwedAsync();
            }
        }
    }

    /// <summary>The page has nothing for the current choice: the panel says <paramref name="text"/> until the next <see cref="Renew"/>.</summary>
    internal void Fail(string text)
    {
        Stop();
        (_read, _owed, _waits) = (null, false, false);
        Show(null, text);
    }

    /// <summary>Opening reads what is owed. Closing stops a running read, which is then owed.</summary>
    internal Task SetOpen(bool open)
    {
        _open = open;
        if (!open)
        {
            Stop();
        }

        return ReadIfOwedAsync();
    }

    /// <summary>A panel that leaves the screen stops its read, and goes on with it when it is back.</summary>
    internal Task SetOnScreen(bool onScreen)
    {
        _hidden = !onScreen;
        if (_hidden)
        {
            Stop();
        }

        return ReadIfOwedAsync();
    }

    private void Show(T? answer, string? text)
    {
        _drawnChoice = answer is null ? null : _choice;
        show(answer, text);
    }

    private void Stop()
    {
        _owed |= _running is not null;
        /* Not Cancel: the PostgreSQL driver opens a connection to send a cancel request, and this is the UI thread. */
        _ = _running?.CancelAsync();
        _running = null;
    }

    private async Task ReadIfOwedAsync()
    {
        if (!_open || _hidden || _waits || !_owed || _read is not { } read)
        {
            return;
        }

        _owed = false;
        using var mine = _running = new CancellationTokenSource();
        if (_drawnChoice is null)
        {
            Show(null, EmptyState.LoadingText);
        }

        try
        {
            var answer = await read(mine.Token);
            if (ReferenceEquals(_running, mine))
            {
                _running = null;
                Show(answer, null);
            }
        }
        catch (Exception ex)
        {
            if (!ReferenceEquals(_running, mine))
            {
                return;
            }

            _running = null;
            if (ex is OperationCanceledException)
            {
                /* The server tab was hidden or closed. The page's next load renews the read, and so does opening the panel again. */
                _owed = true;
                return;
            }

            Show(null, EmptyState.NotLoadedText);
            onFailed(ex);
        }
    }
}
