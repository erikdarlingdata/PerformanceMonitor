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
/// #13956: the read behind a panel that can be closed. It runs only while the panel is open, once per <see cref="Renew"/>, and an answer that
/// ends after a newer one began is dropped. Not thread-safe: every caller runs on the UI thread.
/// </summary>
/// <param name="show">Draws an answer, or a sentence in its place, or neither while the panel is closed.</param>
/// <param name="onFailed">Told why a read failed. The panel says that it did not load.</param>
internal sealed class OpenPanelRead<T>(Action<T?, string?> show, Action<Exception> onFailed) where T : class
{
    private Func<CancellationToken, Task<T>>? _read;
    private CancellationTokenSource? _running;
    private bool _open;
    private bool _owed;

    /// <summary>The range or the filters have a new answer elsewhere on the page, so the panel's own is out of date. <paramref name="read"/> gets the new one.</summary>
    internal Task Renew(Func<CancellationToken, Task<T>> read)
    {
        Stop();
        (_read, _owed) = (read, true);
        show(null, null);
        return ReadIfOwedAsync();
    }

    /// <summary>The page has nothing for the current choice: the panel says <paramref name="text"/> until the next <see cref="Renew"/>.</summary>
    internal void Fail(string text)
    {
        Stop();
        (_read, _owed) = (null, false);
        show(null, text);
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

    private void Stop()
    {
        _owed |= _running is not null;
        _running?.Cancel();
        _running = null;
    }

    private async Task ReadIfOwedAsync()
    {
        if (!_open || !_owed || _read is not { } read)
        {
            return;
        }

        _owed = false;
        using var mine = _running = new CancellationTokenSource();
        show(null, EmptyState.LoadingText);
        try
        {
            var answer = await read(mine.Token);
            if (ReferenceEquals(_running, mine))
            {
                _running = null;
                show(answer, null);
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
                /* The page was left. Its next load renews the read, and so does opening the panel again. */
                _owed = true;
                return;
            }

            show(null, EmptyState.NotLoadedText);
            onFailed(ex);
        }
    }
}
