/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #13019: one read at a time for a window whose pickers can change while it reads. A choice made during a read drops that read's
/// answer or error, and the newest choice is read once when it ends. Not thread-safe: every caller runs on the UI thread.
/// </summary>
internal sealed class NewestChoiceRead
{
    private bool _running;
    private bool _drawing;
    private bool _choiceChanged;

    /// <summary>
    /// Reads and draws, or marks the running read as out of date. <paramref name="read"/> takes the choices when it is called. A call
    /// made by <paramref name="draw"/> itself (it fills a picker) is no new choice.
    /// </summary>
    internal async Task ReadNewestAsync<T>(Func<Task<T>> read, Action<T> draw, Action<Exception> drawError)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentNullException.ThrowIfNull(draw);
        ArgumentNullException.ThrowIfNull(drawError);

        if (_running)
        {
            _choiceChanged |= !_drawing;
            return;
        }

        _running = true;
        try
        {
            do
            {
                _choiceChanged = false;
                try
                {
                    var answer = await read();
                    if (!_choiceChanged)
                    {
                        _drawing = true;
                        draw(answer);
                    }
                }
                catch (Exception ex) when (_choiceChanged || ex is not OperationCanceledException)
                {
                    if (!_choiceChanged)
                    {
                        drawError(ex);
                    }
                }
                finally
                {
                    _drawing = false;
                }
            }
            while (_choiceChanged);
        }
        finally
        {
            _running = false;
        }
    }
}
