/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Ui;

/// <summary>
/// Orders the reloads of one list that is also changed in place (#13606): only the newest reload shows its answer, and a saved
/// change knows whether a reload ran beside it, whose answer can hold the state before the change. Not thread-safe: UI thread only.
/// </summary>
internal sealed class ReloadOrder
{
    private int _newest;
    private int _ended;
    private int _shown;

    /// <summary>True once the window closed: a reload then has nowhere to show its answer, so none should begin.</summary>
    internal bool Closed { get; private set; }

    /// <summary>The window closed. A running reload is out of date, and no save needs another one.</summary>
    internal void Close()
    {
        Closed = true;
        _newest++;
    }

    /// <summary>A reload begins. Every earlier one is out of date from here on.</summary>
    internal int Begin() => ++_newest;

    /// <summary>True while no later reload has begun.</summary>
    internal bool IsNewest(int load) => load == _newest;

    /// <summary>True once a later reload has shown its answer (#13634).</summary>
    internal bool Replaced(int load) => load < _shown;

    /// <summary>For a list whose first answer is drawn even while a later reload runs (#13634): false when a later reload
    /// has already shown its answer, else this one counts as shown.</summary>
    internal bool Show(int load)
    {
        if (Replaced(load))
        {
            return false;
        }

        _shown = load;
        return true;
    }

    /// <summary>The reload ended, with an answer or a failure.</summary>
    internal void End(int load)
    {
        if (IsNewest(load))
        {
            _ended = load;
        }
    }

    /// <summary>Taken as a save starts, for <see cref="RanBeside"/>. Null while a reload runs.</summary>
    internal int? Mark() => _newest == _ended ? _newest : null;

    /// <summary>True when a reload ran at any time since <paramref name="mark"/> was taken.</summary>
    internal bool RanBeside(int? mark) => !Closed && mark != _newest;
}
