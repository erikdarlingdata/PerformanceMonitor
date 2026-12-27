/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #13614: the line beside the Live Snapshot button: what the grid's rows are, then what became of the last press. It also tells whether a
/// snapshot still answers the newest choice of a time range. An automatic refresh is no such choice.
/// </summary>
internal sealed class LiveSnapshotLine(StripGridReads reads)
{
    internal const string RangeChanged = "Live snapshot not shown: another time range was picked while it ran. Press Live Snapshot again to see what runs now.";

    private string _rows = "";
    private string _press = "";
    private int _pressStaysFor;
    private int _startedAt;
    private object? _range;

    internal string Text => _rows.Length == 0 || _press.Length == 0 ? _rows + _press : $"{_rows} | {_press}";

    /// <summary>The button was pressed while the toolbar held <paramref name="range"/>.</summary>
    internal void Start(object? range)
    {
        (_startedAt, _range) = (reads.Newest, range);
        (_press, _pressStaysFor) = ("Querying...", int.MaxValue);
    }

    /// <summary>False when a person picked a range on the strip since the press, or the toolbar holds another one.</summary>
    internal bool IsStillWanted(object? range) => !reads.PickedAfter(_startedAt) && Equals(_range, range);

    /// <summary>The press ended without rows. A read that already runs keeps the sentence when it draws, a later one takes it away.</summary>
    internal void EndWithoutRows(string sentence) => (_press, _pressStaysFor) = (sentence, reads.Newest);

    /// <summary>The live rows are drawn.</summary>
    internal void LiveRows(string label) => (_rows, _press) = (label, "");

    /// <summary>A stored read drew its rows. A strip that raises its old selection again (<paramref name="carried"/>) is no new choice, so the sentence stays.</summary>
    internal void StoredRows(StripGridReads.Ticket read, string label = "", bool carried = false)
    {
        _rows = label;
        if (!carried && read.BeganAfter(_pressStaysFor))
        {
            _press = "";
        }
    }
}
