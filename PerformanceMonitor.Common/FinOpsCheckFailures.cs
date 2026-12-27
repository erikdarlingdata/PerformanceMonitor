/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// The FinOps recommendation checks of one run that could not be read (#13501). Each check swallows its own failure, so without this
/// an empty list reads as "nothing to recommend".
/// </summary>
public sealed class FinOpsCheckFailures
{
    private readonly List<string> _names = [];
    private Exception? _first;

    /// <summary>The failed checks, each once, in the order they ran.</summary>
    public IReadOnlyList<string> Names => _names;

    /// <summary>Records one failed check. Its signature is the readers' failure callback.</summary>
    public void Add(string label, Exception exception)
    {
        _first ??= exception;
        if (!_names.Contains(label, StringComparer.Ordinal))
        {
            _names.Add(label);
        }
    }

    /// <summary>Throws when every one of <paramref name="allChecks"/> failed and nothing was found: that is a failed read, not an empty answer.</summary>
    public void ThrowIfAllFailed(IReadOnlyCollection<string> allChecks, int found)
    {
        if (found == 0 && _first is not null && allChecks.All(c => _names.Contains(c, StringComparer.Ordinal)))
        {
            throw new InvalidOperationException("No recommendation check could be read: " + _first.Message, _first);
        }
    }

    /// <summary>The screen's note: <paramref name="note"/> with the failed checks under it. Null when there is neither.</summary>
    public string? NoteWith(string? note)
    {
        if (_names.Count == 0)
        {
            return note;
        }

        var failed = "Checks that could not be read: " + string.Join(", ", _names) + ".";
        return string.IsNullOrEmpty(note) ? failed : note + "\n" + failed;
    }
}
