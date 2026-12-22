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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Defers a picker list refresh out of the checkbox toggle event and coalesces toggles into ONE pending callback. The checkbox
/// sits inside the list it re-sorts, so rebuilding ItemsSource in the event throws mid tree walk. The refresh reads checkbox
/// state when it runs. The post delegate carries the dispatcher, so this type has no WPF.
/// <para>The optional selection signature applies only changes: regenerated containers can raise <c>Checked</c> and loop.</para>
/// </summary>
internal sealed class PickerRefreshCoalescer
{
    private readonly Action<Action> _post;
    private readonly Action _refresh;
    private readonly Func<string>? _selectionSignature;
    private string? _appliedSignature;
    private bool _pending;

    internal PickerRefreshCoalescer(Action<Action> post, Action refresh, Func<string>? selectionSignature = null)
    {
        _post = post ?? throw new ArgumentNullException(nameof(post));
        _refresh = refresh ?? throw new ArgumentNullException(nameof(refresh));
        _selectionSignature = selectionSignature;
    }

    /// <summary>Asks for a refresh after the current event; a request while one is already posted is absorbed.</summary>
    internal void Request()
    {
        if (_pending)
        {
            return;
        }

        _pending = true;
        try
        {
            _post(Run);
        }
        catch
        {
            _pending = false;
            throw;
        }
    }

    /// <summary>
    /// Forgets the applied signature. A direct refresh (Select All, Clear All, initial population) changes the selection past the
    /// gate, so the next coalesced pass must apply even if its signature matches an older one.
    /// </summary>
    internal void Invalidate()
    {
        _appliedSignature = null;
    }

    private void Run()
    {
        _pending = false;
        if (_selectionSignature is not null)
        {
            var signature = _selectionSignature();
            if (string.Equals(signature, _appliedSignature, StringComparison.Ordinal))
            {
                return;
            }

            _appliedSignature = signature;
        }

        _refresh();
    }

    /// <summary>The selection signature of a picker: the selected names, ordinal-sorted and joined.</summary>
    internal static string SignatureOf(IEnumerable<string> selectedNames)
    {
        return string.Join("\u001f", selectedNames.OrderBy(n => n, StringComparer.Ordinal));
    }
}
