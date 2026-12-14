/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #10088: the box a failed toast snooze shows. The toast has already closed and the status line is replaced at the next refresh, so
/// the user needs a notice they close themselves, as Lite's <c>PendingRestoreNotice.SaveFailed</c> gives.
/// </summary>
internal static class AlertActionNotice
{
    internal static void SnoozeFailed(Window? owner, string message) => Show(owner, message, "Snooze not saved");

    /// <summary>Where the notice goes. A test swaps it, since a MessageBox blocks the thread that opens it.</summary>
    internal static Action<Window?, string, string> Show { get; set; } = (owner, message, title) =>
    {
        if (owner != null) MessageBox.Show(owner, message, title, MessageBoxButton.OK, MessageBoxImage.Warning);
        else MessageBox.Show(message, title, MessageBoxButton.OK, MessageBoxImage.Warning);
    };
}
