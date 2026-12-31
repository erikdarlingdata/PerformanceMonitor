/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics.CodeAnalysis;
using System.Windows;
using System.Windows.Interop;

namespace PerformanceMonitor.Ui;

/// <summary>Whether a window can still own another or end with a result, asked by a handler after each await (#13503).</summary>
public static class WindowOpenState
{
    /// <summary>True when the window has no handle: it has closed, or was never shown. WPF throws when such a window is set as an
    /// <see cref="Window.Owner"/> or gets a <see cref="Window.DialogResult"/>. True for null too: <see cref="Window.GetWindow"/> answers null
    /// for a control whose tab was closed (#13614).</summary>
    public static bool IsGone([NotNullWhen(false)] this Window? window) => window is null || new WindowInteropHelper(window).Handle == IntPtr.Zero;
}
