/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using System.Windows.Interop;

namespace PerformanceMonitor.Ui;

/// <summary>Whether a window can still own another or end with a result, asked by a handler after each await (#13503).</summary>
public static class WindowOpenState
{
    /// <summary>True when the window has no handle: it has closed, or was never shown. WPF throws when such a window is set as an
    /// <see cref="Window.Owner"/> or gets a <see cref="Window.DialogResult"/>. False for null, which stands for no owner.</summary>
    public static bool IsGone(this Window? window) => window is not null && new WindowInteropHelper(window).Handle == IntPtr.Zero;
}
