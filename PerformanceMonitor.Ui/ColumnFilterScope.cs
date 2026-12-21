/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The server a grid's column filters belong to, for keeping them across a restart (#5565). An inherited attached property:
/// set it once on a server tab's root and every named grid below it reads it. A grid with no scope above it, or no Name,
/// keeps its filters for the session only.
/// </summary>
public static class ColumnFilterScope
{
    public static readonly DependencyProperty ServerProperty = DependencyProperty.RegisterAttached(
        "Server",
        typeof(string),
        typeof(ColumnFilterScope),
        new FrameworkPropertyMetadata(null, FrameworkPropertyMetadataOptions.Inherits));

    /// <summary>
    /// The one fixed scope of the cross-server lists (Alert History and Job History, in Lite and in the Viewer), which show every
    /// server's rows. It starts with a control character, which no server id or name can, so it never meets a real server's entry.
    /// The drill-down windows (three name their grid "HistoryDataGrid") get no scope and keep their filters for the session only.
    /// </summary>
    public const string AllServers = "\u0001all-servers";

    public static string? GetServer(DependencyObject element) => (string?)element.GetValue(ServerProperty);

    public static void SetServer(DependencyObject element, string? value) => element.SetValue(ServerProperty, value);
}
