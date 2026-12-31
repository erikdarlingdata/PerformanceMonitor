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

/// <summary>#13742: explains a low-memory notification whose two stored indicators read normal. One text for both apps.</summary>
public static class MemoryPressureIndicatorNote
{
    public const string Text =
        "A low-memory notification with both indicators at 0 or 1 was raised for something the process and system indicators do not cover. Only those two are collected, so what was low is not known here.";

    /// <summary><see cref="Text"/> when a row is such a notification, else null.</summary>
    public static string? For(IEnumerable<(string? Notification, int? Process, int? System)> rows) =>
        rows.Any(r => r.Notification is not null && r.Notification.EndsWith("_LOW", StringComparison.Ordinal) && r.Process is null or < 2 && r.System is null or < 2)
            ? Text
            : null;
}
