/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// Text rules for the Server Time offset label ("(UTC-05:00)") that a card's Last Collect line carries. Lite's Overview card and the
/// Darling viewer's card both wrap that line, so both use this one copy (#9094, #3684).
/// </summary>
public static class ZoneLabelText
{
    /// <summary>
    /// A narrow Last Collect card wrapped the Server Time offset between "(UTC" and "-05:00)" (#9094). A word joiner
    /// (U+2060) between "UTC" and the sign removes that break point. For a card's display text only, not the time formatters.
    /// </summary>
    public static string KeepWhole(string text) =>
        text.Replace("UTC+", "UTC\u2060+", StringComparison.Ordinal).Replace("UTC-", "UTC\u2060-", StringComparison.Ordinal);
}
