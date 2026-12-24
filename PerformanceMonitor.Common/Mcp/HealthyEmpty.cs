/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The answer of a read that found no stored row while its collector's newest run succeeded: its sentence, and the <c>window_state</c> of
/// the range when part of it was not watched (#12948), null for an all-clear or a read with no range. One clean run says nothing for a
/// range it was not in, and <see cref="McpHelpers.WatchedStatus"/> reads the state to change <c>empty</c> to <c>unavailable</c>.
/// </summary>
public sealed record HealthyEmpty(string Message, string? WindowState)
{
    /// <summary>The <c>empty</c> envelope, with the state under <c>hints</c>.</summary>
    public string Envelope() =>
        McpHelpers.Status("empty", Message, WindowState is null ? null : new { window_state = WindowState });
}
