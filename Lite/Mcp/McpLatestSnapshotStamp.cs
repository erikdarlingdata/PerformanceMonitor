/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// The one arithmetic every stamped latest-snapshot read shares (#3541 A10) — Lite's twin of Darling's
/// <c>LatestSnapshotStamp</c>; the two must stay in step so <c>age_seconds</c> means the same thing on both SKUs.
/// </summary>
internal static class McpLatestSnapshotStamp
{
    /// <summary>
    /// Whole seconds from a snapshot's stamp to the window's end. The anchor is the caller's, never the service clock
    /// (<c>AsOfWindowAnchorTests</c>). Clamped at zero so a sub-second precision difference between the store stamp and the
    /// anchor cannot publish "-0".
    /// </summary>
    public static long AgeSeconds(DateTime capturedAt, DateTime windowEnd) =>
        Math.Max(0L, (long)Math.Round((windowEnd - capturedAt).TotalSeconds));
}
