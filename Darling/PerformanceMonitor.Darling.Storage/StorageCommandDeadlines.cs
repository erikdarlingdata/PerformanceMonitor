/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The explicit command deadline for the MCP-facing store readers (#2874): the <c>DarlingPg*Reader</c> family,
/// <c>DarlingPgTrendReader</c> and <c>QueryStoreTrendRouting</c>. Npgsql's 30 s default would let a ceiling hit look like a
/// legitimate result (#2810, #2871, #2796).
/// <para>This family only: an interactive MCP call with no <c>CancelAfter</c>, so a stalled read holds a pooled connection.
/// Other storage regimes have their own constants, and one blanket value would flatten them (#2871).</para>
/// </summary>
public static class StorageCommandDeadlines
{
    /// <summary>
    /// Above the worst measured read of the family with wide headroom (#2874), and below the 60 s where a stalled read with no
    /// enclosing budget is worse than a failed one (#2871).
    /// <para>Under the managed store's 60 s <c>mcp</c>/<c>viewer</c> role ceiling on purpose (#4442): the family was not
    /// re-measured against it, so a caller sees this client's timeout, not the store's <c>57014</c>.</para>
    /// </summary>
    public const int McpReadSeconds = 30;

    /// <summary>The client deadline of the composed web/MCP read path, 75 s: above the managed store's 60 s server-side ceiling on
    /// purpose, so the server's own 57014 is the cancel that fires. The derivation and its pins live with the service's
    /// <c>McpCommandDeadlines.ReadSeconds</c>, which now takes this value; it lives here so the composed-panel run, moved to Storage,
    /// bounds its reads with the same number in every host.</summary>
    public const int ComposedReadSeconds = 75;
}
