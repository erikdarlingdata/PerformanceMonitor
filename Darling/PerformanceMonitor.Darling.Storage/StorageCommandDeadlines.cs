/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The explicit command deadline for the store readers that serve the MCP surface (#2874): the <c>DarlingPg*Reader</c> family,
/// <c>DarlingPgTrendReader</c> and <c>QueryStoreTrendRouting</c>. Without it those commands inherited Npgsql's undocumented 30 s
/// default, the defect class behind #2810, #2871 and #2796, where hitting the ceiling looks like a legitimate result.
///
/// <para>One constant for this family only: these sites share the budget of an interactive MCP tool call, with no enclosing
/// <c>CancelAfter</c> and no restart, so a stalled read holds a pooled connection and hangs the tool until the client gives up. The
/// other <c>.Storage</c> regimes bound themselves with their own constants (<c>PgMigrations.MigrationCommandTimeoutSeconds</c>,
/// <c>TimescaleSupport.SetupTimeoutSeconds</c> and <c>JobCatalogReadTimeoutSeconds</c>, the startup self-test's per-layer budget,
/// plan-dim maintenance), and a blanket value would flatten deliberate differences (#2871).</para>
/// </summary>
public static class StorageCommandDeadlines
{
    /// <summary>
    /// Bounded on both sides, from measurement.
    ///
    /// <para>ABOVE the worst case: every verified read of the family took 97 to 685 ms on both production stores (the worst being the
    /// unbounded <c>min(collection_time)</c> class on a 23 GB hypertable, answered by chunk exclusion). A deliberately harder
    /// superset (the same aggregate unfiltered, fleet-wide, over seven days) took 35.2 s. 30 s leaves 8x headroom over that and
    /// about 44x over anything observed.</para>
    ///
    /// <para>BELOW the point where a hung interactive read is worse than a failed one: with no enclosing budget the deadline is the
    /// only bound on a stalled read. 60 s is where a read that a 120 s <c>CancelAfter</c> would still rescue sat (#2871), so an
    /// unbudgeted interactive read must sit under it.</para>
    ///
    /// <para>Under the managed store's server-side ceiling on purpose (#4442). #4442 raised the <c>mcp</c>/<c>viewer</c> role ceiling
    /// to 60 s and the composed web/MCP read's client deadline (<see cref="!:McpCommandDeadlines.ReadSeconds"/>) above it. This family
    /// was not re-measured against a 60 s ceiling, and raising the deadline without data only widens the window a stalled read holds a
    /// pooled connection. A caller here sees this client's own timeout, not the store's <c>57014</c>.</para>
    /// </summary>
    public const int McpReadSeconds = 30;

    /// <summary>The client deadline of the composed web/MCP read path, 75 s: above the managed store's 60 s server-side ceiling on
    /// purpose, so the server's own 57014 is the cancel that fires. The derivation and its pins live with the service's
    /// <c>McpCommandDeadlines.ReadSeconds</c>, which now takes this value; it lives here so the composed-panel run, moved to Storage,
    /// bounds its reads with the same number in every host.</summary>
    public const int ComposedReadSeconds = 75;
}
