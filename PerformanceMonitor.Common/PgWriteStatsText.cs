/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// Sentences about the PostgreSQL write stats that the Darling service and the Viewer both say (#12169), kept in the assembly both
/// already reference so the MCP reply and the Viewer panel cannot drift apart.
/// </summary>
public static class PgWriteStatsText
{
    /// <summary>
    /// What an Aurora target's checkpointer counters mean: Aurora storage does not checkpoint the way stock PostgreSQL does, so the view
    /// counts time, not write work. The <c>get_pg_write_stats</c> reply carries it as <c>checkpoint_note</c> (#12148) and the Viewer's write
    /// stats panel shows it in place of the max_wal_size sentence (#12169).
    /// </summary>
    public const string AuroraCheckpointNote =
        "On Aurora the checkpointer counters tick about once a minute whatever the load and carry no buffers, so no checkpoint figure in this reply "
        + "(the timed and requested counts, the requested share, the checkpoint buffers and the two checkpoint times) says anything about write pressure.";
}
