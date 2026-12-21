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

    /// <summary>The major that added <c>pg_stat_wal</c>; a server below it has no WAL view, so every <c>wal_*</c> column is NULL (#12416).</summary>
    public const int WalViewFirstMajor = 14;

    /// <summary>
    /// True when a stock server's registry major is below <see cref="WalViewFirstMajor"/> and the row carries no WAL values (#12451). The MCP reply and the
    /// Viewer's write stats rows decide the below-14 reason from this one rule, so a registry major that lags an upgrade never contradicts a figure the row holds.
    /// </summary>
    public static bool WalAbsentBelowView(int? postgresMajor, bool walCarried) =>
        postgresMajor > 0 && postgresMajor < WalViewFirstMajor && !walCarried;

    /// <summary>The clause that names the missing view and the server's major (#12451), which the web panel shows on its own.</summary>
    public static string WalBelowViewClause(int? postgresMajor) =>
        $"pg_stat_wal was added in PostgreSQL {WalViewFirstMajor} and this server runs {postgresMajor}";

    /// <summary>Why the <c>wal_*</c> figures are blank below <see cref="WalViewFirstMajor"/> (#12451): <see cref="WalBelowViewClause"/>, then what is still collected.</summary>
    public static string WalBelowViewReason(int? postgresMajor) =>
        WalBelowViewClause(postgresMajor)
        + ", so the cluster-wide WAL volume and timing are not available here, while the checkpoint and "
        + "background-writer counters beside these are collected.";
}
