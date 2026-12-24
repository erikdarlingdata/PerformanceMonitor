/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>The WAL position a lag or retained-WAL distance is measured from, on a primary and on a standby (#12642).</summary>
internal static class PgWalPosition
{
    /// <summary>
    /// <c>pg_current_wal_lsn()</c> raises during recovery. A standby sends its downstream what it has replayed, or what it
    /// has received by streaming when that is further, so the later of the two is never behind anything it has sent.
    /// <c>GREATEST</c> skips a NULL, and the receive position is NULL on a standby that restores only from an archive.
    /// Aurora refuses some of these functions, so <paramref name="standbyArm"/> is what an Aurora target is sent.
    /// </summary>
    internal static string Sql(bool isAurora, string standbyArm)
        => isAurora
            ? standbyArm
            : "CASE WHEN pg_catalog.pg_is_in_recovery() THEN GREATEST(pg_catalog.pg_last_wal_receive_lsn(), pg_catalog.pg_last_wal_replay_lsn()) ELSE pg_catalog.pg_current_wal_lsn() END";
}
