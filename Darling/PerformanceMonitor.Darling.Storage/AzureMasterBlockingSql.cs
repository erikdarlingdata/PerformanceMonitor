/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The blocking of an Azure SQL Database server without a database name, without the databases monitored as their own servers (#13667).
/// The server summary, the Viewer's card and the Viewer's fleet total read it, so they count the same waits.
/// </summary>
public static class AzureMasterBlockingSql
{
    /// <summary>
    /// One row: report waits and their longest, the snapshot waits of the session scopes without a report and their longest, and the
    /// peak snapshot total after the Blocking Wait Time alert's gate (<see cref="DailySummarySql.BlockingSnapshotGateSql"/>).
    /// $1 server_id, $2 start, $3 end (both inclusive), $4 the separately monitored databases (text[], a NULL database still counts),
    /// $5 the <see cref="EventWindowFloor"/> for $2.
    /// </summary>
    public static readonly string ScopedBlockingSql = @"
WITH dmv_src AS (
    SELECT server_id, blocked_spid, blocking_spid, event_time, collection_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope
    FROM v_dmv_blocking_snapshots
    WHERE server_id = $1 AND collection_time >= $5" + NotSeparate + @"
),"
        + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "xe_waits",
            @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, " + SnapshotSessionScope.OfRow("") + @" AS session_scope
    FROM v_blocked_process_reports
    WHERE server_id = $1 AND event_time >= $2 AND event_time <= $3 AND collection_time >= $5" + NotSeparate, new[] { "session_scope" }) + ","
        + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.Postgres, "dmv_waits",
            @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, session_scope FROM dmv_src
    WHERE event_time >= $2 AND event_time <= $3", new[] { "session_scope" }) + ","
        + DailySummarySql.BlockingSnapshotGateSql("dmv_gated", "$2", "$3", true, "$1", "$5", "dmv_src") + @"
SELECT
    (SELECT COUNT(*) FROM xe_waits),
    (SELECT MAX(wait_time_ms) FROM xe_waits),
    (SELECT COUNT(*) FROM " + BlockingWaits.DmvWaitsWithoutXeSql("xe_waits", "dmv_waits", new[] { "session_scope" }) + @" AS u),
    (SELECT MAX(wait_time_ms) FROM " + BlockingWaits.DmvWaitsWithoutXeSql("xe_waits", "dmv_waits", new[] { "session_scope" }) + @" AS u),
    (SELECT CAST(ROUND(MAX(peak_snapshot_wait_ms)) AS bigint) FROM dmv_gated)";

    private const string NotSeparate =
        " AND (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x)))";
}
