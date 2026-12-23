/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #6861. The read statement for a collector's latest run, one definition for the service and the viewer. The service's get_* tools read it for
/// their <c>precondition</c> answer (<c>DarlingRuntimePrecondition.LatestCollectorOutcomeSql</c> aliases it, and its remarks hold the ordering
/// rationale) and the viewer reads it for the note an empty tab shows. Two pinned copies fail only after both have drifted.
/// </summary>
public static class CollectorOutcomeStatements
{
    /// <summary>
    /// The latest run of one collector for one server: its status, the runner's stored explanation and when it ran. Ordered by
    /// <c>collection_time DESC</c> first so <c>idx_collection_log_watermark (server_id, collector_name, collection_time DESC)</c> serves the walk,
    /// with <c>log_id DESC</c> only as the tiebreak. $1 server_id, $2 collector.
    /// </summary>
    public const string LatestCollectorOutcomeSql = @"
SELECT status, error_message, collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
ORDER BY collection_time DESC, log_id DESC
LIMIT 1";

    /// <summary>
    /// #12137, #12277: the newest clean run of one collector for one server inside a window, one definition for the service and the viewer (the index candidates read both). A clean run is
    /// <c>SUCCESS</c> with no note. Bounded by the window on both sides, so an <c>as_of</c> replay is not answered by a run after it. $1 server_id, $2 collector, $3 window start, $4 window end.
    /// </summary>
    public const string CleanRunInWindowSql = @"
SELECT collection_time
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   status = 'SUCCESS'
AND   (error_message IS NULL OR error_message = '')
AND   collection_time > $3
AND   collection_time <= $4
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>Whether a successful run of one collector in the window stored rows (#12963); a run logged without a count may have. $1 server_id,
    /// $2 collector_name, $3/$4 window (naive UTC).</summary>
    public const string RowsStoredInWindowSql = @"
SELECT EXISTS
(
    SELECT 1
    FROM collection_log
    WHERE server_id = $1
    AND   collector_name = $2
    AND   status = 'SUCCESS'
    AND   collection_time > $3
    AND   collection_time <= $4
    AND   COALESCE(rows_collected, 1) > 0
)";

    /// <summary>The engine facts the not-collected gate asks (#12027): edition, kind, the Amazon RDS flags, the SQL Server and PostgreSQL majors and the stored role. $1 server_id.</summary>
    public const string ServerEngineGateSql = @"
SELECT sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version, is_in_recovery
FROM servers
WHERE server_id = $1";
}
