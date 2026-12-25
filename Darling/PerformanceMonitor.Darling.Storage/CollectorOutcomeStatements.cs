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

    /// <summary>The successful runs of one collector in the window, or no row when none of them stored a row (#12963). A run logged without a count may have. $1 server_id,
    /// $2 collector_name, $3/$4 window (naive UTC).</summary>
    public const string RunsOfAWindowWithRowsSql = @"
SELECT count(*)
FROM collection_log
WHERE server_id = $1
AND   collector_name = $2
AND   status = 'SUCCESS'
AND   collection_time > $3
AND   collection_time <= $4
HAVING bool_or(COALESCE(rows_collected, 1) > 0)";

    /// <summary>The engine facts the not-collected gate asks (#12027): edition, kind, the Amazon RDS flags, the SQL Server and PostgreSQL majors, the stored role and the stored collector addresses (#12875). $1 server_id.</summary>
    public const string ServerEngineGateSql = $@"
SELECT s.sql_engine_edition, s.engine_kind, s.is_aws_rds, s.is_aws_rds_web_or_express, s.sql_major_version, s.postgres_major_version, s.is_in_recovery, {CollectorAddresses.Columns}
FROM servers AS s
LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id
WHERE s.server_id = $1";
}
