using System;
using System.Collections.Generic;
using System.Linq;
using System.Numerics;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

public partial class DuckDbFactCollector
{
    /// <summary>
    /// Collects total database data size from file_io_stats.
    /// Sums the latest size_mb across the database files seen within <see cref="AnalysisContext.LatestValueLookbackFor">its collector's lookback</see>
    /// of the window's end (#3896) — a file not seen in that span belongs to a database that no longer exists.
    /// A file counts at its size in the newest of three snapshots of the lookback that holds it: the newest, the one
    /// just before it, and the oldest (#9049). Two differences from a read of every row in the lookback are accepted,
    /// the same two as Darling's: a file seen only in snapshots strictly between the oldest and the one just before
    /// the newest is not counted, and a dropped file last seen between those two counts at the oldest snapshot's
    /// size, not at its last one. The total has no scoring weight, and #3896 treats such a file as not a database anyway.
    /// </summary>
    private async Task CollectDatabaseSizeFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the file_io_stats archive holds nothing at or after the lookback start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync("file_io_stats", "collection_time", context.LatestValueStartFor(FileIoStatsCollector.Instance.Name), context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            /* #3896: $2 is the LOOKBACK start (AnalysisContext.LatestValueStartFor), not the window start.
               Unbounded, the window function read every archived parquet file this server has — nothing
               could prune a row group on collection_time — and a dropped database's files stayed in the
               sum until the archive aged them out. */
            /* #9049: the newest row per file among three snapshots of the lookback (the newest, the one just before
               it, and the oldest), the same statement as Darling's PgFactCollector.DatabaseSizeSql, so both editions
               give one answer for the same rows. A file takes its row from the newest of the three that holds it. */
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
WITH newest AS (
    SELECT collection_time
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   size_mb > 0
    ORDER BY collection_time DESC
    LIMIT 1
),
prev AS (
    SELECT collection_time
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collection_time < (SELECT collection_time FROM newest)
    AND   size_mb > 0
    ORDER BY collection_time DESC
    LIMIT 1
),
oldest AS (
    SELECT collection_time
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collection_time < (SELECT collection_time FROM newest)
    AND   size_mb > 0
    ORDER BY collection_time ASC
    LIMIT 1
),
latest AS (
    SELECT database_name, file_name, size_mb,
           ROW_NUMBER() OVER (PARTITION BY database_name, file_name ORDER BY collection_time DESC) AS rn
    FROM v_file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collection_time IN ((SELECT collection_time FROM newest), (SELECT collection_time FROM prev), (SELECT collection_time FROM oldest))
    AND   size_mb > 0
)
SELECT SUM(size_mb) AS total_size_mb
FROM latest
WHERE rn = 1";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.LatestValueStartFor(FileIoStatsCollector.Instance.Name) });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var totalSize = reader.IsDBNull(0) ? 0.0 : Convert.ToDouble(reader.GetValue(0));
            if (totalSize > 0)
                facts.Add(new Fact { Source = "config", Key = "DATABASE_TOTAL_SIZE_MB", Value = totalSize, ServerId = context.ServerId });
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Collects I/O latency from file_io_stats delta columns.
    /// Computes average read and write latency across all database files.
    /// </summary>
    private async Task CollectIoLatencyFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the file_io_stats archive holds nothing at or after the window start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync("file_io_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT
    SUM(delta_stall_read_ms) AS total_stall_read_ms,
    SUM(delta_reads) AS total_reads,
    SUM(delta_stall_write_ms) FILTER (WHERE file_type = 'LOG' OR lower(database_name) = 'tempdb') AS total_stall_write_ms,
    SUM(delta_writes) FILTER (WHERE file_type = 'LOG' OR lower(database_name) = 'tempdb') AS total_writes,
    SUM(delta_stall_write_ms) FILTER (WHERE NOT (file_type = 'LOG' OR lower(database_name) = 'tempdb')) AS data_file_stall_write_ms,
    SUM(delta_writes) FILTER (WHERE NOT (file_type = 'LOG' OR lower(database_name) = 'tempdb')) AS data_file_writes
FROM v_file_io_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   (delta_reads > 0 OR delta_writes > 0)";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var totalStallReadMs = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            var totalReads = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var totalStallWriteMs = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var totalWrites = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
            var dataFileStallWriteMs = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
            var dataFileWrites = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));

            /* #7417: a read average over a handful of I/Os is not a storage problem. The count is SUM(delta_reads) over
               this query's own window, the rows the average was computed from (IoVolumeFloor). */
            if (IoVolumeFloor.ReadsClearFloor(totalReads))
            {
                var avgReadLatency = (double)totalStallReadMs / totalReads;
                facts.Add(new Fact
                {
                    Source = "io",
                    Key = "IO_READ_LATENCY_MS",
                    Value = avgReadLatency,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["avg_read_latency_ms"] = avgReadLatency,
                        ["total_stall_read_ms"] = totalStallReadMs,
                        ["total_reads"] = totalReads
                    }
                });
            }

            /* #7417: totalWrites is the log and tempdb writes the scored latency covers, so user data file writes cannot lend volume. */
            if (IoVolumeFloor.WritesClearFloor(totalWrites))
            {
                /* #6959: the scored value is the log files and tempdb data files only (a session waits on a log flush
                   and on a tempdb spill write). User data files are checkpoint and lazy-writer targets that no session
                   waits on, so their write latency rides along as unscored metadata, and FactAdvice.ComposeIoLatency shows it as its
                   own sentence on the card. */
                var avgWriteLatency = (double)totalStallWriteMs / totalWrites;
                var writeMetadata = new Dictionary<string, double>
                {
                    ["avg_write_latency_ms"] = avgWriteLatency,
                    ["total_stall_write_ms"] = totalStallWriteMs,
                    ["total_writes"] = totalWrites
                };
                if (dataFileWrites > 0)
                {
                    writeMetadata["data_file_write_latency_ms"] = (double)dataFileStallWriteMs / dataFileWrites;
                    writeMetadata["data_file_writes"] = dataFileWrites;
                }
                facts.Add(new Fact
                {
                    Source = "io",
                    Key = "IO_WRITE_LATENCY_MS",
                    Value = avgWriteLatency,
                    ServerId = context.ServerId,
                    Metadata = writeMetadata
                });
            }
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Collects TempDB usage facts: max usage, version store size, and unallocated space.
    /// Value is max total_reserved_mb over the period.
    /// </summary>
    private async Task CollectTempDbFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the tempdb_stats archive holds nothing at or after the window start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync("tempdb_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT
    MAX(total_reserved_mb) AS max_total_reserved_mb,
    MAX(user_object_reserved_mb) AS max_user_object_mb,
    MAX(internal_object_reserved_mb) AS max_internal_object_mb,
    MAX(version_store_reserved_mb) AS max_version_store_mb,
    MIN(unallocated_mb) AS min_unallocated_mb,
    AVG(total_reserved_mb) AS avg_total_reserved_mb,
    /* #2515: the growth ceiling, and MIN is the right aggregate for it twice over. -1 (at least one
       unlimited data file) sorts below every real cap, so MIN finds the unlimited case anywhere in the
       window; and where the cap was raised mid-window MIN keeps the more conservative of the two. NULL
       rows — collected before the v56 migration — are skipped rather than dragging the answer down. */
    MIN(max_size_mb) AS min_max_size_mb,
    /* #10352: tempdb log usage, gated strictly by the #9247 predicate so small active-VLF logs
       with log_reuse_wait_desc = 'NOTHING' and no captured holder do not create noise.
       log_used_mb and log_total_mb come from the peak-percent gated row (newest on tie) so an
       autogrow later in the window cannot pair a lower-percent larger size with an earlier peak %. */
    MAX(CASE WHEN log_used_percent IS NOT NULL
              AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                   OR holder_session_id IS NOT NULL
                   OR holder_begin_time IS NOT NULL
                   OR holder_log_bytes_used IS NOT NULL)
             THEN log_used_percent END) AS max_log_used_percent,
    arg_max_null(log_used_mb, (log_used_percent, collection_time))
        FILTER (WHERE log_used_percent IS NOT NULL
                  AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                       OR holder_session_id IS NOT NULL
                       OR holder_begin_time IS NOT NULL
                       OR holder_log_bytes_used IS NOT NULL)) AS max_log_used_mb,
    arg_max_null(log_total_mb, (log_used_percent, collection_time))
        FILTER (WHERE log_used_percent IS NOT NULL
                  AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                       OR holder_session_id IS NOT NULL
                       OR holder_begin_time IS NOT NULL
                       OR holder_log_bytes_used IS NOT NULL)) AS max_log_total_mb,
    CAST(COUNT(CASE WHEN log_used_percent IS NOT NULL
                     AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                          OR holder_session_id IS NOT NULL
                          OR holder_begin_time IS NOT NULL
                          OR holder_log_bytes_used IS NOT NULL)
                    THEN 1 END) AS BIGINT) AS held_log_samples,
    CAST(COUNT(CASE WHEN holder_session_id IS NOT NULL
                      OR holder_begin_time IS NOT NULL
                      OR holder_log_bytes_used IS NOT NULL
                    THEN 1 END) AS BIGINT) AS holder_samples,
    CAST(COUNT(CASE WHEN log_used_percent IS NOT NULL
                     AND log_reuse_wait_desc IS NOT NULL
                     AND UPPER(TRIM(log_reuse_wait_desc)) NOT IN ('', 'NOTHING')
                    THEN 1 END) AS BIGINT) AS known_held_samples
FROM v_tempdb_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var maxReserved = reader.IsDBNull(0) ? 0.0 : Convert.ToDouble(reader.GetValue(0));
            var maxUserObj = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
            var maxInternalObj = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2));
            var maxVersionStore = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
            var minUnallocated = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4));
            var avgReserved = reader.IsDBNull(5) ? 0.0 : Convert.ToDouble(reader.GetValue(5));
            var maxSizeMb = reader.IsDBNull(6) ? 0.0 : Convert.ToDouble(reader.GetValue(6));
            var maxLogUsedPercent = reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7));
            var maxLogUsedMb = reader.IsDBNull(8) ? 0.0 : Convert.ToDouble(reader.GetValue(8));
            var maxLogTotalMb = reader.IsDBNull(9) ? 0.0 : Convert.ToDouble(reader.GetValue(9));
            var heldLogSamples = reader.IsDBNull(10) ? 0L : Convert.ToInt64(reader.GetValue(10));
            var holderSamples = reader.IsDBNull(11) ? 0L : Convert.ToInt64(reader.GetValue(11));
            var knownHeldSamples = reader.IsDBNull(12) ? 0L : Convert.ToInt64(reader.GetValue(12));

            if (maxReserved > 0)
            {
                /* #2515: against the CEILING where tempdb has one, against the current allocation where it does
                   not (-1 unlimited, or 0 for a window collected before the ceiling was captured). reserved +
                   unallocated is the files AS ALLOCATED, so on its own this fraction measures distance to the
                   next autogrow — which reads as 96% full on an Azure SQL Database target holding one temp
                   table. TempDbSpaceInfo.CapacityMb is the alert's twin of this, and the two must agree or
                   analyze_server and the pager describe the same server differently. */
                var allocatedMb = maxReserved + minUnallocated;
                var totalSpace = maxSizeMb > 0 ? Math.Max(maxSizeMb, allocatedMb) : allocatedMb;
                var usageFraction = totalSpace > 0 ? maxReserved / totalSpace : 0;

                facts.Add(new Fact
                {
                    Source = "tempdb",
                    Key = "TEMPDB_USAGE",
                    Value = usageFraction,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["max_reserved_mb"] = maxReserved,
                        ["avg_reserved_mb"] = avgReserved,
                        ["max_user_object_mb"] = maxUserObj,
                        ["max_internal_object_mb"] = maxInternalObj,
                        ["max_version_store_mb"] = maxVersionStore,
                        ["min_unallocated_mb"] = minUnallocated,
                        /* Added, never redefined — the existing keys are a consumer surface (FactAdvice reads
                           them by name). -1 unlimited, 0 not measured, positive = the ROWS ceiling in MB. */
                        ["max_size_mb"] = maxSizeMb,
                        ["usage_fraction"] = usageFraction
                    }
                });
            }

            if (heldLogSamples > 0 && maxLogUsedPercent > 0)
            {
                var logUsageFraction = maxLogUsedPercent / 100.0;
                facts.Add(new Fact
                {
                    Source = "tempdb",
                    Key = "TEMPDB_LOG_USAGE",
                    Value = logUsageFraction,
                    ServerId = context.ServerId,
                    Metadata = new Dictionary<string, double>
                    {
                        ["max_log_used_percent"] = maxLogUsedPercent,
                        ["max_log_used_mb"] = maxLogUsedMb,
                        ["max_log_total_mb"] = maxLogTotalMb,
                        ["held_log_samples"] = heldLogSamples,
                        ["holder_samples"] = holderSamples,
                        ["known_held_samples"] = knownHeldSamples
                    }
                });
            }
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Collects the percent-autogrowth-on-large-files config fact (WS3): data/log files set
    /// to grow in PERCENTAGE steps that are also large (>= 10 GB), where a single growth is a
    /// huge, stalling allocation. Reads the latest snapshot per file from database_size_stats
    /// within <see cref="AnalysisContext.LatestValueLookbackFor">its collector's lookback</see> of the window's end (#3896),
    /// excludes system databases, and emits ONE aggregate FILE_AUTOGROWTH_PERCENT fact carrying
    /// the offending-file/database counts (the per-file detail + copy-paste fix is attached
    /// later by the drill-down collector).
    /// </summary>
    private async Task CollectFileAutogrowthFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the database_size_stats archive holds nothing at or after the lookback start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync("database_size_stats", "collection_time", context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name), context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            /* #3896: bounded to the lookback like the database-size read (it had no time bound at all, so a
               dropped database's file counted for the whole database_size_stats retention), and on the same
               bounds as the drill-down that lists these files (DrillDownCollector.CollectAutogrowthPercentFiles). */
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
WITH latest AS (
    SELECT database_name, file_id, total_size_mb, is_percent_growth,
           ROW_NUMBER() OVER (PARTITION BY database_name, file_id ORDER BY collection_time DESC) AS rn
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
)
SELECT
    COUNT(*) AS file_count,
    COUNT(DISTINCT database_name) AS database_count
FROM latest
WHERE rn = 1
AND   is_percent_growth = true
AND   total_size_mb >= 10240
AND   database_name NOT IN ('master', 'msdb', 'model', 'tempdb')
/*SEC*/";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name) });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            /* #5558: the file growth setting replicates from the primary; a secondary copy is the primary's to report. */
            cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "FILE_AUTOGROWTH_PERCENT", "database_name", 4);
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var fileCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            if (fileCount == 0) return;

            var databaseCount = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));

            facts.Add(new Fact
            {
                Source = "config",
                Key = "FILE_AUTOGROWTH_PERCENT",
                Value = fileCount,
                ServerId = context.ServerId,
                Metadata = new Dictionary<string, double>
                {
                    ["file_count"] = fileCount,
                    ["database_count"] = databaseCount
                }
            });
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// #8883: the TEMPDB_FILE_SETUP fact, built from tempdb's files in the newest database_size_stats collection and the newest
    /// visible online scheduler count. One fact whose value is the number of file-setup checks the server fails; none when it fails
    /// none, and none for a server with no tempdb rows (an Azure SQL Database). Advisory: it adds no alert. The checks are
    /// <see cref="TempDbFileSetup"/>, shared with Darling.
    /// </summary>
    private async Task CollectTempDbFileSetupFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var files = await TempDbFileSetupReader.ReadFilesAsync(_duckDb, context);
            if (files.Count == 0) return;

            var schedulers = await TempDbFileSetupReader.ReadSchedulerCountAsync(_duckDb, context);
            var fact = TempDbFileSetup.BuildFact(context, files, schedulers);
            if (fact is not null)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other facts, and WHY is reported (#2826). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// Collects disk space facts from database_size_stats: volume free space, file sizes. Each volume's
    /// latest sample within <see cref="AnalysisContext.LatestValueLookbackFor">its collector's lookback</see> of the window's end (#3896).
    /// </summary>
    private async Task CollectDiskSpaceFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            /* #7256: Reads the hot table alone when the database_size_stats archive holds nothing at or after the lookback start. The plan is taken before the read lock. */
            var plan = await _duckDb.PlanArchiveReadAsync("database_size_stats", "collection_time", context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name), context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            /* #3896: $2 is the lookback start (AnalysisContext.LatestValueStartFor). */
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"
WITH latest AS (
    SELECT volume_mount_point, volume_total_mb, volume_free_mb, collection_time, named,
           ROW_NUMBER() OVER (PARTITION BY volume_mount_point ORDER BY collection_time DESC) AS rn
    FROM (
        /* #7704: the volume key (VolumeKey) names a volume with no stored name by its files' directory. */
        SELECT volume_mount_point IS NOT NULL AS named, {VolumeKey.Sql} AS volume_mount_point, volume_total_mb, volume_free_mb, collection_time
        FROM v_database_size_stats
        WHERE server_id = $1
        AND   collection_time >= $2
        AND   collection_time <= $3
        AND   volume_total_mb > 0
    ) AS keyed
    WHERE volume_mount_point IS NOT NULL
),
tightest AS (
    /* #7179: the free MB the card quotes is the scoring volume's (the lowest percent free), not the
       volume with the fewest MB. Ties on percent break on the mount point. */
    SELECT volume_mount_point, volume_free_mb
    FROM latest WHERE rn = 1
    ORDER BY volume_free_mb * 1.0 / volume_total_mb, volume_mount_point
    LIMIT 1
),
disks AS (
    /* #7704: a volume with a stored name counts as itself. The directory keys (a volume with no stored name) of one
       collection that report the same total and free figures are one disk (data and log directories on one disk), so the
       sum and the count take each such pair once. Two different disks with identical figures at one collection are counted
       once too, which is accepted: the figures are the same either way and the card only quotes the sum. */
    SELECT volume_mount_point, volume_total_mb, volume_free_mb, named,
           ROW_NUMBER() OVER (PARTITION BY named, collection_time, volume_total_mb, volume_free_mb ORDER BY volume_mount_point) AS disk_rn
    FROM latest WHERE rn = 1
)
SELECT
    MIN(volume_free_mb * 1.0 / volume_total_mb) AS min_free_pct,
    (SELECT volume_free_mb FROM tightest) AS min_free_mb,
    COUNT(DISTINCT volume_mount_point) AS volume_count,
    SUM(volume_total_mb) AS total_volume_mb,
    SUM(volume_free_mb) AS total_free_mb,
    (SELECT volume_mount_point FROM tightest) AS tightest_mount_point
FROM disks WHERE named OR disk_rn = 1";

            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name) });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            cmd.CommandText = plan.Apply(cmd.CommandText);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var minFreePct = reader.IsDBNull(0) ? 1.0 : Convert.ToDouble(reader.GetValue(0));
            var minFreeMb = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
            var volumeCount = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var totalVolumeMb = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
            var totalFreeMb = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4));
            var tightestMount = reader.IsDBNull(5) ? null : reader.GetString(5);

            if (volumeCount == 0) return;

            facts.Add(new Fact
            {
                Source = "disk",
                Key = "DISK_SPACE",
                Value = minFreePct,
                ServerId = context.ServerId,
                ObjectName = string.IsNullOrWhiteSpace(tightestMount) ? null : tightestMount,
                Metadata = new Dictionary<string, double>
                {
                    ["min_free_pct"] = minFreePct,
                    ["min_free_mb"] = minFreeMb,
                    ["volume_count"] = volumeCount,
                    ["total_volume_mb"] = totalVolumeMb,
                    ["total_free_mb"] = totalFreeMb
                }
            });
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }
}
