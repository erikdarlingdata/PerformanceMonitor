/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /* #3896: $2 is the LOOKBACK start (AnalysisContext.LatestValueStartFor), not the window start. Without it
       the oldest snapshot is the oldest one the server has retained, and a dropped database's files
       stay in the sum until retention ages them out. */
    /* #9049: the newest row per file among three snapshots of the lookback: the newest, the one just before it, and
       the oldest. A file takes its row from the newest of the three that holds it. No index leads with the file key,
       so the newest row per file over the whole lookback is a sort of every row in it: 6.4 million rows and 230,000
       blocks for a server with 4,471 files sampled each minute, 2.6 seconds with four parallel workers and 6.5
       without. The three times are scalar subqueries in an IN list, which is an index condition on
       (server_id, collection_time) in an uncompressed chunk and a filter on the batch ranges of a compressed one, so
       the read is 527 blocks and 13 ms at that size. Lite's DuckDbFactCollector carries the same statement. */
    public const string DatabaseSizeSql = @"
WITH newest AS (
    SELECT collection_time
    FROM file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   size_mb > 0
    ORDER BY collection_time DESC
    LIMIT 1
),
prev AS (
    SELECT collection_time
    FROM file_io_stats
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
    FROM file_io_stats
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
    FROM file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collection_time IN ((SELECT collection_time FROM newest), (SELECT collection_time FROM prev), (SELECT collection_time FROM oldest))
    AND   size_mb > 0
)
SELECT SUM(size_mb) AS total_size_mb
FROM latest
WHERE rn = 1";

    /* #5516: the cheap path for the sum DatabaseSizeSql computes. This reads only the newest snapshot
       (the (server_id, collection_time) index serves MAX backward, then the rows by equality) and sums its
       files.

       DatabaseSizeSql also answers with a file's OLDER row when the newest snapshot lacks that file (a database
       dropped or taken offline inside the lookback, or a per-database read that failed in the newest Azure SQL
       Database sweep). No index leads with the file key, so no cheap read can find such a file's last row; this
       read probes instead. It lists the files of the snapshot just before the newest and of the oldest one in the
       lookback, and reports whether either has a file the newest snapshot lacks. The caller then runs
       DatabaseSizeSql, which takes that file's row from the same two snapshots. A file that appears and vanishes
       strictly between those two snapshots, and is in neither of them, is in no answer; a read of every row in the
       lookback carries it for up to 24 hours as a ghost, and #3896 exists to age ghosts out. Columns: total_size_mb
       (NULL with no qualifying row), dropped_out (true when DatabaseSizeSql must decide). */
    /* #8570: EXCEPT, not NOT EXISTS over cur. The planner took the correlated form as a nested loop anti join of the
       probed snapshots' files against the CTE's rows, one comparison per pair: 16 million of them, 2.1 seconds, on a
       store holding 4,000 files for the server (a busy primary with 2,000 databases), growing with the square of
       the file count. EXCEPT hashes the newest snapshot's keys once. The answer is the same for every file the
       collector writes (both columns are always set). The one difference is a file with a NULL name: NOT EXISTS
       never matched it, so it forced DatabaseSizeSql, while EXCEPT matches it with the newest snapshot's row of the
       same NULL name and leaves the sum to this read. */
    /* #8980, #9049: every file_io_stats reference here and in DatabaseSizeSql carries both ends of the lookback,
       the ones whose snapshot time comes from a scalar subquery included. The planner excludes no chunk on a value
       it does not have yet, so a reference without them plans every file_io_stats chunk the server has (121
       six-hour chunks over 30 days: 96 ms of planning, against 3), and its cost grows with the table's retention,
       not the lookback. Every snapshot time lies inside the lookback, so the bounds change no answer. */
    /* #9049: the arm matches the two edge times with an IN list of scalar subqueries, not a join to a CTE of them.
       A join leaves the planner a choice between a nested loop into the index and a hash join over every row of the
       lookback, and only the hash join when a chunk of the lookback is compressed (a window that ends in the past)
       or the plan is generic: 0.96 seconds and 85,000 blocks for 6.4 million rows, against 8 ms and 402 blocks. The
       IN list is an index condition in an uncompressed chunk and a filter on the batch ranges of a compressed one,
       under either plan. A snapshot time that does not exist is NULL and matches no row. */
    public const string DatabaseSizeNewestSql = @"
WITH newest AS (
    SELECT collection_time
    FROM file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   size_mb > 0
    ORDER BY collection_time DESC
    LIMIT 1
),
cur AS (
    SELECT DISTINCT ON (database_name, file_name) database_name, file_name, size_mb
    FROM file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collection_time = (SELECT collection_time FROM newest)
    AND   size_mb > 0
    ORDER BY database_name, file_name
),
prev AS (
    SELECT collection_time
    FROM file_io_stats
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
    FROM file_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   collection_time < (SELECT collection_time FROM newest)
    AND   size_mb > 0
    ORDER BY collection_time ASC
    LIMIT 1
)
SELECT
    (SELECT SUM(size_mb) FROM cur) AS total_size_mb,
    EXISTS (
        SELECT f.database_name, f.file_name
        FROM file_io_stats AS f
        WHERE f.server_id = $1
        AND   f.collection_time >= $2
        AND   f.collection_time <= $3
        AND   f.collection_time IN ((SELECT collection_time FROM prev), (SELECT collection_time FROM oldest))
        AND   f.size_mb > 0
        EXCEPT
        SELECT c.database_name, c.file_name
        FROM cur AS c
    ) AS dropped_out";

    /// <summary>
    /// Collects total database data size from file_io_stats.
    /// Sums the latest size_mb across the database files seen within <see cref="AnalysisContext.LatestValueLookbackFor">its collector's lookback</see>
    /// of the window's end (#3896) — a file not seen in that span belongs to a database that no longer exists.
    /// The sum comes from the newest snapshot alone (#5516); when a file in the probed older snapshots is
    /// missing from it, <see cref="DatabaseSizeSql"/> decides, and takes that file's size from the probed snapshot
    /// that holds it: the one just before the newest, else the oldest in the lookback (#9049). Two differences from
    /// a read of every row in the lookback are accepted. A file seen only in snapshots strictly between the two
    /// probed ones is not carried as a ghost, where such a read carries it for up to 24 hours; that answer can also
    /// reappear when the lookback's oldest snapshot later falls inside the file's life. And a dropped file whose
    /// last sighting falls between the oldest snapshot and the one just before the newest counts at the oldest
    /// snapshot's size, not at its last one. The total has no scoring weight, and #3896 treats such a ghost as not a
    /// database anyway.
    /// </summary>
    private async Task CollectDatabaseSizeFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            double? totalSize = null;
            var droppedOut = true;
            using (var cmd = new NpgsqlCommand(DatabaseSizeNewestSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
            {
                cmd.Parameters.AddWithValue(context.ServerId);
                cmd.Parameters.AddWithValue(AsNaive(context.LatestValueStartFor(FileIoStatsCollector.Instance.Name)));
                cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                if (await reader.ReadAsync(context.CancellationToken))
                {
                    totalSize = reader.IsDBNull(0) ? null : Convert.ToDouble(reader.GetValue(0));
                    droppedOut = reader.GetBoolean(1);
                }
            }

            /* Nothing qualifying at all is DatabaseSizeSql's empty answer too, so only a dropped-out file
               needs the full read. */
            if (droppedOut)
            {
                using var full = new NpgsqlCommand(DatabaseSizeSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
                full.Parameters.AddWithValue(context.ServerId);
                full.Parameters.AddWithValue(AsNaive(context.LatestValueStartFor(FileIoStatsCollector.Instance.Name)));
                full.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

                using var fullReader = await full.ExecuteReaderAsync(context.CancellationToken);
                totalSize = null;
                if (await fullReader.ReadAsync(context.CancellationToken))
                    totalSize = fullReader.IsDBNull(0) ? null : Convert.ToDouble(fullReader.GetValue(0));
            }

            if (totalSize is > 0)
                facts.Add(new Fact { Source = "config", Key = "DATABASE_TOTAL_SIZE_MB", Value = totalSize.Value, ServerId = context.ServerId });
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    public const string IoLatencySql = @"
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

    /// <summary>
    /// Collects I/O latency from file_io_stats delta columns.
    /// Computes average read and write latency across all database files.
    /// </summary>
    private async Task CollectIoLatencyFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(IoLatencySql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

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
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    public const string TempDbSql = @"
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
       rows — collected before the V81 rung — are skipped rather than dragging the answer down. */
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
    (ARRAY_AGG(log_used_mb ORDER BY log_used_percent DESC, collection_time DESC)
     FILTER (WHERE log_used_percent IS NOT NULL
               AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                    OR holder_session_id IS NOT NULL
                    OR holder_begin_time IS NOT NULL
                    OR holder_log_bytes_used IS NOT NULL)))[1] AS max_log_used_mb,
    (ARRAY_AGG(log_total_mb ORDER BY log_used_percent DESC, collection_time DESC)
     FILTER (WHERE log_used_percent IS NOT NULL
               AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                    OR holder_session_id IS NOT NULL
                    OR holder_begin_time IS NOT NULL
                    OR holder_log_bytes_used IS NOT NULL)))[1] AS max_log_total_mb,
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

    /// <summary>
    /// Collects TempDB usage facts: max usage, version store size, unallocated space, and
    /// #9247-gated tempdb transaction log usage (#10352).
    /// </summary>
    private async Task CollectTempDbFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(TempDbSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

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
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /* #3896: bounded to the lookback like DatabaseSizeSql (it had no time bound at all, so a dropped
       database's file counted for the whole 90-day database_size_stats retention), and on the same bounds
       as the drill-down that lists these files (PgDrillDownCollector.AutogrowthPercentFilesSql). */
    public const string FileAutogrowthSql = @"
WITH latest AS (
    SELECT database_name, file_id, total_size_mb, is_percent_growth,
           ROW_NUMBER() OVER (PARTITION BY database_name, file_id ORDER BY collection_time DESC) AS rn
    FROM database_size_stats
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
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(FileAutogrowthSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name)));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            /* #5558: the file growth setting replicates from the primary; a secondary copy is the primary's to report. */
            PgSecondaryReplicaScope.Apply(cmd, context, "FILE_AUTOGROWTH_PERCENT", "database_name");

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
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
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
    /// <see cref="TempDbFileSetup"/>, shared with Lite.
    /// </summary>
    private async Task CollectTempDbFileSetupFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var files = await PgTempDbFileSetupReader.ReadFilesAsync(_postgres, context, FactCommandTimeoutSeconds);
            if (files.Count == 0) return;

            var schedulers = await PgTempDbFileSetupReader.ReadSchedulerCountAsync(_postgres, context, FactCommandTimeoutSeconds);
            var fact = TempDbFileSetup.BuildFact(context, files, schedulers);
            if (fact is not null)
                facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other facts, and WHY is reported (#2826). */
            ReportCollectionFailure(ex, context);
        }
    }

    /* #3896: $2 is the lookback start (AnalysisContext.LatestValueStartFor). */
    public const string DiskSpaceSql = @"
WITH latest AS (
    SELECT volume_mount_point, volume_total_mb, volume_free_mb, collection_time, named,
           ROW_NUMBER() OVER (PARTITION BY volume_mount_point ORDER BY collection_time DESC) AS rn
    FROM (
        /* #7704: the volume key (VolumeKey) names a volume with no stored name by its files' directory. */
        SELECT volume_mount_point IS NOT NULL AS named, " + VolumeKey.Sql + @" AS volume_mount_point, volume_total_mb, volume_free_mb, collection_time
        FROM database_size_stats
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

    /// <summary>
    /// Collects disk space facts from database_size_stats: volume free space, file sizes. Each volume's
    /// latest sample within <see cref="AnalysisContext.LatestValueLookbackFor">its collector's lookback</see> of the window's end (#3896).
    /// </summary>
    private async Task CollectDiskSpaceFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(DiskSpaceSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name)));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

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
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }
}
