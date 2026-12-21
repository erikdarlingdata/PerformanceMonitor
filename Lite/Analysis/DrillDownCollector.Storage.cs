using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Analysis;

public partial class DrillDownCollector
{
    private async Task CollectFileLatencyBreakdown(AnalysisFinding finding, AnalysisContext context)
    {
        var plan = await _duckDb.PlanArchiveReadAsync("file_io_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        /* #7449: a file's latency is its stall divided by its operations over the window, not the mean of per-interval ratios.
           The mean counted each collection interval once, so one 500 ms write in a quiet minute outweighed 1,000 1 ms writes in a
           busy one, and a row's latency times its count was not its stall. With stall over count a row's latency times its count
           is its stall, so the rows add up to the figure the finding states. $4 is the fact the drill-down serves: true for
           IO_WRITE_LATENCY_MS, whose figure covers log files and tempdb only (#6959), so the rows are those files too and are
           ordered by write stall; false for IO_READ_LATENCY_MS, every file ordered by read stall. The LIMIT 10 cut kept the
           highest read-latency rows even on a write finding, so the file with the worst writes could fall off the page. */
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT database_name, file_type,
       SUM(delta_stall_read_ms) * 1.0 / NULLIF(SUM(delta_reads), 0) AS avg_read_ms,
       SUM(delta_stall_write_ms) * 1.0 / NULLIF(SUM(delta_writes), 0) AS avg_write_ms,
       SUM(delta_reads)::BIGINT AS total_reads,
       SUM(delta_writes)::BIGINT AS total_writes
FROM v_file_io_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
AND   (delta_reads > 0 OR delta_writes > 0)
AND   (NOT $4 OR (delta_writes > 0 AND (file_type = 'LOG' OR lower(database_name) = 'tempdb')))
GROUP BY database_name, file_type
ORDER BY CASE WHEN $4 THEN SUM(delta_stall_write_ms) ELSE SUM(delta_stall_read_ms) END DESC NULLS LAST
LIMIT 10";

        cmd.CommandText = plan.Apply(cmd.CommandText);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServesWriteLatencyOnly(finding) });

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                database = reader.IsDBNull(0) ? "" : reader.GetString(0),
                file_type = reader.IsDBNull(1) ? "" : reader.GetString(1),
                avg_read_latency_ms = reader.IsDBNull(2) ? 0.0 : Math.Round(Convert.ToDouble(reader.GetValue(2)), 2),
                avg_write_latency_ms = reader.IsDBNull(3) ? 0.0 : Math.Round(Convert.ToDouble(reader.GetValue(3)), 2),
                total_reads = reader.IsDBNull(4) ? 0L : Convert.ToInt64(reader.GetValue(4)),
                total_writes = reader.IsDBNull(5) ? 0L : Convert.ToInt64(reader.GetValue(5))
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["file_latency_breakdown"] = items;
    }

    /// <summary>
    /// True when the finding is about the write figure alone (#7449): that figure covers log files and tempdb only, so the
    /// drill-down lists those files by write stall. A finding that also carries the read fact, or neither, gets every file
    /// ordered by read stall, the read figure's own scope.
    /// </summary>
    private static bool ServesWriteLatencyOnly(AnalysisFinding finding) =>
        finding.PathKeys.Contains("IO_WRITE_LATENCY_MS", StringComparer.Ordinal)
        && !finding.PathKeys.Contains("IO_READ_LATENCY_MS", StringComparer.Ordinal);

    /// <summary>
    /// Lists the large (>= 10 GB) data/log files on PERCENTAGE autogrowth (WS3), latest
    /// snapshot per file within <see cref="AnalysisContext.LatestValueLookbackFor">its collector's lookback</see> of the window's
    /// end (#3896), excluding system databases — and attaches a copy-paste
    /// ALTER DATABASE ... MODIFY FILE fix per file (FILEGROWTH set to a size-tiered fixed MB).
    /// Same structured fields + SHARED renderer as the Dashboard collector so the copy-paste
    /// is byte-identical across apps. Lite is advise/copy-paste only — there is no Apply, so
    /// this drill-down IS the fix surface.
    /// </summary>
    private async Task CollectAutogrowthPercentFiles(AnalysisFinding finding, AnalysisContext context)
    {
        /* #3896: a no-op in the pass, whose fact collector stamped the bounds on this context already. */
        await LatestValueBounds.EnsureAsync(_duckDb, _collectorFrequencyMinutes, context);

        var plan = await _duckDb.PlanArchiveReadAsync("database_size_stats", "collection_time", context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name), context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        /* #3896: the SAME bounds as the fact that fires this drill-down (DuckDbFactCollector's
           CollectFileAutogrowthFactsAsync) — $2 the lookback start, $3 the window end — so the list names
           exactly the files the count counted. It had no time bound at all: a dropped database's file sat in
           the list, with an ALTER DATABASE for a database that no longer exists, for the whole
           database_size_stats retention. */
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
WITH latest AS (
    SELECT database_name, file_id, file_type_desc, file_name, total_size_mb, is_percent_growth, growth_pct,
           ROW_NUMBER() OVER (PARTITION BY database_name, file_id ORDER BY collection_time DESC) AS rn
    FROM v_database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
)
SELECT database_name, file_type_desc, file_name, total_size_mb, growth_pct
FROM latest
WHERE rn = 1
AND   is_percent_growth = true
AND   total_size_mb >= 10240
AND   database_name NOT IN ('master', 'msdb', 'model', 'tempdb')
/*SEC*/
ORDER BY total_size_mb DESC
LIMIT 50";

        cmd.CommandText = plan.Apply(cmd.CommandText);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.LatestValueStartFor(DatabaseSizeStatsCollector.Instance.Name) });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        /* #5558: the same databases the fact skipped. */
        cmd.CommandText = SecondaryReplicaScope.Apply(cmd.CommandText, cmd, context, "FILE_AUTOGROWTH_PERCENT", "database_name", 4);

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            var database = reader.IsDBNull(0) ? "" : reader.GetString(0);
            var fileType = reader.IsDBNull(1) ? "" : reader.GetString(1);
            var logical = reader.IsDBNull(2) ? "" : reader.GetString(2);
            var sizeMb = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3));
            var growthPct = reader.IsDBNull(4) ? 0 : Convert.ToInt32(reader.GetValue(4));
            if (string.IsNullOrEmpty(database) || string.IsNullOrEmpty(logical)) continue;

            var growthMb = FactRemediation.RecommendedGrowthMbFor(fileType, sizeMb, growthPct);
            items.Add(new
            {
                database,
                logical_file_name = logical,
                file_type = fileType,
                total_size_mb = sizeMb,
                growth_pct = growthPct,
                issue = $"{growthPct}% autogrowth on {sizeMb / 1024.0:N1} GB {fileType} file",
                alter_statement = FactRemediation.BuildModifyFileStatement(database, logical, growthMb)
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["autogrowth_percent_files"] = items;
    }

    /// <summary>#8883: tempdb's files with their size and growth, from the same collection the TEMPDB_FILE_SETUP fact read.</summary>
    private async Task CollectTempDbSetupFiles(AnalysisFinding finding, AnalysisContext context)
    {
        /* A no-op in the pass, whose fact collector stamped the bounds on this context already. */
        await LatestValueBounds.EnsureAsync(_duckDb, _collectorFrequencyMinutes, context);

        var files = await TempDbFileSetupReader.ReadFilesAsync(_duckDb, context);
        if (files.Count > 0)
            finding.DrillDown!["tempdb_files"] = TempDbFileSetup.DrillDownRows(files);
    }

    private async Task CollectTempDbBreakdown(AnalysisFinding finding, AnalysisContext context, bool byLogUsage = false)
    {
        var plan = await _duckDb.PlanArchiveReadAsync("tempdb_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var cmd = connection.CreateCommand();
        cmd.CommandText = byLogUsage
            ? @"
SELECT collection_time, user_object_reserved_mb, internal_object_reserved_mb,
       version_store_reserved_mb, unallocated_mb,
       log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc,
       log_truncation_holdup_reason, holder_session_id, holder_login_name, holder_program_name
FROM v_tempdb_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
ORDER BY CASE
             WHEN log_used_percent IS NOT NULL
              AND (UPPER(TRIM(COALESCE(log_reuse_wait_desc, ''))) <> 'NOTHING'
                   OR holder_session_id IS NOT NULL
                   OR holder_begin_time IS NOT NULL
                   OR holder_log_bytes_used IS NOT NULL)
             THEN 0 ELSE 1
         END,
         log_used_percent DESC NULLS LAST,
         (user_object_reserved_mb + internal_object_reserved_mb + version_store_reserved_mb) DESC,
         collection_time DESC
LIMIT 5"
            : @"
SELECT collection_time, user_object_reserved_mb, internal_object_reserved_mb,
       version_store_reserved_mb, unallocated_mb,
       log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc,
       log_truncation_holdup_reason, holder_session_id, holder_login_name, holder_program_name
FROM v_tempdb_stats
WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3
ORDER BY (user_object_reserved_mb + internal_object_reserved_mb + version_store_reserved_mb) DESC,
         collection_time DESC
LIMIT 5";

        cmd.CommandText = plan.Apply(cmd.CommandText);
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

        var items = new List<object>();
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            items.Add(new
            {
                time = McpHelpers.FormatUtcInstant(reader.GetDateTime(0)),
                user_objects_mb = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1)),
                internal_objects_mb = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2)),
                version_store_mb = reader.IsDBNull(3) ? 0.0 : Convert.ToDouble(reader.GetValue(3)),
                unallocated_mb = reader.IsDBNull(4) ? 0.0 : Convert.ToDouble(reader.GetValue(4)),
                log_total_mb = reader.IsDBNull(5) ? (double?)null : Convert.ToDouble(reader.GetValue(5)),
                log_used_mb = reader.IsDBNull(6) ? (double?)null : Convert.ToDouble(reader.GetValue(6)),
                log_used_percent = reader.IsDBNull(7) ? (double?)null : Convert.ToDouble(reader.GetValue(7)),
                log_reuse_wait_desc = reader.IsDBNull(8) ? null : reader.GetString(8),
                log_truncation_holdup_reason = reader.IsDBNull(9) ? null : reader.GetString(9),
                holder_session_id = reader.IsDBNull(10) ? (int?)null : Convert.ToInt32(reader.GetValue(10)),
                login_name = reader.IsDBNull(11) ? null : reader.GetString(11),
                holder_program_name = reader.IsDBNull(12) ? null : reader.GetString(12)
            });
        }

        if (items.Count > 0)
            finding.DrillDown!["tempdb_breakdown"] = items;
    }
}
