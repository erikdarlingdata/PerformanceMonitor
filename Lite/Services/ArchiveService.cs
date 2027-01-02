/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Archives old data from DuckDB hot tables to Parquet files and purges archived rows.
/// </summary>
public class ArchiveService
{
    private readonly DuckDbInitializer _duckDb;
    private readonly string _archivePath;
    private readonly ILogger<ArchiveService>? _logger;
    private static readonly SemaphoreSlim s_archiveLock = new(1, 1);

    /// <summary>
    /// How many days of rows the scheduled archival (<see cref="ArchiveOldDataAsync"/>) leaves in the hot tables, plus up to an hour
    /// until the next run. The database-state sweep reads a newest snapshot older than this as "no current data"
    /// (see <c>LocalDataService.GetDatabaseStateDeviationsAsync</c>).
    /// </summary>
    internal const int HotDataDays = 7;

    /// <summary>
    /// Whether an archival operation is in progress, so UI code can warn before a dismiss. Volatile for cross-thread visibility.
    /// </summary>
    private static volatile bool s_isArchiving;
    public static bool IsArchiving
    {
        get => s_isArchiving;
        private set => s_isArchiving = value;
    }

    /* Test seams. Production leaves each one null or at its default. */
    internal Action<IReadOnlyList<string>>? OnCompactionTempsReadyForTests { get; set; }
    internal Action<string>? BeforeTableExportForTests { get; set; }
    /// <summary>Tests only (#9994): handed to the derived-file reconcile this instance runs, so only this instance's passes see it. Called
    /// with a build's temp path before it moves to its final name.</summary>
    internal Action<string>? BeforeDerivedFileMoveForTests { get; set; }
    internal Action? BeforeDatabaseResetForTests { get; set; }

    /* Fires after the reset has cleared the tables and before the preserved config rows are put back (#4824): the
       moment a reader would find those tables empty. */
    internal Action? AfterDatabaseResetForTests { get; set; }

    /* Fires with the table name right after that table's preserved rows were put back, so a test can stand in for a
       process kill between two tables of the restore. */
    internal static Action<string>? AfterPreservedTableRestoredForTests { get; set; }

    /* Fires with the table name inside the restore loop's per-table try, before that table's rows are put back, so a
       test can fail one table's restore and leave the restore marker and the preserved copy in place. */
    internal static Action<string>? BeforePreservedTableRestoreForTests { get; set; }

    /* Fires right after the export marker is deleted and the reset has begun, before the database files are deleted:
       the point where the archive files hold the only copy of the exported rows while the database still holds them
       too. A test throws SimulatedKillException here to stand in for a process kill. */
    internal static Action? BeforeDatabaseFileResetForTests { get; set; }

    /* Test code runs here outside any lock, between the copy of the preserved tables and the reset, as a concurrent
       writer would. */
    internal static Func<Task>? BetweenPreserveCopyAndResetForTests { get; set; }
    internal long CompactionBatchInputBytes { get; set; } = ParquetCompaction.DefaultBatchInputBytes;

    /* The per-batch input budget for the tables merged one day at a time (query_snapshots, #5393; query_stats and query_store_stats, #5410). */
    internal long DailyCompactionBatchInputBytes { get; set; } = ParquetCompaction.DailyBatchInputBytes;

    /* The per-batch input budget for a monthly table whose merge sorts by server (#9258): smaller than the 200 MB
       the unsorted tables use, because the sort holds more of a batch than the streaming copy. */
    internal long SortedCompactionBatchInputBytes { get; set; } = ParquetCompaction.SortedBatchInputBytes;

    /// <summary>
    /// The most disk space (bytes) a single month/table group would need for its merged output, as the last compaction pass found it:
    /// the size of the files it would read, which its temps match until the swap removes them (#5377). 0 before the first pass.
    /// The volume warning at the start of each archive pass compares it with the volume's free space and the database file's size.
    /// </summary>
    internal long LastCompactionLargestNeedBytes { get; private set; }

    /* Stand in for a process kill at the two points of the periodic export where one matters (#4720): the first
       fires after the table's journal is written and before the file is promoted, the second after the file is
       promoted and before its rows are deleted. A seam throws SimulatedKillException to abort the whole run the
       way a kill does: the per-table catch below lets it through, so nothing after the seam runs. */
    internal Action<string>? BeforePromoteForTests { get; set; }
    internal Action<string>? AfterPromoteForTests { get; set; }

    /* Fires with the table name after a compaction group's files are swapped in and before the archive views are
       rebuilt (#4720): the moment a reader would find a glob that matches nothing. */
    internal Action<string>? AfterCompactionSwapForTests { get; set; }

    /* Fires after the swap journals an earlier run left behind are resolved and before the archive views are
       rebuilt (#4720): the same moment for a replay that the seam above marks for a swap. */
    internal Action? AfterCompactionReplayForTests { get; set; }

    /* Fires with the batch's index after each batch's merge into its temp file, before the next batch starts (#9188). A test
       cancels the shutdown token here to stop a group between two batches. */
    internal Action<int>? AfterCompactionBatchMergedForTests { get; set; }

    /* Tests only (#9407): the row-group size of a sorted table's merge and of the re-cut, null for the production size. */
    internal int? SortedRowGroupSizeOverride { get; set; }

    /* Tests only (#9407): the memory limit of the re-cut's sort, null for the sorted merge's own limit. A small one makes the
       sort run out of memory, which the re-cut answers by keeping the original. */
    internal string? RecutMemoryLimit { get; set; }

    /* Tests only (#9407): the memory limit of the compaction merge's sorted attempts, null for the sorted merge's own limit. */
    internal string? MergeMemoryLimit { get; set; }

    /* Tests only (#9407): fires with the re-cut's temp path after it is written and checked, before the swap. A test throws or
       cancels here to stop a re-cut where it leaves a complete temp beside the untouched original. */
    internal Action<string>? AfterRecutMergedForTests { get; set; }

    /* How long one compaction pass keeps starting new merges of a daily table (query_snapshots, #5393; query_stats and query_store_stats, #5410). A store
       that already holds months of per-cycle files merges one day per group, slowly (the table's budget is a few
       MiB and one thread), so the first pass could hold the pass for hours; past this time it starts no further
       daily merge and the rest of the backlog goes on in the next pass. The first daily merge always starts, so a
       pass makes progress whatever this is set to. A merge already running is not interrupted. */
    internal TimeSpan DailyCompactionPassBudget { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>How long the count of re-cut files the time budget left may read footers while it holds the archive lock (#9421). Past it the count stops and is a lower bound.</summary>
    internal TimeSpan RecutCountTimeCap { get; set; } = TimeSpan.FromMilliseconds(250);

    /* Tests only (#9421): called with a file's path just before the count of left-over re-cut files reads its footer. */
    internal Action<string>? BeforeRecutCountProbeForTests { get; set; }

    /* #5731: how long a periodic housekeeping step waits for the store's write lock before it skips its unit and
       retries on a later pass. The lock is a ReaderWriterLockSlim, and a waiting writer makes every NEW reader wait,
       so an unbounded wait behind one slow read held every collector off for as long as the read ran. Same number
       as the #5371 CHECKPOINT and every other background store write (LocalDataService.WriteLockBudget); a test
       sets a shorter one. Covers the per-table promote plus DELETE, the recovery of an interrupted export, the
       compaction swap per group and the swap-journal replay. The size-triggered reset's three locks (the
       unfinished-reset-export cleanup, the export of every table, and the promote/preserve/reset section) stay
       unbounded on purpose: the reset must finish the job it started. The interrupted-work recovery INSIDE the reset is
       unbounded too (RecoverInterruptedArchiveWorkAsync(unbounded: true)), because a journal it left behind
       would have its rows exported a second time by the reset. Only the post-reset compaction stays on this
       budget: a deferred compaction is idempotent and the next hourly pass merges the group. */
    internal TimeSpan WriteLockBudget { get; set; } = LocalDataService.WriteLockBudget;

    /* #5691: how long one read hold of the periodic export aims to last. A writer that queues while the export reads
       waits for the hold to end, and every background writer gives up after WriteLockBudget, so a hold has to end well
       inside that: half of it. A table whose rows fit in one hold of this length is exported in one hold, as before;
       a bigger one (the backlog after Lite was closed for a while, or a table with large rows) is exported one time
       slice per hold, the way compaction merges one group per lock (#5410). */
    internal TimeSpan ExportReadHoldTarget => WriteLockBudget / 2;

    /* #5691: rows the first hold of a table exports before any rate for that table has been measured. Each hold
       measures the table's export rate, and the slices after it (and the table's first hold in later passes) are sized
       from that rate to last ExportReadHoldTarget. Small on purpose: an overestimate costs one long hold, an
       underestimate only a few short ones. A test sets a smaller number. */
    internal long ExportSeedSliceRows { get; set; } = 10_000;

    /* #5691: the most holds one table's export is cut into, so a range whose rows all share a few timestamps cannot
       turn into thousands of tiny slices. */
    private const int MaxExportSlices = 256;

    /* #5691: rows per second each table's export ran at, measured per hold; sizes the next hold of the same table. */
    private readonly Dictionary<string, double> _exportRowsPerSecond = new(StringComparer.Ordinal);

    /* Fires with (table, slice, entered) right after the export takes a read hold (entered true) and right before it
       releases it (false), on the exporting thread (#5691). A test records the holds and queues a writer inside one. */
    internal Action<string, int, bool>? ExportReadHoldForTests { get; set; }

    /* #5691: the rows older than the cutoff changed between a table's export and its promote; the table is skipped. */
    private sealed class ArchiveExportStaleException(string message) : Exception(message);

    /* Replaces the minute-resolution file-name prefix, so a test can put two runs in different "minutes"
       without waiting for the clock. */
    internal string? TimestampForTests { get; set; }

    internal sealed class SimulatedKillException : Exception
    {
    }

    /* After a size-triggered archive-and-reset fails, the next attempt waits this long. The size check runs
       every minute, and what fails an export (a full disk, memory pressure, a held file) rarely clears in one;
       retrying every minute would only log the same failure sixty times an hour. */
    internal TimeSpan ResetRetryBackoff { get; set; } = TimeSpan.FromMinutes(15);
    internal DateTime ResetRetryNotBeforeUtc { get; set; } = DateTime.MinValue;

    /* Names the archive files a size-triggered reset promoted before it reached the database reset. If the
       process dies between the two, the next archival run removes them: the database still holds every row
       they contain, and leaving them would count the whole hot window twice (and again on each retry). */
    private const string ResetMarkerFileName = PreservedTableRestore.ResetExportMarkerFileName;

    /* Compaction replaces a month's existing file (or part files) with freshly merged ones. Those existing
       files are inputs of the merge, so they are renamed with this suffix while the new files move in, and
       deleted only once every new file is in place. The suffix keeps them out of every *.parquet scan and glob. */
    private const string ReplacedSuffix = ".replaced";

    /* One per month/table (or day/table, for a table merged per day) being swapped: written after every batch is merged and before any file is renamed,
       removed when the swap is complete. Found at the start of a later run, it means the previous run did
       not finish, and the run finishes or undoes that swap before merging anything. */
    private const string SwapJournalSuffix = ".swap";

    /* The month (6 digits) or day (8 digits) and the table a swap journal's file name carries. One definition for the
       deferred replay and the post-replay unresolved check, which must agree on the group they protect from the merge
       (#5731); compiled once per process. */
    private static readonly Regex s_swapJournalName = new(@"^(\d{8}|\d{6})_(.+)" + Regex.Escape(SwapJournalSuffix) + "$", RegexOptions.Compiled);

    /* One per table, written once a periodic export's .tmp is complete and before it is promoted, removed after the
       rows it archived are deleted (#4720). It holds the cutoff (UTC, round-trip format) and the final file name.
       Found at the start of a later run it means the previous run died somewhere in between: with the file at its
       final name the promote happened, so the run only has to finish the DELETE; without it nothing was promoted,
       and the rows are exported afresh. Without it a kill between the promote and the DELETE exported the same
       rows again on the next run, and the archive held them twice for good. */
    private const string PendingArchiveSuffix = ".archive-pending";

    /* Configuration and the alert/collector STATE that must survive ArchiveAllAndResetAsync (the size
       threshold trips a database reset that deletes monitor.duckdb). Mute rules (#938) were the first. The
       state tables follow #1145: the alert engine seeds its gates from them at the first sweep after the
       next restart, so empty tables re-fire deadlock/blocking alerts, re-post webhooks and repeat
       failed-job toasts for events still inside the lookback window. Every table here is keyed by
       server_id (or global) plus names, never by an id into a table the reset empties, so restoring the
       rows verbatim into the fresh schema is correct. The reset holds the write lock while it restores.
         config_mute_rules / dismissed_archive_alerts : user choices, not time-series.
         config_edge_trigger_watermarks : blocking/deadlock gate watermarks and the failed-job alert's
                                          watermark_time (same table); archived events still exist.
         config_incident_occurrences    : running incident totals; a lost row restarts the count.
         config_alert_persistence_state : breach/clear streaks and the firing flag of the built-in gate.
         config_database_state_expected : expected state plus last-alerted state, the edge-trigger memory.
         collector_state                : progress that cannot be derived from collected rows (XE gate counts,
                                          default-trace file, Query Store backfill done:/hole: markers).
         analysis_muted                 : user choice (#4887), PK mute_id, one row per mute the user made; ids are
                                          max+1 in C#, safe because every row is restored.
         server_tags / server_tag_map   : user choice (#4887), PK id / (server_id, tag_id), one row per tag and
                                          per tagging; bounded by what the user created.
         query_tags / query_tag_assignments / query_tag_rules : user choice (#5989), PK id each; ids are max + 1 in C#
                                          and every row is restored. query_tag_sightings and query_tag_map are derived
                                          and rebuilt, so they are not kept.
         notification_routes            : user choice (#5750), PK route_id; the destinations are in Credential Manager,
                                          keyed by route id, so restoring the rows verbatim keeps them wired.
         notification_route_key_leftovers : names of Credential Manager keys still to be deleted (#14137), PK key_name.
         investigation_requests / _request_alerts / _reports / _report_corrections / _journal / _evidence / investigation_notes /
         agent_environment_profiles : Level 1 investigations (#5820). The requests are what the route limits count
                                          and the journal holds the once keys, so an empty pair would reopen and
                                          re-journal; the reports, the approved notes and the profiles are answers and
                                          a person's choices. They reference each other by request_id only (a correction by its report_id), and all
                                          are kept together, so the verbatim restore keeps them consistent; their
                                          max + 1 ids continue from the restored rows. The evidence is kept up to a share of
                                          the reset point (KeptEvidenceRequestsSql).
         agent_identities / agent_permission_changes / agent_alert_marks : the user's marks, the grant changes with what was
                                          announced, and when each standing alert went out (#14085).
         mcp_slow_calls                 : the slow MCP calls get_slow_mcp_calls lists (#14677), no PK; each write trims the table.
         analysis_findings              : the findings get_analysis_findings lists (#14684), PK finding_id, trimmed by age daily. Ids come from
                                          CollectionIdGenerator, never from the table. A kept row loses its drill-down, and
                                          the newest are kept up to a share of the reset point (KeptFindingsSql). The newest time
                                          left out per server goes into collector_state.
       The restore is BY NAME: ALTER-added columns (watermark_time, v31) sit last on old stores while the fresh
       schema may order them differently, and a positional restore would swap values or fail. */
    internal static readonly string[] PreservedConfigTables =
    [
        "config_mute_rules",
        "dismissed_archive_alerts",
        "config_edge_trigger_watermarks",
        "config_incident_occurrences",
        "config_alert_persistence_state",
        "config_database_state_expected",
        "collector_state",
        "analysis_muted",
        "server_tags",
        "server_tag_map",
        "notification_routes",
        "notification_route_key_leftovers",
        "query_tags",
        "query_tag_assignments",
        "query_tag_rules",
        "investigation_requests",
        "investigation_request_alerts",
        "investigation_reports",
        "investigation_report_corrections",
        "investigation_journal",
        "investigation_notes",
        "investigation_evidence",
        "agent_environment_profiles",
        "agent_identities",
        "agent_permission_changes",
        "agent_alert_marks",
        "mcp_slow_calls",
        "analysis_findings"
    ];

    /// <summary>The reset point whose share bounds the evidence and the findings a reset keeps (<see cref="HotStoreResetLimit.KeptShareBytes"/>).</summary>
    internal HotStoreResetLimit HotStoreReset { get; set; } = HotStoreResetLimit.Current;

    /* #14624: the requests whose evidence the copy keeps: open and claimed first, then the newest, whole requests only, up to the
       first one that passes the limit. strlen counts bytes, length counts characters. */
    private static string KeptEvidenceRequestsSql(long maxBytes) => string.Create(CultureInfo.InvariantCulture, $@"
CREATE TEMP TABLE kept_evidence_requests AS
SELECT request_id
FROM (
    SELECT r.request_id,
           SUM(e.bytes) OVER (ORDER BY r.state IN ('open', 'claimed') DESC, r.opened_at DESC, r.request_id ROWS UNBOUNDED PRECEDING) AS running_bytes
    FROM investigation_requests AS r
    JOIN (SELECT request_id, SUM(coalesce(strlen(content), 0)) AS bytes FROM investigation_evidence GROUP BY request_id) AS e
      ON e.request_id = r.request_id
) AS sized
WHERE running_bytes <= {maxBytes}");

    /// <summary>
    /// The drill-down of a finding a reset kept: the evidence rows are most of a finding's stored bytes (#14684). Only a finding that
    /// had a drill-down gets it, so the answer tells dropped evidence from none.
    /// </summary>
    private const string DroppedDrillDownJson =
        "{\"" + DrillDownSerializer.TruncationNoteKey + "\":\"All evidence rows were dropped when the local store reached its size limit and was reset.\"}";

    /// <summary>The room counted for a kept finding beside its text: the numbers, the key and the two index entries (#14684).</summary>
    private const int FindingRowOverheadBytes = 256;

    private const string FindingsWithoutDrillDownSql =
        "SELECT * REPLACE (CASE WHEN drill_down_json IS NOT NULL THEN '" + DroppedDrillDownJson + "' END AS drill_down_json) FROM analysis_findings";

    /* #14684: the newest findings, whole rows, up to the limit. The drill-down is replaced in the inner query, so the window never
       holds the evidence text. strlen counts bytes, length counts characters. */
    private static string KeptFindingsSql(long maxBytes) => string.Create(CultureInfo.InvariantCulture, $@"
CREATE TEMP TABLE kept_findings AS
SELECT finding_id
FROM ({FindingsWithoutDrillDownSql}) AS sized
QUALIFY SUM({FindingRowOverheadBytes}
    + strlen(server_name) + coalesce(strlen(database_name), 0) + strlen(category)
    + strlen(story_path) + strlen(story_path_hash) + strlen(story_text)
    + strlen(root_fact_key) + coalesce(strlen(leaf_fact_key), 0) + coalesce(strlen(incident_id), 0)
    + coalesce(strlen(remediation_action_json), 0) + coalesce(strlen(drill_down_json), 0))
    OVER (ORDER BY analysis_time DESC, finding_id DESC ROWS UNBOUNDED PRECEDING) <= {maxBytes}");

    /* The copy of collector_state also carries, per server, the newest analysis_time the reset leaves out. It is written to the copy only,
       so a reset that is abandoned leaves no mark and one that is killed restores it with the findings (#14684). */
    private static string CollectorStateWithFindingsLeftOutSql() => string.Create(CultureInfo.InvariantCulture, $@"
WITH left_out AS (
    SELECT server_id, MAX(analysis_time) AS left_out_to
    FROM analysis_findings
    WHERE finding_id NOT IN (SELECT finding_id FROM kept_findings)
    GROUP BY server_id
),
marks AS (
    SELECT * FROM collector_state
    WHERE collector_name = '{FindingStore.ResetStateName}' AND state_key = '{FindingStore.LeftOutToKey}'
)
SELECT * FROM collector_state
WHERE NOT (collector_name = '{FindingStore.ResetStateName}' AND state_key = '{FindingStore.LeftOutToKey}'
           AND server_id IN (SELECT server_id FROM left_out))
UNION ALL BY NAME
SELECT l.server_id,
       '{FindingStore.ResetStateName}' AS collector_name,
       '{FindingStore.LeftOutToKey}' AS state_key,
       CAST(greatest(l.left_out_to, coalesce(TRY_CAST(m.state_value AS TIMESTAMP), l.left_out_to)) AS VARCHAR) AS state_value,
       TIMESTAMP '{DateTime.UtcNow:yyyy-MM-dd HH:mm:ss}' AS updated_at
FROM left_out AS l
LEFT JOIN marks AS m ON m.server_id = l.server_id");

    /* What the copy of a preserved table reads. A request whose evidence is not kept takes a null evidence_state, as one that was
       never captured: a closed one is not captured again, an open one is. */
    private static string PreservedRowsSql(string table) => table switch
    {
        "collector_state" => CollectorStateWithFindingsLeftOutSql(),
        "analysis_findings" => FindingsWithoutDrillDownSql + " WHERE finding_id IN (SELECT finding_id FROM kept_findings)",
        "investigation_evidence" =>
            "SELECT * FROM investigation_evidence WHERE request_id IN (SELECT request_id FROM kept_evidence_requests)",
        "investigation_requests" =>
            "SELECT * REPLACE (CASE WHEN request_id IN (SELECT request_id FROM kept_evidence_requests) THEN evidence_state END AS evidence_state) FROM investigation_requests",
        _ => $"SELECT * FROM {table}"
    };

    /* The alert engine and the Alert History page write this table without the CollectionResetGate, so the reset exports it under the
       same lock that deletes the database (#13366). */
    private const string UngatedArchivableTable = "config_alert_log";

    /* The Query Store backfill and the startup repair write this table without the gate too. It can be large, so the reset exports it a
       second time only when it changed between the two locks (#13366). */
    private const string BackfilledTable = "query_store_stats";

    /* Tells whether the backfill or the repair wrote the table: an insert takes a higher id than any before it, and a repair that
       changes a row also deletes one. */
    private static async Task<(long Rows, long NewestId)> BackfilledTableStateAsync(DuckDBConnection connection)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*), COALESCE(MAX(collection_id), 0) FROM {BackfilledTable}";
        using var reader = await command.ExecuteReaderAsync(CancellationToken.None);
        await reader.ReadAsync(CancellationToken.None);
        return (Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture));
    }

    /* Tables eligible for archival with their time column. Catalog-driven: every collector table
       (from CollectorCatalog, with its prefix time column — collection_time everywhere except the
       four config snapshots' capture_time) plus the two non-collector time-series tables. Adding a
       collector gives it archival for free; the former hand-maintained list could silently omit a
       new table and let it grow unbounded past the 512 MB reset threshold. Mirrors
       DuckDbInitializer.ArchivableTables (same table set); a test pins the two together. */
    internal static readonly (string Table, string TimeColumn)[] ArchivableTables =
        /* Filtered exactly as DuckDbInitializer.ArchivableTables is, and for the same reason: Lite never
           creates the PostgreSQL collectors' tables, so archiving them would target nothing. */
        DuckDbSchemaGenerator.StoredCollectors.Select(c => (c.TargetTable, c.PrefixTimeColumnName))
            .Concat([("config_alert_log", "alert_time"), ("collection_log", "collection_time")])
            .ToArray();

    /// <summary>#8788: where each timed archive and each size reset is recorded for the Store Health window. Null records nothing.
    /// The history is a file beside the store, not a table in it, so a size reset (which replaces the store) does not touch it.</summary>
    internal StoreHousekeepingHistory? History { get; set; }

    public ArchiveService(DuckDbInitializer duckDb, string archivePath, ILogger<ArchiveService>? logger = null)
    {
        _duckDb = duckDb;
        _archivePath = archivePath;
        _logger = logger;

        if (!Directory.Exists(_archivePath))
        {
            Directory.CreateDirectory(_archivePath);
        }
    }

    /// <summary>
    /// Archives rows older than the cutoff to Parquet, then deletes them. <see cref="HotDataDays"/> for scheduled
    /// runs, hours under space pressure.
    /// <para>#5731: false when a unit was skipped (write lock not free, <see cref="WriteLockBudget"/>, or an unfinished
    /// journal) or cancellation stopped between tables, so the caller retries soon. True if another pass is running. A
    /// running COPY is not interrupted.</para>
    /// </summary>
    public async Task<bool> ArchiveOldDataAsync(int hotDataDays = HotDataDays, int? hotDataHours = null,
        CancellationToken cancellationToken = default)
    {
        /* None, not the caller's token: a zero-wait probe, and a COPY already running is not interrupted either (#5731). */
        if (!await s_archiveLock.WaitAsync(TimeSpan.Zero, CancellationToken.None))
        {
            _logger?.LogDebug("Archive operation already in progress, skipping");
            return true;
        }

        var complete = true;
        /* #8788: what this pass did, for the housekeeping history. */
        long archivedRows = 0;
        var archivedFiles = 0;
        string? passNote = null;
        var passFailed = false;
        var reconcileDerivedFiles = false;
        var usedMbAtStart = History is null ? null : _duckDb.GetUsedDataSizeMb();

        IsArchiving = true;
        try
        {
        await RemoveUnfinishedResetExportsAndRefreshViewsAsync();
        await RecoverInterruptedArchiveWorkAsync();

        /* Once per pass (#5377): the compaction at the end of this pass and the next CHECKPOINT both write
           next to what they replace, so a volume with less free space than they need is named here. */
        _duckDb.WarnIfDataVolumeLow(LastCompactionLargestNeedBytes);

        var cutoffDate = hotDataHours.HasValue
            ? DateTime.UtcNow.AddHours(-hotDataHours.Value)
            : DateTime.UtcNow.AddDays(-hotDataDays);
        var timestamp = TimestampForTests ?? DateTime.UtcNow.ToString("yyyyMMdd_HHmm");

        _logger?.LogInformation("Archiving data older than {CutoffDate} to Parquet (prefix: {Timestamp})", cutoffDate, timestamp);

        /* #5377: what the archive holds before this pass touches it (the recoveries above rebuild the views
           themselves when they change anything). The views are rebuilt at the end only when this differs, or when
           a table's file was promoted: every rebuild moves the view generation, and what is kept per file list is read again. */
        var archiveBefore = SnapshotArchiveFiles();
        var promotedAnyFile = false;

        /* Archive each table independently. Export-to-Parquet (COPY ... TO)
           only READS the database, so it runs under a read lock — concurrently
           with the UI. Only the DELETE modifies the file, and the promote of
           the exported file has to share its lock (#4824: a view's glob sees a
           promoted file at once), so just the promote and the DELETE take the
           exclusive write lock, together, and only briefly. This keeps the UI
           responsive during archival instead of freezing it for the whole
           export (issue #979).

           Exporting and promoting in separate lock scopes is safe here: the
           DELETE only removes rows older than cutoffDate, and collectors only
           ever insert rows timestamped "now", so nothing archivable is
           written into the gap between the export and the DELETE. #5691 split
           the export into one read hold per table slice, which widens that gap,
           so the write lock now checks it: the rows older than the cutoff must
           still be exactly as many as the export wrote, or the table is skipped
           this pass with nothing promoted and nothing deleted. */
        foreach (var (table, timeColumn) in ArchivableTables)
        {
            /* #5731: stop between tables. A table already promoted stays promoted (the views are rebuilt below). */
            if (cancellationToken.IsCancellationRequested)
            {
                complete = false;
                passNote ??= "Stopped: Lite was shutting down.";
                _logger?.LogInformation("Archival stopped before {Table}: cancelled", table);
                break;
            }

            /* The temp this table's export wrote, for the lock-timeout clause below to remove (#5731). */
            string? exportedTemp = null;
            try
            {
                /* A journal still here after the recovery above is one it could not finish. Exporting the table
                   anyway would write over it, and with it the record of the rows an earlier file already holds. */
                if (File.Exists(PendingArchivePath(table)))
                {
                    _logger?.LogWarning("Skipping {Table}: the journal of an earlier interrupted export is still there and could not be finished", table);
                    passNote ??= $"{table}: the journal of an earlier interrupted export could not be finished.";
                    complete = false;
                    continue;
                }

                /* Uniquely-named parquet file — no merging needed. Each archival
                   cycle produces a new file with a timestamp prefix; archive
                   views use glob (*_table.parquet) to pick up all files. */
                var parquetPath = Path.Combine(_archivePath, $"{timestamp}_{table}.parquet")
                    .Replace("\\", "/");
                /* Export to a .tmp first (excluded from the *_table.parquet glob), then promote.
                   A mid-COPY failure (OOM/disk-full/process kill) must not leave a truncated
                   parquet that matches the glob and breaks the archive view for the whole table. */
                var tempParquetPath = parquetPath + ".tmp";
                exportedTemp = tempParquetPath;

                /* Export under read locks, alongside UI queries: one hold per table, or one per time slice of a
                   table too big for one hold (#5691). Each hold is released before the next is taken, so a writer
                   that queued during one gets in before the next. */
                var rowCount = await ExportTableAsync(table, timeColumn, cutoffDate, tempParquetPath);
                if (rowCount == 0)
                {
                    continue;
                }

                /* The promote and the DELETE share one write lock (#4824). A view is the table UNION ALL its
                   archive glob, so a promoted file is in every read at once: with the promote outside the lock
                   and the DELETE under a lock of its own, a reader in between counted the exported rows in the
                   table and in the file. What undoes a failed step (the temp, the promoted file, the journal)
                   runs inside the lock too, so a reader never finds a file the table still covers.

                   Promote the temp only after the COPY has fully succeeded. The name carries this cycle's
                   timestamp, so nothing is at the final name. A move that fails after its retries leaves the
                   rows in the table (the DELETE below never runs); the temp is removed so it cannot pile up.
                   The journal goes down first (#4720): a process that dies between the promote and the DELETE
                   below leaves the rows in the table AND in the promoted file, and the next run reads the
                   journal to delete them instead of exporting them a second time.

                   The DELETE modifies table data and the next CHECKPOINT reorganizes the file, so readers must
                   not be mid-query when that happens or they get "Reached the end of the file" errors; the move
                   and the DELETE are both fast, so the UI stall is short. */
                using (_duckDb.AcquireWriteLock(WriteLockBudget))
                {
                    /* #5691: the export ran under read locks that were released before this write lock, so a writer
                       could get in between. The DELETE below removes every row older than the cutoff, so it must
                       find exactly the rows the export wrote; a row older than the cutoff that was written (or
                       removed) in that gap would otherwise be deleted without being archived. Throwing here leaves
                       everything as it was: nothing promoted, the rows in the table, exported again next pass. */
                    var rowsNow = await CountRowsBeforeCutoffAsync(table, timeColumn, cutoffDate);
                    if (rowsNow != rowCount)
                    {
                        throw new ArchiveExportStaleException(
                            $"{rowsNow} rows of {table} are older than the cutoff now, but the export wrote {rowCount}.");
                    }

                    if (table == UngatedArchivableTable && await DismissalsChangedAsync(cutoffDate, tempParquetPath))
                    {
                        throw new ArchiveExportStaleException($"An alert was dismissed after the export of {table}.");
                    }

                    try
                    {
                        WritePendingArchive(table, cutoffDate, Path.GetFileName(parquetPath));
                        BeforePromoteForTests?.Invoke(table);
                        MoveWithRetry(tempParquetPath, parquetPath);
                        promotedAnyFile = true;
                    }
                    catch (Exception ex) when (ex is not SimulatedKillException)
                    {
                        try { File.Delete(tempParquetPath); } catch { /* best effort */ }
                        TryDeletePendingArchive(table);
                        throw;
                    }

                    AfterPromoteForTests?.Invoke(table);

                    try
                    {
                        /* Core, not DeleteArchivedRowsAsync: this thread holds the write lock, and the lock does not nest. */
                        await DeleteArchivedRowsCoreAsync(table, timeColumn, cutoffDate);
                    }
                    catch
                    {
                        /* The rows are still in the table (DELETE failed), so they aren't lost —
                           discard the archive file we just wrote so the same rows aren't counted in
                           both the table and the parquet (double-counted by v_* views and re-exported
                           next cycle). The journal goes with the file; if the file cannot be removed the
                           journal stays, and the next run finishes the DELETE against it. */
                        try
                        {
                            File.Delete(parquetPath);
                            TryDeletePendingArchive(table);
                        }
                        catch { /* best effort */ }
                        _duckDb.BumpArchiveRows(table);
                        throw;
                    }

                    await RefreshViewAfterDeleteCoreAsync(table);
                }

                TryDeletePendingArchive(table);
                archivedRows += rowCount;
                archivedFiles++;
                _logger?.LogInformation("Archived {Count} rows from {Table} to {Path}", rowCount, table, parquetPath);
            }
            catch (StoreLockTimeoutException ex)
            {
                passNote ??= $"{table}: {ex.Message}";
                /* #5731: the write lock was not free within the budget, so nothing was promoted and no DELETE ran:
                   the rows are still in the table and still go next pass. The export itself is done and unused;
                   remove it, so the retry does not pile another file up beside it. Information, not Error: this is
                   the designed answer to a busy store, and the caller retries in minutes. */
                if (exportedTemp is not null)
                {
                    try { File.Delete(exportedTemp); } catch { /* best effort */ }
                }

                complete = false;
                _logger?.LogInformation("Archival of {Table} skipped: {Message} The rows stay in the table and are archived on a later pass", table, ex.Message);
            }
            catch (ArchiveExportStaleException ex)
            {
                passNote ??= $"{table}: {ex.Message}";
                /* #5691: the table changed below the cutoff between the export and the DELETE. Nothing was promoted;
                   drop the export and let the next pass export the table as it is then. */
                if (exportedTemp is not null)
                {
                    try { File.Delete(exportedTemp); } catch { /* best effort */ }
                }

                complete = false;
                _logger?.LogInformation("Archival of {Table} skipped: {Message} The rows stay in the table and are archived on a later pass", table, ex.Message);
            }
            catch (Exception ex) when (ex is not SimulatedKillException)
            {
                _logger?.LogError(ex, "Failed to archive table {Table}", table);
                passFailed = true;
                passNote ??= $"{table}: {ex.Message}";
            }
        }

        /* Compact per-cycle files into monthly parquet before refreshing views. The refresh runs even when
           compaction throws (#4720): a compaction that got part way may already have swapped some months, and
           a view whose glob matches nothing fails every read of that table until the next hourly run. */
        try
        {
            if (cancellationToken.IsCancellationRequested)
            {
                complete = false;
                passNote ??= "Stopped: Lite was shutting down.";
            }
            else if (!CompactParquetFiles(cancellationToken: cancellationToken))
            {
                complete = false;
                passNote ??= cancellationToken.IsCancellationRequested
                    ? "Stopped: Lite was shutting down during compaction. The next pass continues it."
                    : "Compaction did not finish. The next pass continues it.";
            }
        }
        finally
        {
            /* Refresh archive views outside write lock — view creation is fast and safe. Skipped when the pass
               left the archive's files as it found them (#5377); a file promoted or swapped by a pass that then
               failed counts as a change, so the partial-failure paths still rebuild. */
            if (promotedAnyFile || !SnapshotArchiveFiles().SequenceEqual(archiveBefore, StringComparer.Ordinal))
            {
                /* Each export and merge above moved the rows number of its own table (#13953). */
                await _duckDb.RefreshArchiveViewsAfterPassAsync();
            }
        }

        /* #9994: the derived newest-row files follow the archive's files, after compaction has settled them. Run below, once
           s_archiveLock and IsArchiving are released: the first pass after an upgrade reads every Query Store archive file. */
        reconcileDerivedFiles = true;

        History?.Record(new StoreHousekeepingEvent(
            DateTime.UtcNow, StoreHousekeepingHistory.KindArchive,
            passFailed ? StoreHousekeepingHistory.OutcomeFailed
                : complete ? StoreHousekeepingHistory.OutcomeOk : StoreHousekeepingHistory.OutcomeIncomplete,
            Rows: archivedRows, Files: archivedFiles, UsedMb: usedMbAtStart,
            Message: passNote ?? (complete ? null : "Some tables were skipped and are retried soon.")));
        }
        finally
        {
            IsArchiving = false;
            s_archiveLock.Release();
        }

        if (reconcileDerivedFiles)
        {
            await ReconcileQueryStoreDerivedFilesAsync(cancellationToken);
        }

        return complete;
    }

    /* The archive's membership as the views see it (#5377): every file their *_table.parquet globs match, with its
       size and write time so a file swapped under the same name differs too. Sorted, so two snapshots compare
       element by element. */
    private List<string> SnapshotArchiveFiles()
    {
        var snapshot = new List<string>();
        if (!Directory.Exists(_archivePath))
        {
            return snapshot;
        }

        foreach (var path in Directory.GetFiles(_archivePath, "*.parquet"))
        {
            try
            {
                var info = new FileInfo(path);
                snapshot.Add($"{info.Name}|{info.Length}|{info.LastWriteTimeUtc.Ticks}");
            }
            catch (IOException)
            {
                /* Gone between the listing and the stat: a change in itself, and the next snapshot will not list it. */
                snapshot.Add($"{Path.GetFileName(path)}|gone");
            }
        }

        snapshot.Sort(StringComparer.Ordinal);
        return snapshot;
    }

    /* The DELETE of a periodic export, under the write lock: it modifies table data and the next CHECKPOINT
       reorganizes the file, so readers must not be mid-query when that happens. Returns the rows deleted.
       The export itself calls the Core form below, with its promote under the same lock (#4824); this one is for
       a caller with no promote to keep it with, the recovery of an interrupted export. */
    private async Task<int> DeleteArchivedRowsAsync(string table, string timeColumn, DateTime cutoff, bool unbounded = false)
    {
        /* unbounded: the reset's recovery waits as long as the reset's own locks do (#5731). */
        using (_duckDb.AcquireWriteLock(unbounded ? null : WriteLockBudget))
        {
            var deleted = await DeleteArchivedRowsCoreAsync(table, timeColumn, cutoff);
            await RefreshViewAfterDeleteCoreAsync(table);
            return deleted;
        }
    }

    /* #13367: a table's first file, or its first of a name shape, matches no pattern in its view, so the view is rebuilt before the
       write lock goes. After the DELETE, because a failed DELETE removes the file, and a pattern that matches nothing fails every read.
       A failure is only logged: the rows are safely in the file, and the end of the pass rebuilds every view. */
    private async Task RefreshViewAfterDeleteCoreAsync(string table)
    {
        try
        {
            await _duckDb.RefreshArchiveViewIfStaleCoreAsync(table);
        }
        catch (Exception ex) when (ex is not SimulatedKillException)
        {
            _logger?.LogError(ex, "Could not rebuild the archive view of {Table} after archiving it; the end of the pass rebuilds it", table);
        }
    }

    /* The body of DeleteArchivedRowsAsync, for a caller that already holds the write lock (#4824). A view reads
       a promoted parquet file through its glob at once, so the export takes the lock before it promotes its file
       and keeps it through this DELETE: released in between, a reader would count the rows in the table and in
       the file. The lock does not nest, so this takes none of its own. */
    private async Task<int> DeleteArchivedRowsCoreAsync(string table, string timeColumn, DateTime cutoff)
    {
        using var writeConnection = _duckDb.CreateConnection();
        await writeConnection.OpenAsync();

        using var deleteCmd = writeConnection.CreateCommand();
        deleteCmd.CommandText = $"DELETE FROM {table} WHERE {timeColumn} < $1";
        deleteCmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        var deleted = await deleteCmd.ExecuteNonQueryAsync();

        /* #9994 part 2: a key whose newest row is older than the cutoff has all its hot rows archived, so it leaves the newest-row table.
           A key with a row at or after the cutoff keeps its row. A leftover row is harmless until retention ages the archive out, so a
           failure is logged and the next archive pass runs the same DELETE again. */
        if (string.Equals(table, "query_store_stats", StringComparison.Ordinal))
        {
            try
            {
                QueryStoreIntervalNewest.DeleteBefore(writeConnection, cutoff);
            }
            catch (DuckDBException ex)
            {
                _logger?.LogWarning("Query Store newest-row cleanup after archiving failed; the next archive pass retries: {Error}", ex.Message);
            }
        }

        /* A live table just lost rows, so cached archive answers are invalid until re-read. Only when rows went:
           a no-op DELETE changes nothing a cached answer depends on. Still inside the caller's write lock. */
        if (deleted > 0)
            _duckDb.BumpArchiveViewGeneration(table);

        /* #9241: rows of a table whose query text lives in the dimension just left the hot store, so a text no hot row references
           any more can go. Only here, under the write lock the caller holds: a collector's batch that reuses a digest is
           excluded by the dimension's own semaphore, which the cleanup takes. A failure never fails the archive. */
        if (deleted > 0 && LiteTextDimensions.IsDiverted(table))
        {
            TextDimensionWriter.TryRemoveUnreferenced(writeConnection, _logger, $"archiving {table}");
        }

        return deleted;
    }

    /* Whether the merged temps hold as many rows as the files they replace (#13953). False when a file cannot be read. */
    private bool MergeKeptEveryRow(IEnumerable<string> inputs, IEnumerable<string> outputs)
    {
        try
        {
            return ParquetCompaction.RowCount(inputs) == ParquetCompaction.RowCount(outputs);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Could not count the rows of a merge; the table's kept archive answers are read again");
            return false;
        }
    }

    /// <summary>
    /// Held while an import puts one file in place, and while a swap checks its inputs and replaces them (#13953). An import does not wait
    /// for the store's write lock for every file (#12743), so that lock does not keep it out of a swap. Taken inside the write lock, never around it.
    /// </summary>
    internal static readonly object PlacementGate = new();

    /* What tells a file from another one put in its place under the same name. */
    private static (string Path, long Length, DateTime WrittenUtc) FileMark(string path)
    {
        var file = new FileInfo(path);
        return file.Exists ? (path, file.Length, file.LastWriteTimeUtc) : (path, -1, default);
    }

    private string PendingArchivePath(string table) => Path.Combine(_archivePath, table + PendingArchiveSuffix);

    /* Written whole beside the journal and then renamed into place, so a reader never sees a partial journal. */
    private void WritePendingArchive(string table, DateTime cutoff, string parquetFileName)
    {
        var journalPath = PendingArchivePath(table);
        var tempPath = journalPath + ".tmp";
        File.WriteAllLines(tempPath,
        [
            $"cutoff|{cutoff.ToString("O", CultureInfo.InvariantCulture)}",
            $"file|{parquetFileName}"
        ]);
        File.Move(tempPath, journalPath, overwrite: true);
    }

    private void TryDeletePendingArchive(string table)
    {
        try
        {
            File.Delete(PendingArchivePath(table));
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Could not remove the archive journal for {Table}; the next run finishes it", table);
        }
    }

    /* The file names the live .archive-pending journals name. A journal that cannot be read names nothing. */
    private HashSet<string> PendingArchiveFileNames()
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var journalPath in Directory.GetFiles(_archivePath, "*" + PendingArchiveSuffix))
        {
            try
            {
                if (ReadPendingArchive(journalPath) is { } pending)
                {
                    names.Add(pending.FileName);
                }
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Could not read the archive journal {Journal}; compaction goes on without it", Path.GetFileName(journalPath));
            }
        }

        return names;
    }

    /* Null for a journal without a readable cutoff and file name (a truncated or foreign file). */
    private static (DateTime Cutoff, string FileName)? ReadPendingArchive(string journalPath)
    {
        DateTime? cutoff = null;
        string? fileName = null;
        foreach (var line in File.ReadAllLines(journalPath))
        {
            var parts = line.Split('|');
            if (parts.Length != 2)
            {
                continue;
            }

            if (parts[0] == "cutoff" && DateTime.TryParse(parts[1], CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed))
            {
                cutoff = parsed;
            }
            else if (parts[0] == "file")
            {
                /* A name only: a journal must not point outside the archive folder. */
                fileName = Path.GetFileName(parts[1]);
            }
        }

        return cutoff is null || string.IsNullOrEmpty(fileName) ? null : (cutoff.Value, fileName);
    }

    /// <summary>
    /// True when a journal or a reset marker of an archive run that did not finish is in the archive folder (#13367). Until it is
    /// resolved, reads can count rows twice or miss a merged period.
    /// </summary>
    internal bool HasUnfinishedArchiveWork =>
        Directory.Exists(_archivePath)
        && (File.Exists(ResetMarkerPath)
            || Directory.EnumerateFiles(_archivePath, "*" + PendingArchiveSuffix).Any()
            || Directory.EnumerateFiles(_archivePath, "*" + SwapJournalSuffix).Any());

    /// <summary>
    /// Finishes what a killed run left, before the first reads of a start (#13367). It exports and merges nothing: the work is deletes,
    /// renames and one view rebuild. Never throws: what it could not finish makes the first scheduled pass due at once.
    /// </summary>
    internal async Task RepairUnfinishedWorkAtStartupAsync()
    {
        if (!await s_archiveLock.WaitAsync(TimeSpan.Zero, CancellationToken.None))
        {
            return;
        }

        try
        {
            if (!HasUnfinishedArchiveWork) return;

            await RemoveUnfinishedResetExportsAndRefreshViewsAsync();
            await RecoverInterruptedArchiveWorkAsync();
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not finish the interrupted archive work at startup; the first archive pass retries");
        }
        finally
        {
            s_archiveLock.Release();
        }
    }

    /// <summary>
    /// Finishes or discards what an earlier run left half done, before anything is exported, compacted or deleted.
    /// Called first by every such entry point, after the reset-export cleanup (#4720).
    /// </summary>
    /// <param name="unbounded">True for <c>ArchiveAllAndResetAsync</c> (#5731): a journal left behind would export its
    /// rows twice. The scheduled pass waits <see cref="WriteLockBudget"/> and re-checks the journal.</param>
    private async Task RecoverInterruptedArchiveWorkAsync(bool unbounded = false)
    {
        if (!Directory.Exists(_archivePath))
        {
            return;
        }

        await RecoverPendingArchivesAsync(unbounded);

        /* After the swap journals are replayed: a journal the replay could not finish still names temps it needs. */
        ReplayCompactionSwapJournals(unbounded);
        RemoveStaleTempFiles();
    }

    /// <summary>
    /// Deletes the <c>.tmp</c> files left by a process killed inside a COPY (export, compaction merge) or while writing a journal (#4720),
    /// and an import's <c>.importing</c> copy (#12743). A <c>.tmp</c> that a swap journal still names is kept: an undo that could not finish
    /// needs it and it may hold rows that exist nowhere else. Runs under the process-wide archive lock, so none of this process's
    /// exports or merges has a <c>.tmp</c> open.
    /// </summary>
    private void RemoveStaleTempFiles()
    {
        var named = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        try
        {
            foreach (var journalPath in Directory.GetFiles(_archivePath, "*" + SwapJournalSuffix))
            {
                var swap = ReadSwapJournal(journalPath.Replace("\\", "/"));
                if (swap is null)
                {
                    continue;
                }

                foreach (var (_, tempPath, _) in swap.Outputs)
                {
                    named.Add(Path.GetFileName(tempPath));
                }
            }
        }
        catch (Exception ex)
        {
            /* A journal that cannot be read may name any temp, so none is deleted until it can. */
            _logger?.LogWarning(ex, "Could not read a compaction swap journal; the leftover .tmp files stay until the next run");
            return;
        }

        var removed = 0;
        foreach (var path in Directory.GetFiles(_archivePath, "*.tmp").Concat(Directory.GetFiles(_archivePath, "*" + DataImportService.StagedCopySuffix)))
        {
            var name = Path.GetFileName(path);

            /* The three-letter pattern also matches longer extensions that start with it on Windows. A data import's staged copy is kept while it runs (#12743). */
            var leftover = name.EndsWith(".tmp", StringComparison.OrdinalIgnoreCase) || name.EndsWith(DataImportService.StagedCopySuffix, StringComparison.OrdinalIgnoreCase);
            if (!leftover || named.Contains(name) || DataImportService.IsStaging(path))
            {
                continue;
            }

            try
            {
                File.Delete(path);
                removed++;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger?.LogWarning("Could not delete the leftover {File}; it is removed by a later run: {Message}", name, ex.Message);
            }
        }

        if (removed > 0)
        {
            _logger?.LogInformation("Removed {Count} partial .tmp or .importing file(s) that an interrupted run left in the archive folder", removed);
        }
    }

    /// <summary>
    /// One journal per table whose periodic export did not finish. If its parquet file exists the promote happened, so the rows are in
    /// the file and this run deletes them from the table (a second DELETE is harmless). If not, the rows are still only in the table.
    /// Either way the journal goes, so the export below neither repeats an archived table nor loses one.
    /// </summary>
    private async Task RecoverPendingArchivesAsync(bool unbounded)
    {
        foreach (var journalPath in Directory.GetFiles(_archivePath, "*" + PendingArchiveSuffix).Order(StringComparer.Ordinal))
        {
            var journalName = Path.GetFileName(journalPath);
            var table = journalName[..^PendingArchiveSuffix.Length];
            try
            {
                var timeColumn = ArchivableTables.FirstOrDefault(t => t.Table == table).TimeColumn;
                var pending = ReadPendingArchive(journalPath);
                if (timeColumn is null || pending is null)
                {
                    _logger?.LogWarning("Removing {Journal}: it does not name an archivable table and a cutoff", journalName);
                    File.Delete(journalPath);
                    continue;
                }

                var (cutoff, fileName) = pending.Value;
                if (File.Exists(Path.Combine(_archivePath, fileName)))
                {
                    var deleted = await DeleteArchivedRowsAsync(table, timeColumn, cutoff, unbounded);
                    File.Delete(journalPath);
                    _logger?.LogInformation(
                        "Recovered the interrupted archive of {Table}: {File} was already written, so {Count} row(s) older than {Cutoff:o} were deleted from the table",
                        table, fileName, deleted, cutoff);
                }
                else
                {
                    File.Delete(journalPath);
                    _logger?.LogInformation(
                        "Recovered the interrupted archive of {Table}: {File} was never written, so nothing was deleted (cutoff {Cutoff:o}, 0 rows)",
                        table, fileName, cutoff);
                }
            }
            catch (StoreLockTimeoutException ex)
            {
                /* #5731: the write lock was not free within the budget. The journal stays, the table is skipped
                   by the export below (which reports an incomplete pass), and the next pass finishes it. */
                _logger?.LogInformation("Recovery of the interrupted archive journal {Journal} deferred: {Message} {Table} is skipped until the next pass", journalName, ex.Message, table);
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Could not recover the interrupted archive journal {Journal}; {Table} is skipped until it can be", journalName, table);
            }
        }
    }

    /// <summary>
    /// Exports <paramref name="table"/>'s rows older than <paramref name="cutoff"/> to <paramref name="tempPath"/> and
    /// returns the count. 0 writes no file (#5691).
    /// <para>One read hold over a whole COPY can outlast <see cref="WriteLockBudget"/> and make queued writes give up,
    /// so large tables are exported one time slice per <see cref="ExportReadHoldTarget"/> hold and merged outside the
    /// lock.</para>
    /// </summary>
    private async Task<long> ExportTableAsync(string table, string timeColumn, DateTime cutoff, string tempPath)
    {
        var sliceRows = SliceRowsFor(table);
        var slice = 0;
        long total;
        DateTime oldest;
        DateTime newest;

        /* The first hold counts, and exports too when the rows fit: the hourly pass finds about an hour of rows per
           table, so it still takes one hold per table. */
        using (_duckDb.AcquireReadLock())
        {
            ExportReadHoldForTests?.Invoke(table, slice, true);
            try
            {
                using var connection = _duckDb.CreateConnection();
                await connection.OpenAsync(CancellationToken.None);
                var started = Stopwatch.GetTimestamp();

                (total, oldest, newest) = await CountAndSpanBeforeCutoffAsync(connection, table, timeColumn, cutoff);
                if (total == 0)
                {
                    return 0;
                }

                if (total <= sliceRows)
                {
                    await ExportRangeAsync(connection, table, timeColumn, lower: null, cutoff, tempPath);
                    RecordExportRate(table, total, Stopwatch.GetElapsedTime(started));
                    return total;
                }
            }
            finally
            {
                ExportReadHoldForTests?.Invoke(table, slice, false);
            }
        }

        /* Too many rows for one hold: cut [oldest, newest] into time slices sized for sliceRows each, assuming the rows
           are spread evenly over it, then resize each next slice from how long the last hold took. The first slice has no
           lower bound and the last ends at the cutoff, so together they cover exactly the rows the DELETE removes. */
        var range = newest - oldest + TimeSpan.FromTicks(1);
        var minWidth = TimeSpan.FromTicks(Math.Max(range.Ticks / MaxExportSlices, TimeSpan.TicksPerMillisecond));
        var width = TimeSpan.FromTicks(Math.Max((long)(range.Ticks * ((double)sliceRows / total)), minWidth.Ticks));
        var slicePaths = new List<string>();
        long exported = 0;
        DateTime? lower = null;
        var upper = oldest;

        try
        {
            while (true)
            {
                slice++;
                upper += width;
                var last = upper > newest || upper >= cutoff;
                if (last)
                {
                    upper = cutoff;
                }

                var slicePath = $"{tempPath}.{slice:D3}.tmp";
                long rows;
                TimeSpan held;
                using (_duckDb.AcquireReadLock())
                {
                    ExportReadHoldForTests?.Invoke(table, slice, true);
                    try
                    {
                        using var connection = _duckDb.CreateConnection();
                        await connection.OpenAsync(CancellationToken.None);
                        var started = Stopwatch.GetTimestamp();

                        rows = await CountRangeAsync(connection, table, timeColumn, lower, upper);
                        if (rows > 0)
                        {
                            await ExportRangeAsync(connection, table, timeColumn, lower, upper, slicePath);
                            slicePaths.Add(slicePath);
                        }

                        held = Stopwatch.GetElapsedTime(started);
                    }
                    finally
                    {
                        ExportReadHoldForTests?.Invoke(table, slice, false);
                    }
                }

                exported += rows;
                if (rows > 0)
                {
                    RecordExportRate(table, rows, held);
                }

                if (last)
                {
                    break;
                }

                /* Aim the next hold at the target, moving the width at most fourfold either way per slice. */
                if (held > TimeSpan.Zero)
                {
                    var factor = Math.Clamp(ExportReadHoldTarget / held, 0.25, 4.0);
                    width = TimeSpan.FromTicks(Math.Max((long)(width.Ticks * factor), minWidth.Ticks));
                }

                lower = upper;
            }

            if (exported == 0)
            {
                return 0;
            }

            if (slicePaths.Count == 1)
            {
                File.Move(slicePaths[0], tempPath);
            }
            else
            {
                MergeExportSlices(table, slicePaths, tempPath);
            }

            return exported;
        }
        catch
        {
            try { File.Delete(tempPath); } catch { /* best effort */ }
            throw;
        }
        finally
        {
            foreach (var path in slicePaths)
            {
                try { File.Delete(path); } catch { /* best effort */ }
            }
        }
    }

    /* #5691: rows for a table's first hold: its measured rate times the target, or the seed before any rate. */
    private long SliceRowsFor(string table) =>
        _exportRowsPerSecond.TryGetValue(table, out var rate)
            ? Math.Max(1, (long)(rate * ExportReadHoldTarget.TotalSeconds))
            : ExportSeedSliceRows;

    /* A hold shorter than a tenth of the target is mostly the fixed cost of opening and writing a file, so its rate
       says only "fast", not how fast; it does not replace the estimate. */
    private void RecordExportRate(string table, long rows, TimeSpan held)
    {
        if (held < ExportReadHoldTarget / 10)
        {
            return;
        }

        _exportRowsPerSecond[table] = rows / held.TotalSeconds;
    }

    private static async Task<(long Count, DateTime Oldest, DateTime Newest)> CountAndSpanBeforeCutoffAsync(
        DuckDBConnection connection, string table, string timeColumn, DateTime cutoff)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*), MIN({timeColumn}), MAX({timeColumn}) FROM {table} WHERE {timeColumn} < $1";
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        using var reader = await cmd.ExecuteReaderAsync();
        await reader.ReadAsync();
        var count = Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture);
        return count == 0 ? (0, cutoff, cutoff) : (count, reader.GetDateTime(1), reader.GetDateTime(2));
    }

    private static async Task<long> CountRangeAsync(
        DuckDBConnection connection, string table, string timeColumn, DateTime? lower, DateTime upper)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM {table} WHERE {RangePredicate(timeColumn, lower)}";
        AddRangeParameters(cmd, lower, upper);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(), CultureInfo.InvariantCulture);
    }

    /* The rows the DELETE would remove, counted under its write lock (#5691). */
    private async Task<long> CountRowsBeforeCutoffAsync(string table, string timeColumn, DateTime cutoff)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        return await CountRangeAsync(connection, table, timeColumn, lower: null, cutoff);
    }

    /* A dismissal updates a row and leaves the count alone, so the file would bring the alert back (#13377). */
    private async Task<bool> DismissalsChangedAsync(DateTime cutoff, string exportPath)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"
SELECT (SELECT COUNT(*) FROM {UngatedArchivableTable} WHERE alert_time < $1 AND dismissed)
    <> (SELECT COUNT(*) FROM read_parquet('{EscapeSqlPath(exportPath)}') WHERE dismissed)";
        cmd.Parameters.Add(new DuckDBParameter { Value = cutoff });
        return (bool)(await cmd.ExecuteScalarAsync())!;
    }

    /* $1 is the exclusive upper bound, $2 the inclusive lower one when there is one. */
    private static string RangePredicate(string timeColumn, DateTime? lower) =>
        lower is null ? $"{timeColumn} < $1" : $"{timeColumn} < $1 AND {timeColumn} >= $2";

    private static void AddRangeParameters(DuckDBCommand cmd, DateTime? lower, DateTime upper)
    {
        cmd.Parameters.Add(new DuckDBParameter { Value = upper });
        if (lower is not null)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = lower.Value });
        }
    }

    private static async Task ExportRangeAsync(
        DuckDBConnection connection, string table, string timeColumn, DateTime? lower, DateTime upper, string filePath)
    {
        /* DuckDB keeps the partial file when a COPY fails partway through its query, and nothing after a failed
           export would remove it: the hourly retry would add another partial file each time. */
        try
        {
            await WithRaisedCopyMemoryLimit(connection, async () =>
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $@"
COPY (
    SELECT * FROM {LiteTextDimensions.HotSource(table)} WHERE {RangePredicate(timeColumn, lower)}
) TO '{EscapeSqlPath(filePath)}' ({ParquetCompaction.ArchiveCopyOptions})";
                AddRangeParameters(cmd, lower, upper);
                await cmd.ExecuteNonQueryAsync();
            });
        }
        catch
        {
            try { File.Delete(filePath); } catch { /* best effort */ }
            throw;
        }
    }

    /* #5691: the sliced export's merge settings and COPY: compaction's memory cap, thread count and row-group options
       for the table, and every column. A test pins both against ParquetCompaction. */
    internal static string BuildExportSliceMergePragma(string table, string spillDirSql) =>
        ParquetCompaction.BuildPragma(ParquetCompaction.DefaultMemoryLimit, ParquetCompaction.ThreadsFor(table), spillDirSql);

    internal static string BuildExportSliceMergeCopy(string table, IEnumerable<string> slicePaths, string outputPath)
    {
        var pathList = string.Join(", ", slicePaths.Select(p => $"'{EscapeSqlPath(p.Replace("\\", "/"))}'"));
        return $"COPY (SELECT * FROM read_parquet([{pathList}])) TO '{EscapeSqlPath(outputPath)}' ({ParquetCompaction.BuildArchiveCopyOptions(ParquetCompaction.ArchiveRowGroupSize, ParquetCompaction.RowGroupBytesFor(table))})";
    }
    /* #5691: joins a sliced export's files into the one file the pass promotes, on an in-memory DuckDB of its own, so
       it holds no store lock. Compaction's settings for the table (ParquetCompaction.BuildPragma, ThreadsFor and
       RowGroupBytesFor), but every column: a sliced table is by construction one that did not fit a hold, which for the
       plan-heavy tables means far more than the input #5393 measured running out of memory without the row-group byte
       bound (ParquetCompaction.cs, the DailyBatchInputBytes measurements), so the bound and one thread are what keep this
       merge under the cap. DuckDB takes ROW_GROUP_SIZE_BYTES only with preserve_insertion_order = false, so this file
       has compaction's shape, not the archiver's: row groups that mix times, and for the plan-heavy tables 32 MiB groups
       written on one thread. It prunes like a compacted file until the next compaction pass rewrites it; the memory
       bound wins over read pruning on the one file that did not fit a hold. */
    private void MergeExportSlices(string table, List<string> slicePaths, string outputPath)
    {
        var spillDir = Path.Combine(_archivePath, "duckdb_tmp");
        Directory.CreateDirectory(spillDir);

        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using (var pragma = connection.CreateCommand())
        {
            pragma.CommandText = BuildExportSliceMergePragma(table, spillDir.Replace("\\", "/"));
            pragma.ExecuteNonQuery();
        }

        using var cmd = connection.CreateCommand();
        cmd.CommandText = BuildExportSliceMergeCopy(table, slicePaths, outputPath);
        cmd.ExecuteNonQuery();
    }

    private static string EscapeSqlPath(string path) => DuckDbInitializer.EscapeSqlPath(path);

    /* Resting and COPY memory_limit values for the main DuckDB connection.
       The resting value is also set in DuckDbInitializer.ConnectionString so
       newly-opened connections start at the resting cap; the COPY value is
       applied transiently around parquet COPY operations and restored after.
       See WithRaisedCopyMemoryLimit and the comment block on ConnectionString. */
    private static string MainConnectionRestingMemoryLimit => DuckDbInitializer.MainConnectionMemoryLimit;

    /// <summary>
    /// The COPY value: 4 GB, or the user's setting (#5457) when that is larger. It must never land below the
    /// resting value, or the "raise" would lower the limit.
    /// </summary>
    internal static string MainConnectionCopyMemoryLimit =>
        $"{Math.Max(4, DuckDbInitializer.ConfiguredMemoryLimitGb)}GB";

    /// <summary>
    /// Runs <paramref name="action"/> with memory_limit raised to <see cref="MainConnectionCopyMemoryLimit"/>, then
    /// restores <see cref="MainConnectionRestingMemoryLimit"/>. For parquet COPY on the main connection (#933):
    /// DuckDB pre-reserves ~99% of memory_limit, and 1GB broke compaction (#942, #952). The limit is instance-level.
    /// <para>Internal for tests. The #1912 / #5653 slice repair runs on its own instance instead.</para>
    /// </summary>
    internal static async Task WithRaisedCopyMemoryLimit(DuckDBConnection connection, Func<Task> action)
    {
        using (var raiseCmd = connection.CreateCommand())
        {
            raiseCmd.CommandText = $"SET memory_limit = '{MainConnectionCopyMemoryLimit}'";
            await raiseCmd.ExecuteNonQueryAsync();
        }

        try
        {
            await action();
        }
        finally
        {
            try
            {
                using var restoreCmd = connection.CreateCommand();
                restoreCmd.CommandText = $"SET memory_limit = '{MainConnectionRestingMemoryLimit}'";
                await restoreCmd.ExecuteNonQueryAsync();
            }
            catch
            {
                /* Best-effort restore. If this fails the connection is in a bad
                   state and will be disposed by the caller's `using` shortly. */
            }
        }
    }

    /// <summary>
    /// Finishes or undoes every compaction swap an earlier run left behind. Returns the input files that swaps folded into their outputs
    /// but could not delete, and the groups whose swap could not be resolved. With any journal to resolve, the resolving and the
    /// archive-view rebuild after it run under one write lock, with none no lock is taken (#4720).
    /// </summary>
    private (HashSet<string> AlreadyFolded, HashSet<(string Month, string Table)> UnresolvedGroups, bool LockTimedOut) ReplayCompactionSwapJournals(bool unbounded = false)
    {
        /* Finish or undo any swap a previous run left behind (a crash, a kill, or a file it could not delete)
           before grouping, so this run starts from a consistent set of files. Inputs that an earlier swap
           folded into its outputs but could not delete are already counted in those outputs: they stay out
           of this run's merge, and the groups whose swap could not be resolved stay untouched. */
        var alreadyFolded = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var unresolvedGroups = new HashSet<(string Month, string Table)>();

        /* Almost every run finds no journal: return before taking a lock the run does not need. */
        var journalPaths = Directory.GetFiles(_archivePath, "*" + SwapJournalSuffix);
        if (journalPaths.Length == 0)
        {
            return (alreadyFolded, unresolvedGroups, false);
        }

        /* Finishing a swap deletes the files the views read and undoing one moves them, so a reader in between
           finds the same missing rows or empty glob that the per-group swap in CompactParquetFiles explains
           (#4720). The lock is held to the end of the method, past the rebuild below, so no reader gets in
           between the two. */
        IDisposable acquired;
        try
        {
            acquired = _duckDb.AcquireWriteLock(unbounded ? null : WriteLockBudget);
        }
        catch (StoreLockTimeoutException ex)
        {
            /* #5731: nothing was resolved, so every journal's month (or day) stays out of this run's merge, exactly
               as a journal that could not be finished does, and the next pass replays them. */
            foreach (var journalPath in journalPaths)
            {
                var m = s_swapJournalName.Match(Path.GetFileName(journalPath));
                if (m.Success)
                {
                    unresolvedGroups.Add((m.Groups[1].Value, m.Groups[2].Value));
                }
            }

            _logger?.LogInformation("Resolving {Count} compaction swap journal(s) deferred: {Message} Their groups are left as they are and the next pass retries", journalPaths.Length, ex.Message);
            return (alreadyFolded, unresolvedGroups, true);
        }

        using var writeLock = acquired;
        foreach (var journalPath in journalPaths)
        {
            var journalName = Path.GetFileName(journalPath);
            try
            {
                var swap = ReadSwapJournal(journalPath.Replace("\\", "/"));
                if (swap is null)
                {
                    File.Delete(journalPath);
                    continue;
                }

                _logger?.LogWarning("Resolving the compaction swap {Journal} that an earlier run did not finish", journalName);
                foreach (var leftover in ResolveCompactionSwap(swap))
                {
                    alreadyFolded.Add(Path.GetFileName(leftover));
                }
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Could not resolve the compaction swap {Journal}; its month (or day) is left as it is until the next run", journalName);
            }

            /* A journal still present, resolved or not, keeps its month (or day) out of this run's merge: a new swap
               for the month (or day) would write over the journal and forget the files it still has to delete. */
            if (File.Exists(journalPath))
            {
                /* The group's period is a month (6 digits) or, for a table merged per day, a day (8 digits). */
                var m = s_swapJournalName.Match(journalName);
                if (m.Success)
                {
                    unresolvedGroups.Add((m.Groups[1].Value, m.Groups[2].Value));
                }
            }
        }

        AfterCompactionReplayForTests?.Invoke();

        /* Core, not CreateArchiveViewsAsync: this thread holds the write lock and the lock does not nest.
           A failed rebuild is logged, not thrown: the caller still needs the sets built above, and the run
           rebuilds the views again before it ends. */
        try
        {
            _duckDb.CreateArchiveViewsCoreAsync().GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Could not rebuild the archive views after resolving the compaction swaps; the rebuild at the end of the run covers them");
        }

        return (alreadyFolded, unresolvedGroups, false);
    }

    /// <summary>
    /// Compacts per-cycle parquet files into monthly files, or daily files (and _ptNNN parts) for
    /// <see cref="ParquetCompaction.IsDailyTable"/> tables.
    /// <para>#5731: false when the write lock was not free within <see cref="WriteLockBudget"/>. That group is left for
    /// the next pass.</para>
    /// <para>#9188: <paramref name="cancellationToken"/> is the shutdown, checked before each group and batch, never
    /// inside a merge. A cancelled run drops its temp files, keeps the inputs and returns false.
    /// <paramref name="reportIdle"/> also logs a run with nothing to merge.</para>
    /// </summary>
    internal bool CompactParquetFiles(bool reportIdle = false, CancellationToken cancellationToken = default)
    {
        if (!Directory.Exists(_archivePath))
        {
            return true;
        }

        /* One history row per pass that merged, re-cut or failed (#9422). The memory samplers run for the pass and stop
           with it (#9424). Recording is best effort and never changes what the pass returns or throws. */
        var stats = new CompactionPassStats();
        var clock = Stopwatch.StartNew();
        using var workingSet = new PeakWorkingSetSampler();
        try
        {
            var complete = CompactParquetFilesCore(reportIdle, stats, cancellationToken);
            RecordCompactionPass(stats, clock, workingSet, complete ? null : "incomplete", null);
            return complete;
        }
        catch (Exception ex)
        {
            stats.FirstError ??= ex.Message;
            RecordCompactionPass(stats, clock, workingSet, "failed", ex.Message);
            throw;
        }
    }

    private void RecordCompactionPass(CompactionPassStats stats, Stopwatch clock, PeakWorkingSetSampler workingSet, string? state, string? error)
    {
        try
        {
            if (History is null || !stats.DidWork)
            {
                return;
            }

            var seconds = clock.Elapsed.TotalSeconds;
            var outcome = stats.FailedGroups > 0 || error is not null
                ? StoreHousekeepingHistory.OutcomeFailed
                : stats.Incomplete || state == "incomplete" || stats.FirstError is not null
                    ? StoreHousekeepingHistory.OutcomeIncomplete : StoreHousekeepingHistory.OutcomeOk;
            History.Record(new StoreHousekeepingEvent(
                DateTime.UtcNow, StoreHousekeepingHistory.KindCompaction, outcome,
                Files: stats.FilesOut + stats.FilesRecut,
                Message: stats.FirstError,
                Compaction: stats.ToDetail(seconds, workingSet.Stop())));
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Could not record the compaction history entry");
        }
    }

    private bool CompactParquetFilesCore(bool reportIdle, CompactionPassStats stats, CancellationToken cancellationToken)
    {

        var runClock = Stopwatch.StartNew();
        var cancelled = false;
        var failedGroups = 0;

        var (alreadyFolded, unresolvedGroups, journalReplayDeferred) = ReplayCompactionSwapJournals();
        var lockTimeouts = journalReplayDeferred ? 1 : 0;
        var changedGroups = 0;

        /* A file a live .archive-pending journal names is not compacted. The journal means the run that wrote the
           file died before it deleted the archived rows, and recovery finishes that DELETE only while the file
           is still there: a per-cycle file folded into a day (or month) file and removed first would read as
           "never written", the rows would stay in the table and be exported a second time, and the archive
           would hold them twice (#5393). */
        var pendingArchiveFiles = PendingArchiveFileNames();
        var unfinishedResetFiles = UnfinishedResetFileNames();

        var allFiles = Directory.GetFiles(_archivePath, "*.parquet")
            .Select(f => Path.GetFileName(f))
            .Where(f => !alreadyFolded.Contains(f) && !pendingArchiveFiles.Contains(f) && !unfinishedResetFiles.Contains(f))
            .ToList();

        /* Group files by (month, table). Recognized formats:
           - YYYYMMDD_HHMM_tablename.parquet  (per-cycle)
           - YYYYMMDD_tablename.parquet        (consolidated daily)
           - YYYY-MM_tablename.parquet         (legacy monthly)
           - all_tablename.parquet             (manual consolidation)
           - YYYYMM_tablename.parquet          (monthly — our target format) */
        var groups = new Dictionary<(string Month, string Table), List<string>>();

        foreach (var file in allFiles)
        {
            var name = Path.GetFileNameWithoutExtension(file);

            string? month = null;
            string? table = null;

            /* YYYYMMDD_HHMM_tablename */
            var m = Regex.Match(name, @"^(\d{8})_\d{4}_(.+)$");
            if (m.Success)
            {
                month = m.Groups[1].Value[..6]; /* YYYYMM */
                table = m.Groups[2].Value;

                /* A table merged per day keeps the whole day as its group key (#5393). */
                if (ParquetCompaction.IsDailyTable(table))
                {
                    month = m.Groups[1].Value;
                }
            }

            /* YYYYMMDD_tablename or YYYYMMDD_tablename_ptNNN of a table merged per day: the day file, and the
               part files it splits into past its batch budget (#5393). Matched before the generic daily form
               below, which would read the part suffix as part of the table name. */
            if (month == null)
            {
                m = Regex.Match(name, @"^(\d{8})_([a-z].+?)(_pt\d{3})?$");
                if (m.Success && ParquetCompaction.IsDailyTable(m.Groups[2].Value))
                {
                    month = m.Groups[1].Value;
                    table = m.Groups[2].Value;
                }
            }

            /* YYYYMMDD_tablename (no HHMM) */
            if (month == null)
            {
                m = Regex.Match(name, @"^(\d{8})_([a-z].+)$");
                if (m.Success)
                {
                    month = m.Groups[1].Value[..6];
                    table = m.Groups[2].Value;
                }
            }

            /* YYYY-MM_tablename (legacy monthly) */
            if (month == null)
            {
                m = Regex.Match(name, @"^(\d{4})-(\d{2})_(.+)$");
                if (m.Success)
                {
                    month = m.Groups[1].Value + m.Groups[2].Value;
                    table = m.Groups[3].Value;
                }
            }

            /* all_tablename (manual consolidation from earlier). Folded into the current month's group, so
               the month's existing file is an input of the same merge rather than a file another group's
               output would silently replace. */
            if (month == null)
            {
                m = Regex.Match(name, @"^all_(.+)$");
                if (m.Success)
                {
                    month = DateTime.UtcNow.ToString("yyyyMM");
                    table = m.Groups[1].Value;
                }
            }

            /* imported_YYYYMM_tablename, or imported_YYYYMM_tablename_ptNNN (imported from a previous
               install). The optional part suffix is matched here and dropped, otherwise it would stay in the
               table name: the group would be "table_ptNNN", its output named after this install's own part
               file of that month, and the local part file replaced by the imported one. It also kept an
               imported query_snapshots part out of the compaction skip below. */
            if (month == null)
            {
                m = Regex.Match(name, @"^imported_(\d{6})_(.+?)(_pt\d{3})?$");
                if (m.Success)
                {
                    month = m.Groups[1].Value;
                    table = m.Groups[2].Value;
                }
            }

            /* imported_YYYYMMDD_HHMM_tablename (imported per-cycle files) */
            if (month == null)
            {
                m = Regex.Match(name, @"^imported_(\d{8})_\d{4}_(.+?)(_pt\d{3})?$");
                if (m.Success)
                {
                    month = m.Groups[1].Value[..6];
                    table = m.Groups[2].Value;
                }
            }

            /* imported_YYYYMMDD_tablename, or imported_YYYYMMDD_tablename_ptNNN: a day file of a table merged per
               day (query_snapshots), imported from a previous install (DataImportService prefixes imported_ to the
               name). Without this it matched no shape and logged "Unrecognized parquet file format" on every pass
               (#5393). Grouped under its month, where the table's compaction skip leaves it alone, like the other
               imported shapes. The per-cycle form above has HHMM after the date, so it never reads as this. */
            if (month == null)
            {
                m = Regex.Match(name, @"^imported_(\d{8})_(.+?)(_pt\d{3})?$");
                if (m.Success)
                {
                    month = m.Groups[1].Value[..6];
                    table = m.Groups[2].Value;
                }
            }

            /* YYYYMM_tablename_ptNNN (multi-part monthly — must match before the
               generic YYYYMM_tablename regex below, otherwise the trailing _ptNNN
               gets captured as part of the table name and groups get split). */
            if (month == null)
            {
                m = Regex.Match(name, @"^(\d{6})_(.+)_pt\d{3}$");
                if (m.Success)
                {
                    month = m.Groups[1].Value;
                    table = m.Groups[2].Value;
                }
            }

            /* YYYYMM_tablename (already monthly — our target format) */
            if (month == null)
            {
                m = Regex.Match(name, @"^(\d{6})_(.+)$");
                if (m.Success)
                {
                    month = m.Groups[1].Value;
                    table = m.Groups[2].Value;
                }
            }

            if (month != null && table != null)
            {
                var key = (month, table);
                if (!groups.TryGetValue(key, out List<string>? value))
                {
                    value = [];
                    groups[key] = value;
                }

                value.Add(file);
            }
            else
            {
                _logger?.LogWarning("Unrecognized parquet file format: {File}", file);
            }
        }

        /* Compact each group that has more than one file (or any non-monthly files).
           Each group gets its own DuckDB connection so memory is fully released between groups. */
        var totalMerged = 0;
        var totalRemoved = 0;
        var viewRebuildFailures = 0;

        /* Spill directory for the in-memory compaction connections. Set per #935
           so DuckDB has somewhere to page if it chooses to. In practice (see #933)
           the parquet COPY path uses allocations that bypass the buffer manager
           and never actually spill — DuckDB's own OOM guide warns about this. We
           keep the dir set for any code path that *can* spill, but memory_limit
           below has to leave real headroom on top of those un-spillable allocs.
           Co-locating with the archive keeps the write on the same volume the
           parquet files already live on. */
        var spillDir = Path.Combine(_archivePath, "duckdb_tmp");
        Directory.CreateDirectory(spillDir);
        var spillDirSql = spillDir.Replace("\\", "/");

        /* Groups this pass could not merge in full for want of free disk space (#5377), reported in ONE warning
           after the loop rather than one per group. */
        var lowSpaceGroups = new List<(string Month, string Table, long NeededBytes, long FreeBytes, long MergedBytes, long ReserveBytes, int HeldBack)>();
        var largestNeedBytes = 0L;

        var compactionClock = Stopwatch.StartNew();
        var dailyMergesStarted = 0;
        var dailyGroupsDeferred = 0;

        foreach (var ((month, table), files) in groups)
        {
            /* A table merged per day (query_snapshots, #5393; query_stats and query_store_stats, #5410) has no monthly merge: its monthly, legacy and
               imported_ files stay as they are and are pruned by retention. Only its day groups go on. */
            if (ParquetCompaction.ShouldSkipCompaction(table, month))
            {
                continue;
            }

            /* If every file in the group is already in final format (YYYYMM_table or YYYYMM_table_ptNNN, or for
               a table merged per day YYYYMMDD_table or YYYYMMDD_table_ptNNN, with or without the imported_
               prefix), there are no new per-cycle files to fold in, so skip. Otherwise a month (or day) that
               legitimately split into N part files (input over the per-batch budget) gets re-read and
               re-written on every archival cycle. */
            if (files.All(IsMergedFileName))
            {
                continue;
            }

            if (unresolvedGroups.Contains((month, table)))
            {
                continue;
            }

            /* #9188: shutdown. Nothing of this group is touched yet, so its files stay as they are. */
            if (cancellationToken.IsCancellationRequested)
            {
                cancelled = true;
                break;
            }

            var batchOutputs = new List<(string TempPath, string FinalPath)>();
            try
            {
                var groupPaths = files
                    .Select(f => Path.Combine(_archivePath, f).Replace("\\", "/"))
                    .ToList();

                /* Sort smallest-first so size-budget batches fill cheaply at first. */
                var sorted = groupPaths
                    .OrderBy(p => new FileInfo(p.Replace("/", "\\")).Length)
                    .ToList();

                /* Bucket files into size-budgeted batches so a single COPY never
                   merges an unbounded amount of data. The budget is ParquetCompaction.BatchInputBytesFor
                   with this service's three settings: a daily table (query_snapshots, query_stats and
                   query_store_stats) takes the daily budget, which is much smaller because query-plan
                   XML expands about 30x on read (#5393, #5410), a monthly table whose merge sorts by
                   server takes the sorted budget (#9258), and every other monthly table takes the
                   default, a fine proxy because they compress mildly (#933). */
                var isDaily = ParquetCompaction.IsDailyTable(table);
                var batchBudget = ParquetCompaction.BatchInputBytesFor(
                    table, CompactionBatchInputBytes, DailyCompactionBatchInputBytes, SortedCompactionBatchInputBytes);
                var batches = ParquetCompaction.BuildSizeBudgetedBatches(sorted, batchBudget);

                /* Merge only what changes, and only what fits (#5377).

                   A batch that holds one file already in its final YYYYMM_table or _ptNNN form is that file
                   alone: the budget gave it a batch of its own because nothing else fits beside it. Merging it
                   would read it and write it back unchanged, so a full month of a wide table (Query Store: 32
                   files, 5.86 GiB in one report) was rewritten in full on EVERY hourly pass to fold in a few
                   MB of new rows. Those files are left where they are.

                   What is left is written to temps that all exist at once, next to the inputs they replace
                   (the swap below removes the inputs only after every temp is in place). A batch whose input
                   would not fit in the free space, with the headroom a merge needs, is held back for a later
                   pass; its files stay as they are, readable, and the pass says so once, below. Batches are
                   disjoint, so any subset of them is a complete merge of its own files. */
                /* A table merged per day also leaves a batch of one alone, whatever the file's name (#5393): a
                   per-cycle file over the small budget is merged by nothing else, and rewriting it alone would
                   only rename it while risking the memory the budget exists to bound. */
                /* A day table that is also sorted by server (query_store_stats) is the exception (#9195): its lone
                   per-cycle file is a size reset's export, which holds the hot table's rows in time order, every
                   server interleaved, so rewriting it sorted is not a rename, it is the one pass that clusters it.
                   Left alone, a day that holds only one export (the common case for a reset every half day) kept
                   row groups that each span every server. A file already in its final YYYYMMDD form still stays. */
                var sortedDaily = isDaily && ParquetCompaction.ServerOrderByFor(table) is not null;
                var wantedBatches = batches
                    .Where(b => !(b.Count == 1 && ((isDaily && !sortedDaily) || IsMergedFileName(Path.GetFileName(b[0])))))
                    .ToList();
                var wantedBytes = wantedBatches.Sum(BatchInputBytes);
                largestNeedBytes = Math.Max(largestNeedBytes, wantedBytes);

                var freeBytes = _duckDb.AvailableFreeBytesProvider(_archivePath);
                /* The database keeps writing while these merges run (WAL, CHECKPOINT growth), so the fit leaves
                   the larger of the flat headroom and the database file's size free, not just 64 MiB. */
                var reserveBytes = DataVolumeSpace.CompactionReserveBytes(_duckDb.DatabasePath);
                var keptBytes = 0L;
                batches = [];
                foreach (var wanted in wantedBatches)
                {
                    var bytes = BatchInputBytes(wanted);
                    if (freeBytes is long free && keptBytes + bytes + reserveBytes > free)
                    {
                        continue;
                    }

                    batches.Add(wanted);
                    keptBytes += bytes;
                }

                if (freeBytes is long observedFree && batches.Count < wantedBatches.Count)
                {
                    lowSpaceGroups.Add((month, table, wantedBytes + reserveBytes, observedFree, keptBytes, reserveBytes, wantedBatches.Count - batches.Count));
                }

                if (batches.Count == 0)
                {
                    continue;
                }

                /* A daily table's merge is slow, so a pass that has spent its time budget on them (a first pass
                   over months of per-cycle files) starts no further one; the rest waits for the next pass. The
                   first merge always starts, so a pass makes progress. */
                if (isDaily)
                {
                    if (dailyMergesStarted > 0 && compactionClock.Elapsed >= DailyCompactionPassBudget)
                    {
                        dailyGroupsDeferred++;
                        continue;
                    }

                    dailyMergesStarted++;
                }

                var sourcePaths = batches.SelectMany(b => b).ToList();
                /* Before the merge reads them: what is put in their place afterwards is not in the temps (#13953). */
                var asRead = sourcePaths.Select(FileMark).ToList();

                /* Plan the output names. With one batch and nothing left beside it we keep the existing
                   YYYYMM_table.parquet name (backward compatible). Otherwise we emit YYYYMM_table_ptNNN.parquet
                   (a daily table's period is a day: YYYYMMDD_table.parquet and its _ptNNN parts),
                   the lowest numbers no file that stays is using; the archive views glob both shapes, so readers
                   see them all. An output may take the name of an input it consumes (a replacing output, which
                   the swap handles); it never takes the name of a file that stays. */
                var staying = groupPaths.Except(sourcePaths, StringComparer.OrdinalIgnoreCase)
                    .Select(p => Path.GetFileName(p))
                    .ToHashSet(StringComparer.OrdinalIgnoreCase);
                var nextPart = 1;
                for (var i = 0; i < batches.Count; i++)
                {
                    string finalName;
                    if (batches.Count == 1 && staying.Count == 0)
                    {
                        finalName = $"{month}_{table}.parquet";
                    }
                    else
                    {
                        do
                        {
                            finalName = $"{month}_{table}_pt{nextPart++:D3}.parquet";
                        }
                        while (staying.Contains(finalName));
                    }

                    var finalPath = Path.Combine(_archivePath, finalName).Replace("\\", "/");
                    batchOutputs.Add((TempPath: finalPath + ".tmp", FinalPath: finalPath));
                }

                /* The re-cut skips this merge's outputs call for (#9407). They are noted only once the swap has put the outputs
                   in place: a swap that fails or is undone leaves the originals, and a file noted before it would stay out of
                   the re-cut for the whole build. */
                var pendingRecutSkips = new List<(RecutSkipReason Reason, string Path)>();

                /* Run each batch's merge into its temp file. If any batch throws,
                   the catch below cleans up all temps and we leave the originals in
                   place for next cycle's retry. */
                for (var i = 0; i < batches.Count; i++)
                {
                    /* #9188: shutdown between batches. The catch below drops the temps merged so far. */
                    cancellationToken.ThrowIfCancellationRequested();

                    /* No threads argument: a sorted merge's first attempt runs on one thread, the unsorted merge and the
                       fallback on ParquetCompaction.ThreadsFor(table) (#9320). */
                    var outputFinalPath = batchOutputs[i].FinalPath;
                    ParquetCompaction.MergeBatchToFile(table, batches[i], batchOutputs[i].TempPath, spillDirSql,
                        memoryLimit: MergeMemoryLimit,
                        rowGroupSize: ParquetCompaction.ServerOrderByFor(table) is null ? null : SortedRowGroupSizeOverride,
                        onMemorySample: stats.NoteDuckDbMemory,
                        onSortedAtSmallGroups: (retryTable, files, error) =>
                        {
                            stats.SortedAtSmallGroupBatches++;
                            /* The output is sorted but in 2,048-row groups: the re-cut below would sort it at the large size
                               and run out of memory again, so it leaves the file alone (#9407). */
                            pendingRecutSkips.Add((RecutSkipReason.MergeSortedAtSmallGroups, outputFinalPath));
                            _logger?.LogWarning(
                                "Compaction of {Table}: the server-ordered merge ran out of memory or temp space at the large row-group size, so this batch of {Files} files is sorted again at {RowGroupRows}-row groups: {Error}",
                                retryTable, files, ParquetCompaction.ArchiveRowGroupSize, error);
                        },
                        onSortFallback: (fallbackTable, files, error) =>
                        {
                            stats.UnsortedFallbackBatches++;
                            /* The output is in the unsorted order at the small size: the re-cut below would sort it again
                               and fall back again, so it leaves the file alone (#9407). */
                            pendingRecutSkips.Add((RecutSkipReason.MergeFellBackUnsorted, outputFinalPath));
                            _logger?.LogWarning(
                                "Compaction of {Table}: the server-ordered merge ran out of memory or temp space even at {RowGroupRows}-row groups, so this batch of {Files} files fell back to the unsorted order: {Error}",
                                fallbackTable, ParquetCompaction.ArchiveRowGroupSize, files, error);
                        });
                    AfterCompactionBatchMergedForTests?.Invoke(i);
                }

                OnCompactionTempsReadyForTests?.Invoke(batchOutputs.Select(o => o.TempPath).ToList());

                /* Every batch is merged. The month's existing file (or its part files) is an input of this
                   merge, and its rows now exist only in the temps as well, so nothing is deleted until every
                   temp is in place: SwapCompactionOutputs renames the files the outputs replace aside, moves
                   the temps in, and only then removes the inputs. A move that fails after its retries (a
                   scanner, backup agent or indexer holding the fresh file) undoes the swap, and the next
                   cycle starts from exactly the files this one found.

                   The swap and the view rebuild run together under the write lock (#4720). A view keeps the
                   globs it was built with, so a reader that got in between the two found this group's rows
                   missing (the view had no glob for the new part files) or, once the last per-cycle file was
                   gone, a glob that matched nothing, which fails the whole read at bind. The lock is taken
                   here, per group, after the merge: the merge is the slow part and readers are never held
                   behind it, and one lock across every group would keep every group's merged output on disk
                   at once. Core, not CreateArchiveViewsAsync: this thread already holds the write lock and
                   the lock does not nest. Blocking on it is safe because DuckDB.NET's async calls complete
                   synchronously, so the thread that took the lock is the one that releases it. */
                var rowsKept = MergeKeptEveryRow(sourcePaths, batchOutputs.Select(o => o.TempPath));
                using (_duckDb.AcquireWriteLock(WriteLockBudget))
                {
                    int removed;
                    lock (PlacementGate)
                    {
                        /* Retention deletes an input, and an import or a repair replaces one: the swap would bring back the rows the
                           merge read before that (#13953). The files stay for a later pass. */
                        if (!sourcePaths.Select(FileMark).SequenceEqual(asRead))
                        {
                            changedGroups++;
                            foreach (var (tempPath, _) in batchOutputs)
                            {
                                try { File.Delete(tempPath); } catch { /* best effort */ }
                            }

                            _logger?.LogInformation("Compaction of {Month}/{Table} ({Count} files) deferred: a file changed while it was merged. The group is merged on a later pass", month, table, files.Count);
                            continue;
                        }

                        /* A view that has left a file out shows other rows after the swap (#13953). */
                        rowsKept = rowsKept && _duckDb.ArchiveViewReads(table, _duckDb.ArchiveParquetGlobs(table));
                        removed = SwapCompactionOutputs(month, table, sourcePaths, batchOutputs);
                    }

                    foreach (var (reason, skippedPath) in pendingRecutSkips)
                    {
                        NoteRecutSkip(reason, skippedPath, stats);
                    }

                    /* A swap that could not delete an input or a set-aside file leaves its journal. The group is unresolved
                       until a later pass finishes it, so the re-cut below must not start a swap of its own that would
                       overwrite the journal and delete it when it resolves (#9407). */
                    if (File.Exists(SwapJournalPathFor(month, table)))
                    {
                        unresolvedGroups.Add((month, table));
                        rowsKept = false;
                    }

                    /* The group is compacted from here on: the merged files are in place and the inputs are gone.
                       It counts now, so a rebuild that throws below is not reported as a compaction that failed. */
                    totalMerged++;
                    totalRemoved += removed;
                    stats.GroupsMerged++;
                    stats.FilesIn += sourcePaths.Count;
                    stats.FilesOut += batchOutputs.Count;
                    stats.BytesIn += keptBytes;
                    stats.BytesOut += batchOutputs.Sum(o => FileLengthOrZero(o.FinalPath));

                    AfterCompactionSwapForTests?.Invoke(table);

                    /* A failed rebuild is logged for what it is and does not reach the group's catch below, which
                       is for a merge or a swap that failed. Both callers rebuild the views again in a finally when
                       compaction ends, so the views are not left behind for good. */
                    var rebuildClock = Stopwatch.StartNew();
                    try
                    {
                        _duckDb.RebuildViewsAfterMergeCoreAsync(table, rowsKept).GetAwaiter().GetResult();
                        stats.ViewRebuildMs += rebuildClock.ElapsedMilliseconds;
                    }
                    catch (Exception rebuildEx)
                    {
                        stats.ViewRebuildMs += rebuildClock.ElapsedMilliseconds;
                        viewRebuildFailures++;
                        _logger?.LogError(rebuildEx, "Compacted {Month}/{Table} ({Count} files), but the archive views could not be rebuilt; they are rebuilt again when compaction ends", month, table, files.Count);
                    }
                }

                if (batches.Count == 1)
                {
                    _logger?.LogDebug("Compacted {Count} files into {Target}", sourcePaths.Count, batchOutputs[0].FinalPath);
                }
                else
                {
                    _logger?.LogInformation("Compacted {Count} files into {Parts} part files for {Month}/{Table} (input too large for single batch)",
                        sourcePaths.Count, batches.Count, month, table);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                /* #9188: shutdown between two batches. No swap has started, so the inputs are exactly as the merge found
                   them. Drop the temps and stop: the group is merged by a later pass. */
                cancelled = true;
                foreach (var (tempPath, _) in batchOutputs)
                {
                    try { File.Delete(tempPath); } catch { /* best effort */ }
                }

                break;
            }
            catch (StoreLockTimeoutException ex)
            {
                /* #5731: the lock is taken before the swap touches anything, so the group's inputs are exactly as
                   the merge found them. Drop its merged temps and leave the group for the next pass. */
                lockTimeouts++;
                _logger?.LogInformation("Compaction of {Month}/{Table} ({Count} files) deferred: {Message} The group is merged on a later pass", month, table, files.Count, ex.Message);
                foreach (var (tempPath, _) in batchOutputs)
                {
                    try { File.Delete(tempPath); } catch { /* best effort */ }
                }
            }
            catch (Exception ex)
            {
                failedGroups++;
                stats.FailedGroups++;
                stats.FirstError ??= $"{table} ({month}): {ex.Message}";
                /* The swap may have stopped half way (#13953). */
                _duckDb.BumpArchiveRows(table);
                _logger?.LogError(ex, "Failed to compact {Month}/{Table} ({Count} files)", month, table, files.Count);

                /* A swap that threw after a failed undo leaves a "swapping" journal: the group stays out of the re-cut (#9407). */
                if (File.Exists(SwapJournalPathFor(month, table)))
                {
                    unresolvedGroups.Add((month, table));
                }

                /* Best-effort cleanup of this group's temps. */
                foreach (var (tempPath, _) in batchOutputs)
                {
                    try { File.Delete(tempPath); } catch { /* best effort */ }
                }
            }
        }

        /* The one-time re-cut of sorted files written at the old row-group size (#9407), after the normal merges and inside
           the same time budget. */
        if (!cancelled)
        {
            cancelled = RecutSmallRowGroupFiles(
                unresolvedGroups, compactionClock, dailyMergesStarted, dailyGroupsDeferred > 0, stats, cancellationToken);
        }

        if (dailyGroupsDeferred > 0)
        {
            _logger?.LogInformation(
                "Parquet compaction in {Folder} merged {Started} day group(s) of its daily tables in {Minutes:F1} minutes and left {Deferred} more for the next pass",
                _archivePath, dailyMergesStarted, compactionClock.Elapsed.TotalMinutes, dailyGroupsDeferred);
        }

        LastCompactionLargestNeedBytes = largestNeedBytes;
        stats.Incomplete = cancelled || lockTimeouts > 0 || changedGroups > 0 || dailyGroupsDeferred > 0 || lowSpaceGroups.Count > 0 || viewRebuildFailures > 0;
        if (lowSpaceGroups.Count > 0)
        {
            var details = string.Join("; ", lowSpaceGroups.Select(g => FormattableString.Invariant(
                $"{g.Table} ({g.Month}) needs {g.NeededBytes:N0} bytes ({DataVolumeSpace.FormatBytes(g.NeededBytes)}) and {g.FreeBytes:N0} are free ({DataVolumeSpace.FormatBytes(g.FreeBytes)}), keeps {g.ReserveBytes:N0} bytes ({DataVolumeSpace.FormatBytes(g.ReserveBytes)}) free for the database, holds back {g.HeldBack} of its batches, ") +
                (g.MergedBytes > 0 ? $"{DataVolumeSpace.FormatBytes(g.MergedBytes)} merged anyway" : "nothing merged")));
            _logger?.LogWarning(
                "Parquet compaction in {Folder} could not merge everything for lack of free disk space: {Details}. " +
                "The files it left are merged on a later pass once the space is there; until then the archive keeps more files, and every read of those tables opens each one",
                _archivePath, details);
        }

        /* #9188: the outcome, in every case: done, cancelled by shutdown, or failed groups. A run that found nothing to
           merge is logged only when the caller asked (reportIdle), so an hourly pass that has nothing to do stays quiet. */
        var seconds = runClock.Elapsed.TotalSeconds;
        var remaining = totalMerged > 0 || cancelled || failedGroups > 0 || reportIdle
            ? Directory.GetFiles(_archivePath, "*.parquet").Length
            : 0;
        if (cancelled)
        {
            _logger?.LogInformation(
                "Parquet compaction cancelled by shutdown after {Seconds:F1} s: merged {Groups} groups, removed {Removed} files, {Remaining} files remaining. The groups it did not reach are merged by the first archive pass after the next start",
                seconds, totalMerged, totalRemoved, remaining);
        }
        else if (failedGroups > 0)
        {
            _logger?.LogWarning(
                "Parquet compaction failed for {Failed} group(s), and merged {Groups} groups, removed {Removed} files, {Remaining} files remaining, in {Seconds:F1} s. The errors are logged above, and the failed groups are tried again on the next pass",
                failedGroups, totalMerged, totalRemoved, remaining, seconds);
        }
        else if (totalMerged > 0 && viewRebuildFailures > 0)
        {
            _logger?.LogInformation("Parquet compaction complete: merged {Groups} groups, removed {Removed} files, {Remaining} files remaining, view rebuilds failed: {Failures}, in {Seconds:F1} s",
                totalMerged, totalRemoved, remaining, viewRebuildFailures, seconds);
        }
        else if (totalMerged > 0)
        {
            _logger?.LogInformation("Parquet compaction complete: merged {Groups} groups, removed {Removed} files, {Remaining} files remaining, in {Seconds:F1} s",
                totalMerged, totalRemoved, remaining, seconds);
        }
        else if (reportIdle)
        {
            _logger?.LogInformation("Parquet compaction complete: nothing to merge, {Remaining} files in the archive folder, in {Seconds:F1} s", remaining, seconds);
        }

        return lockTimeouts == 0 && changedGroups == 0 && !cancelled;
    }

    /* Why a file was left out of the re-cut (#9407): one value per reason, in this one place, so a count by reason reads
       them from here. The first four are kept in the skip list until the build changes (a sort that ran out of memory or
       temp space, a failed re-cut, and a day file the merge itself wrote sorted at 2,048-row groups or in the unsorted
       order). The rest last only for the pass. */
    internal enum RecutSkipReason
    {
        SortRanOutOfResources,
        RecutFailed,
        MergeSortedAtSmallGroups,
        MergeFellBackUnsorted,
        LockTimeout,
        ExpiresSoon,
        LowDiskSpace,
        OverBatchBudget,
        TempFileHeld,
    }

    /* The skip list: one "file name, tab, build" line per file, in the archive folder. No archive glob matches the name
       (they read *.parquet, *.tmp, *.swap and *.archive-pending). A file is skipped while its entry names the running
       build, so a new build tries each file once more. */
    private const string RecutSkipListFileName = "recut-skipped.txt";

    /* The build the skip list is read against. A test sets it to stand in for another build. */
    internal string RecutBuildId { get; set; } = CurrentBuildId();

    private Dictionary<string, string>? _recutSkips;

    internal static string CurrentBuildId()
    {
        var assembly = typeof(ArchiveService).Assembly;
        return assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? assembly.GetName().Version?.ToString()
            ?? "unknown";
    }

    private Dictionary<string, string> RecutSkips() => _recutSkips ??= ReadRecutSkipList(_archivePath);

    /* A missing or unreadable list is an empty one, and a line that is not "name, tab, build" is dropped. The layout read
       uses this too, so a file skipped at this build shows as skipped there (#9421). */
    internal static Dictionary<string, string> ReadRecutSkipList(string archivePath)
    {
        var skips = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        try
        {
            foreach (var line in File.ReadAllLines(Path.Combine(archivePath, RecutSkipListFileName)))
            {
                var tab = line.IndexOf('\t', StringComparison.Ordinal);
                if (tab > 0 && tab < line.Length - 1)
                {
                    skips[line[..tab]] = line[(tab + 1)..];
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            skips.Clear();
        }

        return skips;
    }

    private void SaveRecutSkips()
    {
        var path = Path.Combine(_archivePath, RecutSkipListFileName);
        try
        {
            var skips = RecutSkips();
            if (skips.Count == 0)
            {
                File.Delete(path);
                return;
            }

            File.WriteAllLines(path, skips.OrderBy(k => k.Key, StringComparer.Ordinal).Select(k => k.Key + "\t" + k.Value));
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* The skip stays in memory for this process, and the next start tries the file once more. */
            _logger?.LogDebug(ex, "Could not save the re-cut skip list {File}", path);
        }
    }

    /* Every skip of the re-cut goes through here. The pass's history row counts it by reason, and the persisted reasons
       write the file's entry (#9422). */
    internal void NoteRecutSkip(RecutSkipReason reason, string path, CompactionPassStats stats)
    {
        stats.NoteRecutSkip(reason);
        if (reason is RecutSkipReason.LockTimeout or RecutSkipReason.ExpiresSoon
            or RecutSkipReason.LowDiskSpace or RecutSkipReason.OverBatchBudget or RecutSkipReason.TempFileHeld)
        {
            return;
        }

        RecutSkips()[Path.GetFileName(path)] = RecutBuildId;
        SaveRecutSkips();
    }

    private bool IsRecutSkipped(string path) =>
        RecutSkips().TryGetValue(Path.GetFileName(path), out var build) && string.Equals(build, RecutBuildId, StringComparison.Ordinal);

    /* An entry whose file is gone (retention, a merge into a later file) is removed. */
    private void PruneRecutSkips(HashSet<string> existingFileNames)
    {
        var skips = RecutSkips();
        var gone = skips.Keys.Where(k => !existingFileNames.Contains(k)).ToList();
        if (gone.Count == 0)
        {
            return;
        }

        foreach (var name in gone)
        {
            skips.Remove(name);
        }

        SaveRecutSkips();
    }

    /* The re-cut's free-disk rule, shared with the layout read: the output (about the source) plus RecutTempSpillMultiple
       times the source for the sort's spill, plus the reserve. Unknown free space does not block. */
    internal static bool RecutLacksDiskSpace(long sourceBytes, long? freeBytes, long reserveBytes) =>
        freeBytes is long free && (1L + ParquetCompaction.RecutTempSpillMultiple) * sourceBytes + reserveBytes > free;

    /* A file retention deletes within this long is not cut: a sort that has the file open makes that delete fail (#9407). */
    internal static readonly TimeSpan RecutRetentionWindow = TimeSpan.FromDays(1);

    /* The files the compaction merge writes: YYYYMMDD_table or YYYYMMDD_table_ptNNN (a table merged per day), and
       YYYYMM_table or YYYYMM_table_ptNNN (a monthly table, or a day table's month file from a build before daily grouping,
       which compaction skips today). Per-cycle, reset-export, imported_ and legacy names do not match. */
    internal static readonly Regex s_recutFileName = new(@"^(?<period>\d{8}|\d{6})_(?<table>[a-z][a-z0-9_]*?)(_pt\d{3})?\.parquet$", RegexOptions.Compiled);

    /// <summary>
    /// The one-time re-cut (#9407). A file of a table that merges in server order, written by compaction with many small row groups,
    /// is rewritten sorted through the compaction swap. The sort goes to a <c>.tmp</c> that no archive glob matches, its row count must
    /// equal the source's, and any failure (including running out of memory or temp space) leaves the file as it was and is not tried
    /// again by this process. Newest files first. A file starts only while the pass has time left and the disk has room.
    /// </summary>
    private bool RecutSmallRowGroupFiles(
        HashSet<(string Month, string Table)> unresolvedGroups,
        Stopwatch compactionClock,
        int dailyMergesStarted,
        bool dailyMergesDeferred,
        CompactionPassStats stats,
        CancellationToken cancellationToken)
    {
        var candidates = new List<(string Period, string Path)>();
        var tables = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var fileNames = Directory.GetFiles(_archivePath, "*.parquet").Select(f => Path.GetFileName(f)).ToList();
        PruneRecutSkips(new HashSet<string>(fileNames, StringComparer.OrdinalIgnoreCase));
        var utcNow = DateTime.UtcNow;
        foreach (var file in fileNames)
        {
            var m = s_recutFileName.Match(file);
            if (!m.Success)
            {
                continue;
            }

            var period = m.Groups["period"].Value;
            var table = m.Groups["table"].Value;
            if (ParquetCompaction.ServerOrderByFor(table) is null
                || (period.Length == 8 && !ParquetCompaction.IsDailyTable(table))
                || unresolvedGroups.Contains((period, table)))
            {
                continue;
            }

            var path = Path.Combine(_archivePath, file).Replace("\\", "/");
            if (RetentionService.ExpiresWithin(file, RecutRetentionWindow, utcNow))
            {
                NoteRecutSkip(RecutSkipReason.ExpiresSoon, path, stats);
                continue;
            }

            if (!IsRecutSkipped(path))
            {
                candidates.Add((period, path));
                tables[path] = table;
            }
        }

        if (candidates.Count == 0)
        {
            return false;
        }

        var recut = 0;
        var started = 0;
        var lowSpace = 0;
        var tooLarge = 0;
        var spillDir = Path.Combine(_archivePath, "duckdb_tmp");
        Directory.CreateDirectory(spillDir);
        var spillDirSql = spillDir.Replace("\\", "/");

        using var probe = new DuckDBConnection("DataSource=:memory:");
        probe.Open();

        /* Newest first: a month file counts as the last day of its month. */
        foreach (var (period, path) in candidates
            .OrderByDescending(c => c.Period.PadRight(8, '9'), StringComparer.Ordinal)
            .ThenByDescending(c => c.Path, StringComparer.Ordinal))
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return true;
            }

            /* The pass's time budget, shared with the day merges: a pass that spent it on merges starts no re-cut, and a
               pass that merged nothing still starts its first. */
            if ((started > 0 || dailyMergesStarted > 0 || dailyMergesDeferred) && compactionClock.Elapsed >= DailyCompactionPassBudget)
            {
                /* The files this pass did not reach that the re-cut would take: counted from their footers, so the history says
                   how much is left rather than how many candidates the folder holds. */
                var reached = false;
                var countClock = Stopwatch.StartNew();
                var probed = 0;
                foreach (var (_, later) in candidates
                    .OrderByDescending(c => c.Period.PadRight(8, '9'), StringComparer.Ordinal)
                    .ThenByDescending(c => c.Path, StringComparer.Ordinal))
                {
                    if (later == path) reached = true;
                    if (!reached)
                    {
                        continue;
                    }

                    /* This count runs under s_archiveLock, which the hourly archive and a store reset wait on, and it reads one footer per
                       file. After its time cap it stops and reports what it has as a lower bound (#9421). The first file is always read,
                       so the count never says nothing about a pass that left files. */
                    if (probed > 0 && countClock.Elapsed >= RecutCountTimeCap)
                    {
                        stats.RecutSkippedTimeBudgetIsLowerBound = true;
                        break;
                    }

                    probed++;
                    BeforeRecutCountProbeForTests?.Invoke(later);
                    if (RecutIsDue(probe, later))
                    {
                        stats.RecutSkippedTimeBudget++;
                    }
                }

                break;
            }

            var table = tables[path];
            var tempPath = path + ".tmp";

            /* A live swap journal of this period and table is the record of a swap still to finish, and a re-cut's swap
               writes the same journal name over it. This is the only journal check the re-cut needs: a .archive-pending
               journal names a per-cycle file, which the candidate names exclude, so none can name a file here. The swap
               journal can: a base file whose rows also sit in a newer part file would stay live
               (rows read twice), or a file left only at its .replaced name would never be restored (rows lost). Checked
               before each file, not once at the start: a merge or an earlier re-cut of this pass may have left one (#9407). */
            if (File.Exists(SwapJournalPathFor(period, table)))
            {
                unresolvedGroups.Add((period, table));
                if (RecutIsDue(probe, path)) stats.RecutSkippedLiveJournal++;
                continue;
            }

            try
            {
                if (!ParquetCompaction.NeedsRecut(probe, path, SortedRowGroupSizeOverride ?? ParquetCompaction.SortedArchiveRowGroupSize))
                {
                    continue;
                }

                var sourceBytes = new FileInfo(path.Replace("/", "\\")).Length;

                /* The merge leaves a file over its batch budget alone, and the sort here is one thread holding s_archiveLock,
                   which the hourly archive and a reset wait on without queuing. A file the merge would not take is not cut. */
                if (sourceBytes > ParquetCompaction.BatchInputBytesFor(
                        table, CompactionBatchInputBytes, DailyCompactionBatchInputBytes, SortedCompactionBatchInputBytes))
                {
                    tooLarge++;
                    NoteRecutSkip(RecutSkipReason.OverBatchBudget, path, stats);
                    continue;
                }

                /* The merge asks for its input size plus the reserve. The re-cut asks for more: its sort spills to the archive
                   folder's volume, and #5410 measured spills of about 4 and 11 times the input, so it needs the output
                   (about the source) plus RecutTempSpillMultiple times the source, plus the same reserve. */
                var freeBytes = _duckDb.AvailableFreeBytesProvider(_archivePath);
                if (RecutLacksDiskSpace(sourceBytes, freeBytes, DataVolumeSpace.CompactionReserveBytes(_duckDb.DatabasePath)))
                {
                    lowSpace++;
                    NoteRecutSkip(RecutSkipReason.LowDiskSpace, path, stats);
                    continue;
                }

                try
                {
                    File.Delete(tempPath);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    /* Another program holds what an earlier pass left. The skip lasts for this pass only (#13998). */
                    NoteRecutSkip(RecutSkipReason.TempFileHeld, path, stats);
                    _logger?.LogInformation("Re-cut of {File} deferred: its temporary file cannot be deleted ({Message}). It is tried again on a later pass", Path.GetFileName(path), ex.Message);
                    continue;
                }

                started++;

                var asRead = FileMark(path);
                if (!ParquetCompaction.TryRecutToFile(table, path, tempPath, spillDirSql, RecutMemoryLimit, SortedRowGroupSizeOverride, stats.NoteDuckDbMemory))
                {
                    NoteRecutSkip(RecutSkipReason.SortRanOutOfResources, path, stats);
                    _logger?.LogWarning(
                        "Re-cut of {File}: the server-ordered sort ran out of memory or temp space, so the file stays as it is and is not tried again until the next build",
                        Path.GetFileName(path));
                    continue;
                }

                var rowCount = ParquetCompaction.RowCount(path);
                if (ParquetCompaction.RowCount(tempPath) != rowCount)
                {
                    throw new InvalidOperationException("The re-cut file does not hold the source file's row count");
                }

                /* Read before the swap, for the line logged after it: the temp has no name afterwards. */
                var shapeBefore = ParquetCompaction.RowGroupShape(probe, path);
                var shapeAfter = ParquetCompaction.RowGroupShape(probe, tempPath);

                AfterRecutMergedForTests?.Invoke(tempPath);
                cancellationToken.ThrowIfCancellationRequested();

                using (_duckDb.AcquireWriteLock(WriteLockBudget))
                {
                    lock (PlacementGate)
                    {
                        /* Retention deletes an expired file, and an import or a repair replaces one: the swap would bring back the
                           rows the cut read before that. */
                        if (FileMark(path) != asRead)
                        {
                            try { File.Delete(tempPath); } catch { /* best effort */ }
                            continue;
                        }

                        SwapCompactionOutputs(period, table, [path], [(tempPath, path)]);
                    }

                    if (File.Exists(SwapJournalPathFor(period, table)))
                    {
                        _duckDb.BumpArchiveRows(table);
                    }
                }

                recut++;
                stats.FilesRecut++;
                _logger?.LogInformation(
                    "Re-cut {File}: {Rows} rows, {GroupsBefore} row groups (largest {MaxRowsBefore} rows) before, {GroupsAfter} row groups (largest {MaxRowsAfter} rows) after",
                    Path.GetFileName(path), rowCount, shapeBefore.Groups, shapeBefore.MaxGroupRows, shapeAfter.Groups, shapeAfter.MaxGroupRows);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                try { File.Delete(tempPath); } catch { /* best effort */ }
                return true;
            }
            catch (StoreLockTimeoutException ex)
            {
                /* The store was busy for the whole budget. The sort is dropped and the file waits for a later pass: it is
                   not in the skip list, and the pass is not reported incomplete, since a busy store is not a failed
                   compaction and the next pass tries the file again anyway. The rest of this pass would find the same busy
                   store and drop a sort each, so it stops here. */
                NoteRecutSkip(RecutSkipReason.LockTimeout, path, stats);
                _logger?.LogInformation("Re-cut of {File} deferred: {Message} It is tried again on a later pass", Path.GetFileName(path), ex.Message);
                try { File.Delete(tempPath); } catch { /* best effort */ }
                break;
            }
            catch (Exception ex)
            {
                NoteRecutSkip(RecutSkipReason.RecutFailed, path, stats);
                _duckDb.BumpArchiveRows(table);
                stats.FirstError ??= $"Re-cut of {Path.GetFileName(path)}: {ex.Message}";
                _logger?.LogError(ex, "Re-cut of {File} failed; the file stays as it is and is not tried again until the next build", Path.GetFileName(path));
                try { File.Delete(tempPath); } catch { /* best effort */ }
            }
        }

        if (tooLarge > 0)
        {
            _logger?.LogInformation(
                "Re-cut skipped {Count} archive file(s) larger than the table's merge batch budget: the sort would hold the archive lock for too long",
                tooLarge);
        }

        if (recut > 0 || lowSpace > 0)
        {
            _logger?.LogInformation(
                "Re-cut {Recut} archive file(s) to {RowGroupRows}-row groups sorted by server and time; {LowSpace} left for a pass with more free disk space",
                recut, SortedRowGroupSizeOverride ?? ParquetCompaction.SortedArchiveRowGroupSize, lowSpace);
        }

        return false;
    }

    /* Whether the re-cut would take this file: a footer read, false when the file cannot be read. For the skip counts only. */
    private bool RecutIsDue(DuckDBConnection probe, string path)
    {
        try
        {
            return ParquetCompaction.NeedsRecut(probe, path, SortedRowGroupSizeOverride ?? ParquetCompaction.SortedArchiveRowGroupSize);
        }
        catch (Exception)
        {
            return false;
        }
    }

    private static long FileLengthOrZero(string path)
    {
        try
        {
            return new FileInfo(path).Length;
        }
        catch (IOException)
        {
            return 0;
        }
    }

    /* A file already in its final monthly form: YYYYMM_table or YYYYMM_table_ptNNN, with or without the imported_
       prefix. Compaction produces these, so a group made only of them has no new per-cycle files to fold in, and
       a batch of one of them has nothing to merge. */
    private static readonly Regex s_mergedFileNamePattern = new(@"^(imported_)?\d{6}_.+?(_pt\d{3})?$", RegexOptions.Compiled);

    /* The same for a table merged per day: YYYYMMDD_table or YYYYMMDD_table_ptNNN (#5393). A per-cycle name
       (YYYYMMDD_HHMM_table) puts the time in front of the table name, so it never reads as one of these. */
    private static readonly Regex s_dailyMergedFileNamePattern = new(@"^\d{8}_(?<table>.+?)(_pt\d{3})?$", RegexOptions.Compiled);

    private static bool IsMergedFileName(string fileName)
    {
        var name = Path.GetFileNameWithoutExtension(fileName);
        if (s_mergedFileNamePattern.IsMatch(name))
        {
            return true;
        }

        var daily = s_dailyMergedFileNamePattern.Match(name);
        return daily.Success && ParquetCompaction.IsDailyTable(daily.Groups["table"].Value);
    }

    private static long BatchInputBytes(List<string> batch) =>
        batch.Sum(p => new FileInfo(p.Replace("/", "\\")).Length);

    /* One month/table (or day/table) swap: the merged outputs about to replace the group's inputs. An output is "replacing"
       when a file already exists at its final name (the month's existing file or part file, itself one of the
       inputs); a "fresh" output has nothing at its name. Inputs are the group's files that are not output
       names. Everything is a full path. */
    private sealed class CompactionSwap
    {
        public required string JournalPath { get; init; }
        public bool Swapped { get; set; }
        public List<(string FinalPath, string TempPath, bool Replacing)> Outputs { get; } = [];
        public List<string> Inputs { get; } = [];
    }

    /* The one journal a period and table can have, whichever pass writes it: the merge and the re-cut share the name. */
    private string SwapJournalPathFor(string period, string table) =>
        Path.Combine(_archivePath, $"{period}_{table}{SwapJournalSuffix}").Replace("\\", "/");

    /// <summary>
    /// Moves a group's merged temps to their final names and removes the inputs, with no moment where a month's rows are on disk
    /// only in a file that a failure would delete. Returns the number of input files removed.
    /// </summary>
    private int SwapCompactionOutputs(
        string month, string table, IReadOnlyList<string> sourcePaths, IReadOnlyList<(string TempPath, string FinalPath)> batchOutputs)
    {
        var outputNames = new HashSet<string>(batchOutputs.Select(o => o.FinalPath), StringComparer.OrdinalIgnoreCase);
        var swap = new CompactionSwap
        {
            JournalPath = SwapJournalPathFor(month, table)
        };
        foreach (var (tempPath, finalPath) in batchOutputs)
        {
            swap.Outputs.Add((finalPath, tempPath, File.Exists(finalPath)));
        }
        swap.Inputs.AddRange(sourcePaths.Where(p => !outputNames.Contains(p)));

        /* The journal goes down before the first rename, so a process that dies anywhere below leaves a
           record the next run can finish or undo. */
        WriteSwapJournal(swap);

        try
        {
            /* Every file an output replaces is set aside first, then every temp moves in. Both are renames
               within the archive folder: nothing is copied and nothing is deleted. */
            foreach (var (finalPath, _, replacing) in swap.Outputs)
            {
                if (replacing)
                {
                    MoveWithRetry(finalPath, finalPath + ReplacedSuffix);
                }
            }

            foreach (var (finalPath, tempPath, _) in swap.Outputs)
            {
                MoveWithRetry(tempPath, finalPath);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Could not move the merged files for {Month}/{Table} into place; restoring the files this cycle started with", month, table);
            ResolveCompactionSwap(swap);
            throw;
        }

        var leftovers = ResolveCompactionSwap(swap);
        return swap.Inputs.Count - leftovers.Count;
    }

    /// <summary>
    /// Finishes a swap whose outputs are all in place (removes the inputs it replaced and the files it set aside), or undoes one that is
    /// not (puts the set-aside files back and removes any promoted output). Returns the inputs a finished swap could not delete: their
    /// rows are in the outputs, so the caller keeps them out of the next merge. Throws when an undo cannot complete, and the journal stays.
    /// </summary>
    private List<string> ResolveCompactionSwap(CompactionSwap swap)
    {
        var promotedAll = swap.Outputs.All(o =>
            File.Exists(o.FinalPath) && (!o.Replacing || File.Exists(o.FinalPath + ReplacedSuffix)));

        if (!swap.Swapped && !promotedAll)
        {
            foreach (var (finalPath, tempPath, replacing) in swap.Outputs)
            {
                var asidePath = finalPath + ReplacedSuffix;
                if (replacing)
                {
                    /* With the aside present the file at the final name, if any, is the promoted output;
                       without it the old file was never moved and still sits at the final name. */
                    if (File.Exists(asidePath))
                    {
                        if (File.Exists(finalPath))
                        {
                            File.Delete(finalPath);
                        }
                        MoveWithRetry(asidePath, finalPath);
                    }
                }
                else if (File.Exists(finalPath))
                {
                    File.Delete(finalPath);
                }

                try { File.Delete(tempPath); } catch { /* best effort; the next merge overwrites it */ }
            }

            File.Delete(swap.JournalPath);
            return [];
        }

        /* Every output is in place, so every input's rows are in an output. Record that before deleting
           anything: a run that finds the journal in this state must only retry the deletes. */
        if (!swap.Swapped)
        {
            swap.Swapped = true;
            WriteSwapJournal(swap);
        }

        /* The tries are shared by the whole swap, because the caller holds the write lock: many held files cost one wait, not one each. */
        var leftovers = new List<string>();
        var asidesLeft = 0;
        var retriesLeft = 4;
        foreach (var input in swap.Inputs)
        {
            if (File.Exists(input) && !TryRemoveFoldedInput(input, ref retriesLeft))
            {
                leftovers.Add(input);
            }

            /* The journal's input line also stands for the file under its set-aside name. */
            if (File.Exists(input + ReplacedSuffix) && !TryDeleteAside(input + ReplacedSuffix))
            {
                asidesLeft++;
            }
        }

        foreach (var (finalPath, _, replacing) in swap.Outputs)
        {
            var asidePath = finalPath + ReplacedSuffix;
            if (!replacing || !File.Exists(asidePath))
            {
                continue;
            }
            if (!TryDeleteAside(asidePath))
            {
                asidesLeft++;
            }
        }

        if (leftovers.Count == 0 && asidesLeft == 0)
        {
            File.Delete(swap.JournalPath);
        }

        return leftovers;
    }

    private bool TryDeleteAside(string asidePath)
    {
        try
        {
            File.Delete(asidePath);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            _logger?.LogWarning("Could not delete {File} after compaction; it is deleted later: {Message}", Path.GetFileName(asidePath), ex.Message);
            return false;
        }
    }

    /* #13367: takes an input whose rows are in the outputs out of the view's file pattern: deleted, or renamed when only the delete is
       refused (a mapped or read-only file). False when neither worked, so its rows are read twice until a later pass. */
    private bool TryRemoveFoldedInput(string input, ref int retriesLeft)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                File.Delete(input);
                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                try
                {
                    File.Move(input, input + ReplacedSuffix);
                    return true;
                }
                catch (Exception moveEx) when (moveEx is IOException or UnauthorizedAccessException)
                {
                    if (retriesLeft == 0)
                    {
                        _logger?.LogWarning("Could not delete {File} during compaction; it is kept out of the next merge and deleted later: {Message}",
                            Path.GetFileName(input), ex.Message);
                        return false;
                    }
                }
            }

            retriesLeft--;
            Thread.Sleep(100 * attempt);
        }
    }

    private static void WriteSwapJournal(CompactionSwap swap)
    {
        var lines = new List<string> { swap.Swapped ? "state|swapped" : "state|swapping" };
        lines.AddRange(swap.Outputs.Select(o => $"output|{(o.Replacing ? "replacing" : "fresh")}|{Path.GetFileName(o.FinalPath)}"));
        lines.AddRange(swap.Inputs.Select(i => $"input|{Path.GetFileName(i)}"));

        /* Written whole then renamed over the previous version, so a reader never sees a partial journal. */
        var tempPath = swap.JournalPath + ".tmp";
        File.WriteAllLines(tempPath, lines);
        File.Move(tempPath, swap.JournalPath, overwrite: true);
    }

    /* Null for a journal that names no output (a truncated or foreign file); the caller removes it. */
    private CompactionSwap? ReadSwapJournal(string journalPath)
    {
        var swap = new CompactionSwap { JournalPath = journalPath };
        foreach (var line in File.ReadAllLines(journalPath))
        {
            var parts = line.Split('|');
            switch (parts[0])
            {
                case "state":
                    swap.Swapped = parts.Length > 1 && parts[1] == "swapped";
                    break;
                case "output" when parts.Length == 3:
                    var finalPath = Path.Combine(_archivePath, parts[2]).Replace("\\", "/");
                    swap.Outputs.Add((finalPath, finalPath + ".tmp", parts[1] == "replacing"));
                    break;
                case "input" when parts.Length == 2:
                    swap.Inputs.Add(Path.Combine(_archivePath, parts[1]).Replace("\\", "/"));
                    break;
            }
        }

        return swap.Outputs.Count == 0 ? null : swap;
    }

    /// <summary>
    /// <see cref="File.Move(string, string)"/> with a few short retries. A scanner, backup agent or indexer can briefly hold a
    /// freshly written file and fail the rename with a sharing violation. A rename that fails for good still throws.
    /// </summary>
    private static void MoveWithRetry(string sourcePath, string destinationPath)
    {
        const int attempts = 5;
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                File.Move(sourcePath, destinationPath);
                return;
            }
            catch (Exception ex) when (attempt < attempts && ex is IOException or UnauthorizedAccessException)
            {
                Thread.Sleep(100 * attempt);
            }
        }
    }

    /// <summary>
    /// Brings the <c>query_store_stats</c> derived newest-row files in line with the archive's files (#9994). It runs outside every
    /// store lock and is best effort: a failure is logged, and a source without its file is read whole until the next pass.
    /// </summary>
    internal async Task ReconcileQueryStoreDerivedFilesAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return;
        }

        try
        {
            await QueryStoreDerivedFiles.ReconcileAsync(_archivePath, _logger, cancellationToken, beforeMoveForTests: BeforeDerivedFileMoveForTests).ConfigureAwait(false);

            /* #9994: the closed days the hot table still holds rows of get their day files after each pass, one hold of the read lock for each day. */
            await QueryStoreHotDayFiles.BuildAsync(_duckDb, _archivePath, _logger, maxDays: QueryStoreDayFiles.MaxDays, waitForGate: true, today: null, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutting down: the next pass continues. */
        }
        catch (Exception ex) when (ex is not SimulatedKillException)
        {
            _logger?.LogWarning(ex, "Query Store derived files could not be reconciled; the next archive pass retries");
        }
    }

    /// <summary>
    /// #11388: the one pass after a start that builds the derived files a format change or a missing file left out, so the plan-regression
    /// cost read does not fall back to raw rows until the archive pass is first due. It runs only when a source has no file in the current
    /// format, otherwise it logs at Debug and does nothing. It is the archive pass's own pass behind the same per-folder gate, so the two
    /// never overlap. Returns true when it ran a pass.
    /// </summary>
    internal async Task<bool> ReconcileQueryStoreDerivedFilesAtStartupAsync(CancellationToken cancellationToken)
    {
        var missing = QueryStoreDerivedFiles.SourcesWithoutCurrentFile(_archivePath);
        var ran = false;
        if (missing == 0)
        {
            _logger?.LogDebug("Query Store derived files are current for every source; no startup pass");
        }
        else
        {
            _logger?.LogDebug("{Missing} Query Store source(s) have no derived file in format {Format}; running the startup pass", missing, QueryStoreDerivedFiles.FormatVersion);
            await ReconcileQueryStoreDerivedFilesAsync(cancellationToken).ConfigureAwait(false);
            ran = true;
        }

        /* #11245: the files the pass did not build have no kept bounds after a start, and the first read would read them (0.6 s over 39 files). */
        try
        {
            var warmed = await QueryStoreDerivedFiles.WarmBoundsAsync(_archivePath, _logger, cancellationToken).ConfigureAwait(false);
            _logger?.LogDebug("Query Store derived file bounds read for {Files} file(s) at startup", warmed);

            /* #11484: every derived file current is not every day file current: an upgrade leaves no day file until a pass builds them, and the
               hourly pass is an hour away. The day maps are warm here, so the check reads no file. */
            if (!ran && QueryStoreDayFiles.NewestClosedDayHasNoFile(_archivePath))
            {
                _logger?.LogDebug("A newest closed day has no Query Store day file; running the startup pass");
                await ReconcileQueryStoreDerivedFilesAsync(cancellationToken).ConfigureAwait(false);
                ran = true;
            }

            /* #9994: nor is it every closed day with hot rows holding its hot day file. Each is built by the first read that finds it missing, one day
               a read (1-2 s), for the first hour of a store with none (every upgraded install, and a restart after the files were deleted). The
               check is one hold of the read lock: the hot table's fingerprints and a file-exists test for each day. */
            if (!ran && HotDayLacksFileAtStartup(cancellationToken))
            {
                _logger?.LogDebug("A closed day with hot rows has no Query Store day file; running the startup pass");
                await ReconcileQueryStoreDerivedFilesAsync(cancellationToken).ConfigureAwait(false);
                ran = true;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutting down: a read reads the bounds it needs. */
        }

        return ran;
    }

    /// <summary>The start's check for a closed day with hot rows and no hot day file (#9994). A fault is logged and means no: the hourly pass builds the files.</summary>
    private bool HotDayLacksFileAtStartup(CancellationToken cancellationToken)
    {
        try
        {
            return QueryStoreHotDayFiles.AnyClosedDayLacksFile(_duckDb, _archivePath, today: null, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not SimulatedKillException)
        {
            _logger?.LogWarning(ex, "Could not check the Query Store hot day files at startup; the hourly pass builds them");
            return false;
        }
    }

    /// <summary>
    /// #12229: warms what a process's first analysis comparison would read cold: Query Store archive footers
    /// (<see cref="ArchiveIdBounds.WarmAsync"/>), table archive spans (<see cref="DuckDbInitializer.WarmArchiveSpansAsync"/>)
    /// and the day rows <c>get_object_usage</c> reads (<see cref="DuckDbInitializer.WarmArchiveDayRowsAsync"/>, #12953).
    /// Run at start (after archival and retention) and after the archive changes. Each read takes one limiter slot and
    /// the read lock per file or span, and one for all new day rows, so a writer waits for one read at most. A stop or fault ends it, since the
    /// reader reads what it needs itself. Returns newly read footers and spans, (0, 0) if ended early.
    /// </summary>
    internal async Task<(int Footers, int Spans)> WarmArchiveReadsAsync(CancellationToken cancellationToken)
    {
        try
        {
            var started = System.Diagnostics.Stopwatch.GetTimestamp();
            var floor = DateTime.UtcNow - PerformanceMonitorLite.Analysis.DuckDbFactCollector.CompareCostScanLookback;
            var footers = await ArchiveIdBounds.WarmAsync(
                _duckDb, PerformanceMonitorLite.Analysis.DuckDbFactCollector.TextsTable, floor, cancellationToken).ConfigureAwait(false);
            var spans = await _duckDb.WarmArchiveSpansAsync(DuckDbInitializer.FactPassArchiveSpans, cancellationToken).ConfigureAwait(false);
            var dayRowFiles = await _duckDb.WarmArchiveDayRowsAsync(cancellationToken).ConfigureAwait(false);
            var elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(started);
            /* #12240: logged when the warm read something, or was slow. */
            if (footers > 0 || spans > 0 || dayRowFiles > 0 || elapsed > ReadLockWaitTally.SlowReadThreshold)
            {
                _logger?.LogInformation(
                    "Archive reads warmed: {Footers} footer range file(s), {Spans} archive span(s) and the day rows of {DayRowFiles} Query Store file(s) in {Ms} ms",
                    footers, spans, dayRowFiles, (long)elapsed.TotalMilliseconds);
            }

            return (footers, spans);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* Shutting down: a read reads what it needs. */
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "The archive reads could not be warmed; the first read that needs them reads them");
        }

        return (0, 0);
    }

    private string ResetMarkerPath => Path.Combine(_archivePath, ResetMarkerFileName);
    private string RestoreMarkerPath => Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerFileName);
    private string RestoreMarkerWritingPath => Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerWritingFileName);

    /// <summary>
    /// Removes the archive files a size-triggered reset promoted without reaching its database reset (the
    /// process died in between). The database still holds every row they contain.
    /// </summary>
    private int RemoveUnfinishedResetExports()
    {
        if (!File.Exists(ResetMarkerPath))
        {
            return 0;
        }

        var removed = 0;
        var left = 0;
        foreach (var line in File.ReadAllLines(ResetMarkerPath))
        {
            var path = Path.Combine(_archivePath, line.Trim());
            if (line.Trim().Length == 0 || !File.Exists(path))
            {
                continue;
            }
            try
            {
                File.Delete(path);
                removed++;
            }
            catch (Exception ex)
            {
                left++;
                _logger?.LogError(ex, "Could not remove {File}, left by an archive-and-reset that did not finish; it duplicates rows still in the database", line);
            }
        }

        /* #12596: the marker stays while a file it names is left, so a later pass removes it and compaction leaves it alone. */
        if (left > 0)
        {
            return removed;
        }

        File.Delete(ResetMarkerPath);
        _logger?.LogWarning("An earlier archive-and-reset exported its files but never reset the database; removed {Count} archive file(s) that duplicated rows still in it", removed);
        return removed;
    }

    /// <summary>
    /// <see cref="RemoveUnfinishedResetExports"/>, then a rebuild of the archive views when it removed anything, under the write lock so no
    /// reader sees the gap. The startup views hold a glob for those files, and with the last file behind a glob gone DuckDB fails every
    /// read of that table's view at bind. The hourly cycle rebuilds only at its end, and the size-triggered reset's failure branch never does.
    /// </summary>
    private async Task RemoveUnfinishedResetExportsAndRefreshViewsAsync()
    {
        if (!File.Exists(ResetMarkerPath) && !File.Exists(RestoreMarkerPath))
        {
            return;
        }

        using (_duckDb.AcquireWriteLock())
        {
            var removed = RemoveUnfinishedResetExports();
            if (removed > 0)
            {
                /* Core, not CreateArchiveViewsAsync: this thread holds the write lock, and the lock does not nest. */
                await _duckDb.CreateArchiveViewsCoreAsync();
            }

            /* #12596: a reset whose database file delete failed and could not be undone then is undone here. A restore
               pending after a real reset is not touched: the database has another identity. */
            if (File.Exists(RestoreMarkerPath))
            {
                await _duckDb.TryUndoUnfinishedResetCoreAsync();
            }
        }
    }

    /* #12596: the archive files of a reset that has not finished, by either marker. Compaction leaves them under their own
       names: the recovery removes them by name, and rows merged into another file would stay there twice. */
    private HashSet<string> UnfinishedResetFileNames()
    {
        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (File.Exists(ResetMarkerPath))
        {
            names.UnionWith(File.ReadAllLines(ResetMarkerPath).Select(line => line.Trim()));
        }

        if (PreservedTableRestore.TryReadMarker(_archivePath, out _, out _, out _, out var promotedNames))
        {
            names.UnionWith(promotedNames);
        }

        return names;
    }

    /// <summary>
    /// Discards everything a failed archive-and-reset attempt wrote: its temps, the files it promoted, its
    /// marker and its preserved config copies. The database was not touched, so nothing here is the only copy.
    /// </summary>
    private void DiscardResetAttempt(IEnumerable<(string TempPath, string FinalPath)> exports, IEnumerable<string> promoted, string preserveDir)
    {
        foreach (var (tempPath, _) in exports)
        {
            try { if (File.Exists(tempPath)) File.Delete(tempPath); } catch { /* best effort */ }
        }
        var left = false;
        foreach (var path in promoted)
        {
            try { if (File.Exists(path)) File.Delete(path); }
            catch (Exception ex)
            {
                left = true;
                _logger?.LogError(ex, "Could not remove {File} after a failed archive-and-reset; it duplicates rows still in the database", path);
            }
        }
        /* #12596: the export marker names the file that is left, so it stays until a later pass removes that file. */
        try { if (!left && File.Exists(ResetMarkerPath)) File.Delete(ResetMarkerPath); } catch { /* best effort */ }
        /* The restore marker goes before the directory it names (C6), and its side file with it (C0). */
        try { if (File.Exists(RestoreMarkerPath)) File.Delete(RestoreMarkerPath); } catch { /* best effort */ }
        try { if (File.Exists(RestoreMarkerWritingPath)) File.Delete(RestoreMarkerWritingPath); } catch { /* best effort */ }
        try { if (Directory.Exists(preserveDir)) Directory.Delete(preserveDir, recursive: true); } catch { /* best effort */ }
    }

    /// <summary>#8788: one size-reset entry in the housekeeping history; a no-op without a history.</summary>
    private void RecordReset(string outcome, long? rows, int? files, double? usedMb, string? message) =>
        History?.Record(new StoreHousekeepingEvent(
            DateTime.UtcNow, StoreHousekeepingHistory.KindSizeReset, outcome, rows, files, usedMb, message));

    /// <summary>
    /// Archives ALL data to parquet, then deletes and reinitializes the database, when it exceeds the size threshold.
    /// Data stays queryable through archive views.
    /// <para>#9188: <paramref name="cancellationToken"/> is the shutdown, reaching only the compaction.</para>
    /// <para>#9250: true only when really reset. A deferral or a failure that returns normally is false.</para>
    /// </summary>
    public async Task<bool> ArchiveAllAndResetAsync(CancellationToken cancellationToken = default)
    {
        if (File.Exists(RestoreMarkerPath))
        {
            /* An earlier reset's restore is still pending: a second reset would empty the tables again and
               overwrite the copy. Back off so the size trigger does not log this on every pass. */
            ResetRetryNotBeforeUtc = DateTime.UtcNow + ResetRetryBackoff;
            _logger?.LogError(
                "Database reset deferred: an earlier reset's restore is pending ({Marker}); restart Lite to finish it before another reset",
                RestoreMarkerPath);
            return false;
        }

        if (!await s_archiveLock.WaitAsync(TimeSpan.Zero, CancellationToken.None))
        {
            _logger?.LogDebug("Archive operation already in progress, skipping");
            return false;
        }

        /* #4732: a retry time more than one backoff ahead of the clock can only come from a wall clock that stepped
           backwards after the failed attempt stamped it (the stamp is now + ResetRetryBackoff), so it counts as due
           now; left raw it stopped every size-triggered reset until the clock caught up, while the database kept
           growing past the threshold. */
        var resetNow = DateTime.UtcNow;
        if (resetNow < CollectorCadence.ClampDue(ResetRetryNotBeforeUtc, resetNow, ResetRetryBackoff))
        {
            _logger?.LogDebug("Database reset skipped: the previous attempt failed and its retry is due at {RetryAt:u}", ResetRetryNotBeforeUtc);
            s_archiveLock.Release();
            return false;
        }

        /* Wait for in-flight collections before deleting the database (#2594). The write lock below does NOT
           exclude them: the collection path takes no lock at all, so a reset could delete monitor.duckdb
           underneath a collector that was still writing - which is what happened in the field, via a
           tab-open collection that is sequenced against nothing.

           Null means a collection outlasted the drain timeout, and the right response is to DEFER. This is
           size-triggered, the store is a little over a soft threshold, and the next tick will try again;
           resetting on schedule matters far less than not resetting under a live collector. */
        var gateHeld = Stopwatch.StartNew();
        var resetScope = await CollectionResetGate.TryBeginResetAsync(CancellationToken.None);

        if (resetScope is null)
        {
            _logger?.LogInformation(
                "Database reset deferred: {InFlight} collection(s) still running. It will be retried on the " +
                "next archival check.",
                CollectionResetGate.CollectionsInFlight);
            s_archiveLock.Release();
            return false;
        }

        IsArchiving = true;
        /* #8788: the data in the store when the reset started, for the housekeeping history. */
        var usedMbAtStart = History is null ? null : _duckDb.GetUsedDataSizeMb();
        /* The preserved copy sits under the archive folder, not in %TEMP%, so it survives whatever clears the
           temp folder and startup finds it next to the marker that names it. Archive scans read the folder's top
           level only (GetFiles(_archivePath, "*.parquet"); DuckDB's * does not cross a slash), so a
           subdirectory is never read as archive data. */
        var preserveDirName = $"{PreservedTableRestore.PreserveDirectoryPrefix}{Guid.NewGuid():N}";
        var preserveDir = Path.Combine(_archivePath, preserveDirName);
        var preservedFiles = new Dictionary<string, string>();
        var exports = new List<(string TempPath, string FinalPath)>();
        var promoted = new List<string>();
        var resetStarted = false;
        /* #9250: true once the store file was really deleted and reinitialized, so the caller can tell a reset from a
           deferral or a failure that also return normally. */
        var storeWasReset = false;
        var reconcileDerivedFiles = false;
        string? preId = null;
        long exportedRows = 0;

        /* #5733: the gate is released the moment the reset proper is done, not at the end of the method. Called from
           the success path before compaction and again from the finally for every other exit; the second call finds
           the flag set and does nothing, so the gate is released and the line logged exactly once on every path. */
        var gateReleased = false;
        void ReleaseCollectionGate()
        {
            if (gateReleased) return;
            gateReleased = true;
            resetScope.Dispose();
            _logger?.LogInformation(
                "Database reset held collection for {Seconds:F1} s ({Tables} tables, {Rows} rows)",
                gateHeld.Elapsed.TotalSeconds, exports.Count, exportedRows);
        }

        try
        {
            await RemoveUnfinishedResetExportsAndRefreshViewsAsync();

            /* #12596: a file of an earlier attempt is still beside the database. This attempt's marker would replace the one
               that names it, and the reset would leave its rows counted twice for good. */
            if (File.Exists(ResetMarkerPath))
            {
                ResetRetryNotBeforeUtc = DateTime.UtcNow + ResetRetryBackoff;
                _logger?.LogError("Database reset deferred: archive files of an earlier attempt could not be removed ({Marker}). The next attempt is at {RetryAt:u}",
                    ResetMarkerPath, ResetRetryNotBeforeUtc);
                return false;
            }

            await RecoverInterruptedArchiveWorkAsync(unbounded: true);

            /* The reset exports every table and checkpoints; the same once-per-pass volume check (#5377). */
            _duckDb.WarnIfDataVolumeLow(LastCompactionLargestNeedBytes);

            var timestamp = DateTime.UtcNow.ToString("yyyyMMdd_HHmm");

            _logger?.LogInformation("Archiving ALL data to Parquet (prefix: {Timestamp}) and resetting database", timestamp);

            (long Rows, long NewestId) backfilledAtExport = default;

            /* One table's rows to a .tmp beside the final name, over the one a first export of the table wrote. The caller holds the write lock. */
            async Task ExportForResetAsync(DuckDBConnection connection, string table)
            {
                BeforeTableExportForTests?.Invoke(table);

                using var countCmd = connection.CreateCommand();
                countCmd.CommandText = $"SELECT COUNT(*) FROM {table}";
                var rowCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(CancellationToken.None));
                if (rowCount == 0) return;

                /* Export all rows to a uniquely-named parquet file.
                   No merging needed — each reset produces a new file.
                   Archive views use glob (*_table.parquet) to pick up all files. */
                var parquetPath = Path.Combine(_archivePath, $"{timestamp}_{table}.parquet")
                    .Replace("\\", "/");
                var tempParquetPath = parquetPath + ".tmp";

                /* Tracked BEFORE the COPY runs: DuckDB keeps the partial file when a COPY fails partway
                   through its query, and DiscardResetAttempt removes every tracked temp. Added after the
                   COPY, a table whose export threw left its partial file on disk on every attempt, which
                   the 15-minute backoff repeats up to 96 times a day. */
                if (!exports.Contains((tempParquetPath, parquetPath))) exports.Add((tempParquetPath, parquetPath));

                await WithRaisedCopyMemoryLimit(connection, async () =>
                {
                    using var exportCmd = connection.CreateCommand();
                    /* #9241: through the vh_ view for a table whose query text is kept in a dimension, so the file carries the text on every row. */
                    exportCmd.CommandText = $"COPY (SELECT * FROM {LiteTextDimensions.HotSource(table)}) TO '{EscapeSqlPath(tempParquetPath)}' ({ParquetCompaction.ArchiveCopyOptions})";
                    await exportCmd.ExecuteNonQueryAsync();
                });

                exportedRows += rowCount;
                _logger?.LogInformation("Archived {Count} rows from {Table}", rowCount, table);
            }

            /* Export everything under the write lock. Each table goes to a .tmp beside its final name, and
               nothing is promoted until every export and every config save has succeeded: a table whose
               export fails (out of memory, a full disk, an I/O error) still has its rows only in the
               database, so the reset below must not run, and a COPY the process died inside must not leave
               a truncated file that matches the archive glob. One such file fails the table's archive view
               at bind, which hides every archived month of that table. */
            var exportsSucceeded = true;
            string? exportError = null;
            using (_duckDb.AcquireWriteLock())
            {
                using var connection = _duckDb.CreateConnection();
                await connection.OpenAsync(CancellationToken.None);

                foreach (var (table, _) in ArchivableTables)
                {
                    try
                    {
                        /* #5731: a journal that survives the (unbounded) recovery above is one it could not finish: an
                           earlier export's promoted file already holds this table's rows. Exporting the table again
                           would put them in a second archive file, and every v_<table> read would count them twice;
                           skipping the table and resetting anyway would drop them. So this attempt is abandoned like
                           a failed export: every row stays in the database and the retry backoff applies. */
                        if (File.Exists(PendingArchivePath(table)))
                        {
                            exportsSucceeded = false;
                            _logger?.LogWarning("Skipping {Table}: the journal of an earlier interrupted export is still there and could not be finished; the database is not reset", table);
                            break;
                        }

                        if (table == UngatedArchivableTable) continue;

                        await ExportForResetAsync(connection, table);
                        if (table == BackfilledTable) backfilledAtExport = await BackfilledTableStateAsync(connection);
                    }
                    catch (Exception ex)
                    {
                        exportsSucceeded = false;
                        exportError = $"{table}: {ex.Message}";
                        _logger?.LogError(ex, "Failed to archive table {Table}; the database is not reset", table);
                        break;
                    }
                }
            }

            if (!exportsSucceeded)
            {
                DiscardResetAttempt(exports, promoted, preserveDir);
                ResetRetryNotBeforeUtc = DateTime.UtcNow + ResetRetryBackoff;
                _logger?.LogWarning("Database reset abandoned: an export failed, so every row stays in the database and no archive file was added. The next attempt is at {RetryAt:u}",
                    ResetRetryNotBeforeUtc);
                RecordReset(StoreHousekeepingHistory.OutcomeFailed, null, null, usedMbAtStart,
                    $"The export failed, so no data was moved and the store was not reset. {exportError}");
                return false;
            }

            /* Everything is on disk. Name the files about to be promoted before promoting them: if the
               process dies between here and the reset, the next archival run removes them, because the
               database still holds every row they contain. */
            File.WriteAllLines(ResetMarkerPath, exports.Select(e => Path.GetFileName(e.FinalPath)));

            if (BetweenPreserveCopyAndResetForTests is { } betweenLocks)
            {
                await betweenLocks().ConfigureAwait(false);
            }

            /* Promoting every export, clearing the tables and putting the preserved config rows back share one
               write lock (#4824). A view is the table UNION ALL its archive glob, so a promoted file is in every
               read at once: released between the promote and the reset, a reader would count every row in the
               table and in the files. Released between the reset and the restore, a reader would read the
               preserved tables, which the reset just emptied, with none of their rows. The reset is the Core form
               because the lock does not nest, and a failure before it removes the promoted files inside the lock
               too, so a reader never finds files the tables still cover. */
            var allRestoresSucceeded = true;

            /* The plan regression generation moves before the lock is taken (#9994), so a read by day between two holds ends at its next
               hold. The reset resumes it, and the finally below does on every other exit. */
            _duckDb.StopPlanRegressionReads();
            using (_duckDb.AcquireWriteLock())
            {
                try
                {
                    /* #13366: exported here, not with the others, so an alert recorded or dismissed since the first lock is in the file.
                       The marker is written again before the first promote, because it must name every file. */
                    using (var lateConnection = _duckDb.CreateConnection())
                    {
                        await lateConnection.OpenAsync(CancellationToken.None);
                        await ExportForResetAsync(lateConnection, UngatedArchivableTable);

                        /* The backfill's done markers are copied below, so a slice missing from the file would never be collected again. */
                        if (await BackfilledTableStateAsync(lateConnection) != backfilledAtExport)
                        {
                            await ExportForResetAsync(lateConnection, BackfilledTable);
                            exportedRows -= backfilledAtExport.Rows;
                        }
                    }
                    File.WriteAllLines(ResetMarkerPath, exports.Select(e => Path.GetFileName(e.FinalPath)));

                    foreach (var (tempPath, finalPath) in exports)
                    {
                        MoveWithRetry(tempPath, finalPath);
                        promoted.Add(finalPath);
                    }

                    BeforeDatabaseResetForTests?.Invoke();

                    /* Copy the preserved tables now, inside the lock the reset runs under, so a row written between
                       the export lock and this one is neither lost nor brought back after a delete. A throw here
                       is before resetStarted: the attempt is discarded and the database keeps every row (C0). */
                    Directory.CreateDirectory(preserveDir);
                    using (var copyConnection = _duckDb.CreateConnection())
                    {
                        await copyConnection.OpenAsync(CancellationToken.None);

                        /* Flush the WAL into the database file: it then holds nothing the file lacks,
                           which is what lets the reset delete the WAL first. */
                        using (var checkpointCmd = copyConnection.CreateCommand())
                        {
                            checkpointCmd.CommandText = "CHECKPOINT";
                            await checkpointCmd.ExecuteNonQueryAsync(CancellationToken.None);
                        }

                        using (var keptCmd = copyConnection.CreateCommand())
                        {
                            keptCmd.CommandText = KeptEvidenceRequestsSql(HotStoreReset.KeptShareBytes);
                            await keptCmd.ExecuteNonQueryAsync(CancellationToken.None);
                            keptCmd.CommandText = KeptFindingsSql(HotStoreReset.KeptShareBytes);
                            await keptCmd.ExecuteNonQueryAsync(CancellationToken.None);
                        }

                        foreach (var table in PreservedConfigTables)
                        {
                            var rowsSql = PreservedRowsSql(table);
                            using var countCmd = copyConnection.CreateCommand();
                            countCmd.CommandText = $"SELECT COUNT(*) FROM ({rowsSql})";
                            var rowCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(CancellationToken.None));

                            if (table == "analysis_findings")
                            {
                                using var totalCmd = copyConnection.CreateCommand();
                                totalCmd.CommandText = "SELECT COUNT(*) FROM analysis_findings";
                                var leftOut = Convert.ToInt64(await totalCmd.ExecuteScalarAsync(CancellationToken.None)) - rowCount;
                                if (leftOut > 0)
                                {
                                    _logger?.LogInformation("Left out the {Count} oldest analysis findings: the reset keeps the newest up to {Limit} bytes", leftOut, HotStoreReset.KeptShareBytes);
                                }
                            }

                            if (rowCount == 0) continue;

                            var preservePath = Path.Combine(preserveDir, $"{table}.parquet").Replace("\\", "/");
                            await WithRaisedCopyMemoryLimit(copyConnection, async () =>
                            {
                                using var exportCmd = copyConnection.CreateCommand();
                                exportCmd.CommandText = $"COPY ({rowsSql}) TO '{EscapeSqlPath(preservePath)}' ({ParquetCompaction.ArchiveCopyOptions})";
                                await exportCmd.ExecuteNonQueryAsync();
                            });
                            preservedFiles[table] = preservePath;

                            _logger?.LogInformation("Preserved {Count} rows from {Table} for restoration after reset", rowCount, table);
                        }

                        using var identityCmd = copyConnection.CreateCommand();
                        identityCmd.CommandText = "SELECT id FROM store_identity LIMIT 1";
                        preId = await identityCmd.ExecuteScalarAsync(CancellationToken.None) as string;
                    }

                    if (preId == null)
                    {
                        /* Before resetStarted: the attempt is discarded and the database keeps every row. */
                        throw new InvalidOperationException("The database has no store identity; the reset cannot be made recoverable.");
                    }

                    /* The restore marker names the directory and the tables. Until it exists no reset has started,
                       so the database holds every row and a crash leaves at most an orphan directory (C0). Written
                       before the export marker goes: both present means the reset never began, and startup drops
                       the restore without restoring (C1). */
                    PreservedTableRestore.WriteMarker(
                        _archivePath, preserveDirName, preservedFiles.Keys, preId, promoted.Select(p => Path.GetFileName(p)));

                    /* From here the archive files are the only copy, so the export marker goes first. Nuke and
                       reinitialize outside the using-connection scope so all handles are closed. A crash from here
                       to the end of the restore leaves the restore marker, and startup restores idempotently:
                       full database (C2), fresh or missing database (C3), part-restored tables (C4) and
                       fully-restored tables (C5) all converge, because every insert ignores conflicts. */
                    File.Delete(ResetMarkerPath);
                    resetStarted = true;
                    BeforeDatabaseFileResetForTests?.Invoke();
                    _logger?.LogInformation("Deleting and reinitializing database");
                    /* Here too: the hot rows are in the archive now, also when the reset throws half way (#13953). */
                    _duckDb.BumpArchiveViewGeneration();
                    try
                    {
                        await _duckDb.ResetDatabaseCoreAsync();
                    }
                    catch (StoreFileNotDeletedException)
                    {
                        /* #12596: the database was not replaced, so the attempt is undone before this lock is released. */
                        await _duckDb.UndoResetAfterFailedDeleteCoreAsync();
                        throw;
                    }
                    storeWasReset = true;

                    /* Every live table just lost its rows, so cached archive answers are invalid until re-read. */
                    _duckDb.BumpArchiveViewGeneration();

                    AfterDatabaseResetForTests?.Invoke();

                    /* Restore preserved config rows into the freshly initialized tables. Still under the lock the
                       reset took, and not one of its own (#4824): the tables exist and are empty from the end of
                       the reset until their rows are back, and no reader may read them in between. resetStarted is
                       set, so a failure here is not undone: the archive files are the only copy of the rows now. */
                    if (preservedFiles.Count > 0)
                    {
                        using var connection = _duckDb.CreateConnection();
                        await connection.OpenAsync(CancellationToken.None);
                        foreach (var (table, path) in preservedFiles)
                        {
                            try
                            {
                                BeforePreservedTableRestoreForTests?.Invoke(table);
                                await PreservedTableRestore.RestoreTableAsync(connection, table, path);
                                _logger?.LogInformation("Restored rows to {Table} after database reset", table);
                                AfterPreservedTableRestoredForTests?.Invoke(table);
                            }
                            catch (Exception ex) when (ex is not SimulatedKillException)
                            {
                                allRestoresSucceeded = false;
                                _logger?.LogError(ex, "Failed to restore {Table} from {Path}; the preserved copy is kept and the next start retries", table, path);
                            }
                        }
                    }

                    /* Success: the marker goes first, then the directory. A crash between the two leaves an orphan
                       directory with no marker, which startup sweeps (C6); the reverse order would leave a marker
                       naming a missing directory. On any failure both stay, and the next start retries. */
                    if (allRestoresSucceeded)
                    {
                        try
                        {
                            if (File.Exists(RestoreMarkerPath)) File.Delete(RestoreMarkerPath);
                            if (Directory.Exists(preserveDir))
                                Directory.Delete(preserveDir, recursive: true);
                        }
                        catch (Exception ex)
                        {
                            _logger?.LogWarning(ex, "Could not clean up the preserved copy at {Dir}; the next start removes it", preserveDir);
                        }
                    }
                    else
                    {
                        _logger?.LogError(
                            "Preserved tables were not all restored. The restore marker {Marker} and the copy in {Dir} are kept; the next start retries the restore",
                            RestoreMarkerPath, preserveDir);
                    }
                }
                catch when (!resetStarted)
                {
                    /* The database still holds every row: undo the attempt before the lock is released. The handler
                       below repeats this for a failure from anywhere else in the method; every step here checks
                       that the file is there, so the second pass finds nothing left to remove. */
                    DiscardResetAttempt(exports, promoted, preserveDir);
                    throw;
                }
            }

            _logger?.LogInformation("Database reset complete — archive views now serve all historical data from Parquet");

            /* #8788: the reset's own record, written once the fresh store exists. It goes to a file beside the store, so the
               reset above has not touched the entries before it. A reset whose saved settings did not all come back is
               incomplete: the next start retries the restore. */
            RecordReset(
                allRestoresSucceeded ? StoreHousekeepingHistory.OutcomeOk : StoreHousekeepingHistory.OutcomeIncomplete,
                exportedRows, exports.Count, usedMbAtStart,
                allRestoresSucceeded ? null : "The store was reset, but some saved settings were not all restored. The next start retries the restore.");

            /* The reset proper is done: the database is fresh and initialized, so collection can write to it. The gate
               is released here, before compaction (#5733). Compaction merges each month's new per-cycle files with
               that month's existing merged file, so it grows through the month (seconds on the 1st, minutes by month
               end), and while the gate was held across it every collection round sat waiting for it. s_archiveLock
               and IsArchiving stay held to the end: compaction still must not run against periodic archival, and the
               UI still reads this as archiving. */
            ReleaseCollectionGate();

            /* Compact per-cycle files into monthly parquet files, then refresh the views over the result.
               This runs after the reset rather than before it, so the files the marker above names still
               exist under those names until the reset is through. The merges run on an in-memory DuckDB
               connection and only touch files on disk; the collectors, no longer held by the gate, write to the
               fresh database meanwhile, and each group's swap and view rebuild briefly hold the write
               lock (#4720). */
            _logger?.LogInformation("Compacting parquet files into monthly archives");
            try
            {
                try
                {
                    CompactParquetFiles(reportIdle: true, cancellationToken: cancellationToken);
                }
                finally
                {
                    /* Also when compaction throws (#4720): months it already swapped must be readable. The reset moved the rows
                       number of every table, and each merge that kept its rows left it (#13953). */
                    await _duckDb.RefreshArchiveViewsAfterPassAsync();
                }
            }
            catch (Exception compactEx)
            {
                /* Compaction is best-effort (merging per-cycle parquet into monthly files); a failure
                   must not fail the reset. Logged so a stuck or oversized backlog is visible instead of
                   silently degrading. */
                _logger?.LogError(compactEx, "Parquet compaction failed after the database reset");
            }

            /* #9994: the promoted exports and the compacted months get their derived newest-row files, after the locks and the
               collection gate are released (the build reads every Query Store archive file on one thread). */
            reconcileDerivedFiles = true;
        }
        catch (Exception ex) when (!resetStarted)
        {
            /* The database still holds every row. Remove what this attempt wrote so the rows are not counted
               twice, and try again after the backoff. */
            DiscardResetAttempt(exports, promoted, preserveDir);
            ResetRetryNotBeforeUtc = DateTime.UtcNow + ResetRetryBackoff;
            _logger?.LogError(ex, "Archive-all-and-reset failed before the database was reset; its archive files were removed and the next attempt is at {RetryAt:u}",
                ResetRetryNotBeforeUtc);
            RecordReset(StoreHousekeepingHistory.OutcomeFailed, null, null, usedMbAtStart, $"The reset failed before the store was touched. {ex.Message}");
        }
        catch (StoreFileNotDeletedException ex)
        {
            ResetRetryNotBeforeUtc = DateTime.UtcNow + ResetRetryBackoff;
            _logger?.LogError(ex, "Archive-all-and-reset could not delete the database file, so no data left the database. The next attempt is at {RetryAt:u}",
                ResetRetryNotBeforeUtc);
            RecordReset(StoreHousekeepingHistory.OutcomeFailed, null, null, usedMbAtStart, $"The database file could not be deleted, so the store was not reset. {ex.Message}");
        }
        catch (Exception ex)
        {
            ResetRetryNotBeforeUtc = DateTime.UtcNow + ResetRetryBackoff;
            _logger?.LogError(ex, "Archive-all-and-reset failed after the reset began. The restore marker {Marker} and the copy in {Dir} are kept; the next start retries the restore",
                RestoreMarkerPath, preserveDir);
            RecordReset(StoreHousekeepingHistory.OutcomeFailed, null, null, usedMbAtStart,
                $"The reset failed after it began. The next start retries the restore. {ex.Message}");
        }
        finally
        {
            IsArchiving = false;
            ReleaseCollectionGate();
            s_archiveLock.Release();
            /* Resumes the plan regression generation on every exit (#9994); a call that stopped none leaves it as it is. */
            _duckDb.ResumePlanRegressionReads();
        }

        if (reconcileDerivedFiles)
        {
            await ReconcileQueryStoreDerivedFilesAsync(cancellationToken);
        }

        return storeWasReset;
    }

}
