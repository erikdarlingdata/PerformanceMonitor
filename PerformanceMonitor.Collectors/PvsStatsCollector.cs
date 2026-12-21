/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Accelerated Database Recovery persistent version store (PVS) pressure, one row per database, from
/// <c>sys.dm_tran_persistent_version_store_stats</c> (#1951). ADR keeps its version store INSIDE the user database, so a
/// transaction that pins version cleanup grows the data files with nothing in the size telemetry explaining why. This
/// collector is the explanation, beside database_size_stats.
/// <para>Sources: learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-objects/sys-dm-tran-persistent-version-store-stats
/// (columns, the one version-gated column), learn.microsoft.com/en-us/sql/relational-databases/accelerated-database-recovery-troubleshoot
/// (size denominator), and learn.microsoft.com/en-us/sql/relational-databases/system-catalog-views/sys-databases-transact-sql
/// (<c>is_accelerated_database_recovery_on</c>).</para>
/// <para>Microsoft's published diagnostic query resolves a wall-clock time and a session id with two LEFT JOINs that never
/// match, reproduced against a live ADR database on SQL Server 2025 (#1951):</para>
/// <list type="bullet">
/// <item><description><c>ON pvss.oldest_active_transaction_id = dt.transaction_id</c> joins two DIFFERENT ID SPACES. The PVS
/// column is an internal sequence number in the band of <c>min_transaction_timestamp</c>, not an engine transaction id.</description></item>
/// <item><description><c>ON pvss.min_transaction_timestamp = asdt.transaction_sequence_num</c> has the right ID space but the
/// wrong value: <c>min_transaction_timestamp</c> is a cleanup LOW-WATER MARK, so equality holds only by coincidence.</description></item>
/// </list>
/// <para>So there is no <c>oldest_active_transaction_begin_time</c> or snapshot session/elapsed pair: structurally NULL columns
/// under a header promising "the transaction holding cleanup back" would read as "nothing is holding it". What IS collected
/// supports MS's documented path without a join: <c>current_aborted_transaction_count</c>, <c>oldest_active_transaction_id</c>
/// against <c>oldest_aborted_transaction_id</c> (same ID space, compared to each other), and the six
/// <c>pvs_off_row_page_skipped_*</c> counters. Three attribute a stuck cleanup: <c>..._low_water_mark</c> to a long query on a
/// secondary, <c>..._min_useful_xts</c> to a long snapshot scan, <c>..._oldest_aborted_xdesid</c> to aborted transactions. The
/// snapshot counter really is <c>..._min_useful_xts</c> and not <c>..._oldest_snapshot</c>, which the troubleshooting flow never
/// reads, so the grids label it "Skipped: Snapshot". The other three are collected but not surfaced, and MS says
/// <c>..._transaction_not_cleaned</c> "can be ignored when troubleshooting large PVS issues".</para>
/// <para>Units: the DMV reports KB and the size columns are converted to MB to match database_size_stats. MS documents
/// <c>persistent_version_store_size_kb</c> as the OFF-ROW versions only, so it STRUCTURALLY understates total version space
/// and every surface presenting it says "off-row".</para>
/// <para>Version gate: the DMV is SQL Server 2019 (15.x)+, so <see cref="AppliesTo"/> gates on major version 15 (unknown 0 assumes
/// newest, and Azure SQL DB / Managed Instance are never gated, the condition <see cref="QueryStoreCollector"/> uses).</para>
/// <para>One version-gated COLUMN: <c>pvs_off_row_page_skipped_oldest_aborted_xdesid</c> is 2022+. On 2019 it is a typed NULL so
/// the payload shape is identical on every version. Columns are enumerated and never <c>SELECT *</c>, which MS warns against.</para>
/// <para>Azure SQL DB is a SEPARATE query text. ADR is always enabled there. The DMV is database-scoped (MS's Azure variant
/// filters <c>database_id IN (DB_ID(), 2)</c>), and <c>sys.master_files</c> is not documented for SQL DB, so the Azure text uses
/// <c>sys.database_files</c>. The ADR flag CANNOT be joined by id: on Azure SQL Database <c>sys.databases.database_id</c> is
/// unique within the logical server while <c>DB_ID()</c> and every other system view's <c>database_id</c> are unique only
/// within the database or pool, so an <c>ON d.database_id = pvss.database_id</c> inner join drops the row and the collector
/// silently writes NOTHING. The flag is read by NAME (<c>d.name = DB_NAME()</c>). The Azure text scopes to <c>DB_ID()</c>
/// and drops MS's tempdb row, since the host runs it once per monitored database. Managed Instance takes the on-prem path.</para>
/// <para>One row per database: dropping the two unsound joins removes the row-multiplication hazard (MS's snapshot join uses
/// <c>OR</c> across two timestamps and can return two rows, doubling every downstream aggregate). The one <c>OUTER APPLY</c> is a
/// scalar aggregate over <c>sys.master_files</c> with no GROUP BY and returns exactly one row, so CROSS APPLY would behave
/// the same.</para>
/// <para>NULL cleaner END times are SEMANTIC: MS documents that a start time without an end time means PVS cleanup is ongoing.
/// They are stored as read, with no sentinel, because that is the best "cleanup is stuck" signal.</para>
/// <para>The transaction-ID columns (<c>oldest_active_transaction_id</c>, <c>oldest_aborted_transaction_id</c>,
/// <c>min_transaction_timestamp</c>, <c>secondary_low_water_mark</c>) are internal identifiers, not wall-clock values or
/// durations, so no surface charts them raw. MS's flow compares them against each other: an
/// <c>oldest_aborted_transaction_id</c> much lower than <c>oldest_active_transaction_id</c> means an old aborted transaction
/// blocks cleanup.</para>
/// <para>NOT gated on <c>is_accelerated_database_recovery_on = 1</c>: MS's PVS-filegroup-move procedure disables ADR and then
/// watches this DMV drain, so rows outlive the setting. The flag is collected alongside the size as inventory.</para>
/// <para>The <c>sys.databases</c> join is INNER on purpose. The DMV returns hidden internal databases a user connection cannot
/// resolve (ids 32761, 32762, 32767, the last unnamed), permanently zero. Under a LEFT JOIN they appeared or vanished with the
/// exclusion list, because <c>NULL NOT IN (...)</c> is UNKNOWN. The inner join keeps the row set deterministic.</para>
/// <para>Permissions: <c>VIEW SERVER STATE</c> on 2019. 2022+ documents <c>VIEW SERVER PERFORMANCE STATE</c>, which
/// <c>VIEW SERVER STATE</c> implies, and the product already requires the latter. On Azure SQL DB's Basic/S0/S1 objectives
/// and in elastic pools, membership in <c>##MS_ServerPerformanceStateReader##</c> is required.</para>
/// </summary>
public sealed class PvsStatsCollector : CollectorDefinitionBase<PvsStatsCollector.Row>
{
    public static PvsStatsCollector Instance { get; } = new();

    private PvsStatsCollector()
    {
    }

    public readonly record struct Row(
        string? DatabaseName,
        int DatabaseId,
        bool? IsAcceleratedDatabaseRecoveryOn,
        short? PvsFilegroupId,
        decimal? PersistentVersionStoreSizeMb,
        decimal? OnlineIndexVersionStoreSizeMb,
        decimal? DatabaseDataSizeMb,
        long? CurrentAbortedTransactionCount,
        long? OldestActiveTransactionId,
        long? OldestAbortedTransactionId,
        long? MinTransactionTimestamp,
        long? OnlineIndexMinTransactionTimestamp,
        long? SecondaryLowWaterMark,
        DateTime? OffrowVersionCleanerStartTime,
        DateTime? OffrowVersionCleanerEndTime,
        DateTime? AbortedVersionCleanerStartTime,
        DateTime? AbortedVersionCleanerEndTime,
        long? PvsOffRowPageSkippedLowWaterMark,
        long? PvsOffRowPageSkippedTransactionNotCleaned,
        long? PvsOffRowPageSkippedOldestActiveXdesid,
        long? PvsOffRowPageSkippedMinUsefulXts,
        long? PvsOffRowPageSkippedOldestSnapshot,
        long? PvsOffRowPageSkippedOldestAbortedXdesid);

    /// <summary>
    /// Selected as the real column on 2022+ and as a typed NULL below it, spliced into both query texts at
    /// <c>/*SKIPPED_OLDEST_ABORTED*/</c> so the payload shape never varies by version.
    /// </summary>
    private const string SkippedOldestAbortedColumn =
        "pvss.pvs_off_row_page_skipped_oldest_aborted_xdesid";

    private const string SkippedOldestAbortedNull =
        "CONVERT(bigint, NULL)";

    private const string OnPremQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    database_name =
        d.name,
    database_id =
        pvss.database_id,
    is_accelerated_database_recovery_on =
        d.is_accelerated_database_recovery_on,
    pvs_filegroup_id =
        pvss.pvs_filegroup_id,
    persistent_version_store_size_mb =
        CONVERT(decimal(19,2), pvss.persistent_version_store_size_kb / 1024.0),
    online_index_version_store_size_mb =
        CONVERT(decimal(19,2), pvss.online_index_version_store_size_kb / 1024.0),
    database_data_size_mb =
        CONVERT(decimal(19,2), df.total_db_size_kb / 1024.0),
    current_aborted_transaction_count =
        pvss.current_aborted_transaction_count,
    oldest_active_transaction_id =
        pvss.oldest_active_transaction_id,
    oldest_aborted_transaction_id =
        pvss.oldest_aborted_transaction_id,
    min_transaction_timestamp =
        pvss.min_transaction_timestamp,
    online_index_min_transaction_timestamp =
        pvss.online_index_min_transaction_timestamp,
    secondary_low_water_mark =
        pvss.secondary_low_water_mark,
    offrow_version_cleaner_start_time =
        pvss.offrow_version_cleaner_start_time,
    offrow_version_cleaner_end_time =
        pvss.offrow_version_cleaner_end_time,
    aborted_version_cleaner_start_time =
        pvss.aborted_version_cleaner_start_time,
    aborted_version_cleaner_end_time =
        pvss.aborted_version_cleaner_end_time,
    pvs_off_row_page_skipped_low_water_mark =
        pvss.pvs_off_row_page_skipped_low_water_mark,
    pvs_off_row_page_skipped_transaction_not_cleaned =
        pvss.pvs_off_row_page_skipped_transaction_not_cleaned,
    pvs_off_row_page_skipped_oldest_active_xdesid =
        pvss.pvs_off_row_page_skipped_oldest_active_xdesid,
    pvs_off_row_page_skipped_min_useful_xts =
        pvss.pvs_off_row_page_skipped_min_useful_xts,
    pvs_off_row_page_skipped_oldest_snapshot =
        pvss.pvs_off_row_page_skipped_oldest_snapshot,
    pvs_off_row_page_skipped_oldest_aborted_xdesid =
        /*SKIPPED_OLDEST_ABORTED*/
FROM sys.dm_tran_persistent_version_store_stats AS pvss
JOIN sys.databases AS d
  ON d.database_id = pvss.database_id
OUTER APPLY
(
    /* #5644 W5: sys.master_files holds tempdb's size at startup (32 GB against a live 44 GB in the audit), so
       database_id 2 reads its live size from tempdb.sys.database_files instead. The two legs are exclusive
       on database_id, and the aggregate stays scalar: exactly one row, so this cannot multiply the PVS rows. */
    SELECT
        total_db_size_kb =
            SUM(sz.size * 8.0)
    FROM
    (
        SELECT
            mf.size
        FROM sys.master_files AS mf
        WHERE mf.database_id = pvss.database_id
        AND   mf.database_id <> 2
        AND   mf.state = 0 /*ONLINE*/
        AND   mf.type = 0 /*ROWS*/

        UNION ALL

        SELECT
            tdbf.size
        FROM tempdb.sys.database_files AS tdbf
        WHERE pvss.database_id = 2
        AND   tdbf.state = 0 /*ONLINE*/
        AND   tdbf.type = 0 /*ROWS*/
    ) AS sz
) AS df
WHERE 1 = 1
/*EXCLUSION_FILTER*/
ORDER BY
    pvss.persistent_version_store_size_kb DESC
OPTION(RECOMPILE);";

    private const string AzureSqlDbQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    database_name =
        DB_NAME(),
    database_id =
        pvss.database_id,
    is_accelerated_database_recovery_on =
        (
            SELECT
                d.is_accelerated_database_recovery_on
            FROM sys.databases AS d
            WHERE d.name = DB_NAME()
        ),
    pvs_filegroup_id =
        pvss.pvs_filegroup_id,
    persistent_version_store_size_mb =
        CONVERT(decimal(19,2), pvss.persistent_version_store_size_kb / 1024.0),
    online_index_version_store_size_mb =
        CONVERT(decimal(19,2), pvss.online_index_version_store_size_kb / 1024.0),
    database_data_size_mb =
        CONVERT(decimal(19,2), df.total_db_size_kb / 1024.0),
    current_aborted_transaction_count =
        pvss.current_aborted_transaction_count,
    oldest_active_transaction_id =
        pvss.oldest_active_transaction_id,
    oldest_aborted_transaction_id =
        pvss.oldest_aborted_transaction_id,
    min_transaction_timestamp =
        pvss.min_transaction_timestamp,
    online_index_min_transaction_timestamp =
        pvss.online_index_min_transaction_timestamp,
    secondary_low_water_mark =
        pvss.secondary_low_water_mark,
    offrow_version_cleaner_start_time =
        pvss.offrow_version_cleaner_start_time,
    offrow_version_cleaner_end_time =
        pvss.offrow_version_cleaner_end_time,
    aborted_version_cleaner_start_time =
        pvss.aborted_version_cleaner_start_time,
    aborted_version_cleaner_end_time =
        pvss.aborted_version_cleaner_end_time,
    pvs_off_row_page_skipped_low_water_mark =
        pvss.pvs_off_row_page_skipped_low_water_mark,
    pvs_off_row_page_skipped_transaction_not_cleaned =
        pvss.pvs_off_row_page_skipped_transaction_not_cleaned,
    pvs_off_row_page_skipped_oldest_active_xdesid =
        pvss.pvs_off_row_page_skipped_oldest_active_xdesid,
    pvs_off_row_page_skipped_min_useful_xts =
        pvss.pvs_off_row_page_skipped_min_useful_xts,
    pvs_off_row_page_skipped_oldest_snapshot =
        pvss.pvs_off_row_page_skipped_oldest_snapshot,
    pvs_off_row_page_skipped_oldest_aborted_xdesid =
        /*SKIPPED_OLDEST_ABORTED*/
FROM sys.dm_tran_persistent_version_store_stats AS pvss
OUTER APPLY
(
    SELECT
        total_db_size_kb =
            SUM(dbf.size * 8.0)
    FROM sys.database_files AS dbf
    WHERE dbf.state = 0 /*ONLINE*/
    AND   dbf.type = 0 /*ROWS*/
) AS df
WHERE pvss.database_id = DB_ID()
OPTION(RECOMPILE);";

    public override string Name => "pvs_stats";

    public override string TargetTable => "pvs_stats";

    /// <summary>
    /// SQL Server 2019 (15.x) introduced <c>sys.dm_tran_persistent_version_store_stats</c>, so the collector is gated off below
    /// it. Unknown version (0) assumes newest and Azure SQL DB / Managed Instance are never version-gated.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.MeetsMinimumVersion(15, unknownIsNewest: true);

    /// <summary>
    /// #7699 item 7: the empty answer of get_pvs_stats on a server with no PVS rows. A version below SQL Server 2019 has no
    /// persistent version store (the same gate as <see cref="AppliesTo"/>), a fact about the version and not about collection.
    /// Any other server has not completed a cycle. Both products' tools say it through here.
    /// </summary>
    public static string NoRowsMessage(CollectorTargetInfo target) =>
        Instance.AppliesTo(target)
            ? "No PVS data collected for this server yet: its pvs_stats collector has not completed a cycle."
            : "This SQL Server version has no persistent version store (it arrived in SQL Server 2019), so there is nothing to collect.";

    /// <summary>
    /// Per-database on Azure SQL DB only (#7165). The Azure query is database-scoped (<c>pvss.database_id = DB_ID()</c>) and a
    /// logical-server registration names no database, so one connection to <c>master</c> read master's version store and no user
    /// database's. The host connects to each database, as database_size_stats does (#5498). On the on-prem/MI path the DMV is
    /// instance-wide, so one query covers the server.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        /* MS documents pvs_off_row_page_skipped_oldest_aborted_xdesid as 2022+; every other column spans
           the whole 2019..2025/Azure range. Azure SQL DB and MI always have it. */
        var target = context.Target;
        bool has2022Column = target.MeetsMinimumVersion(16, unknownIsNewest: true);

        string skippedOldestAborted = has2022Column
            ? SkippedOldestAbortedColumn
            : SkippedOldestAbortedNull;

        if (target.IsAzureSqlDb)
        {
            return new CollectorQuery(
                AzureSqlDbQueryText.Replace("/*SKIPPED_OLDEST_ABORTED*/", skippedOldestAborted, StringComparison.Ordinal));
        }

        var (exclusionClause, exclusionParameters) =
            DatabaseExclusionFilter.Build(context.ExcludedDatabases, "d.name");

        string text = OnPremQueryText
            .Replace("/*SKIPPED_OLDEST_ABORTED*/", skippedOldestAborted, StringComparison.Ordinal)
            .Replace("/*EXCLUSION_FILTER*/", exclusionClause, StringComparison.Ordinal);

        return new CollectorQuery(text, exclusionParameters);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_id", CollectorColumnType.Integer),
        new CollectorColumn("is_accelerated_database_recovery_on", CollectorColumnType.Boolean),
        new CollectorColumn("pvs_filegroup_id", CollectorColumnType.SmallInt),
        new CollectorColumn("persistent_version_store_size_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("online_index_version_store_size_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("database_data_size_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("current_aborted_transaction_count", CollectorColumnType.BigInt),
        new CollectorColumn("oldest_active_transaction_id", CollectorColumnType.BigInt),
        new CollectorColumn("oldest_aborted_transaction_id", CollectorColumnType.BigInt),
        new CollectorColumn("min_transaction_timestamp", CollectorColumnType.BigInt),
        new CollectorColumn("online_index_min_transaction_timestamp", CollectorColumnType.BigInt),
        new CollectorColumn("secondary_low_water_mark", CollectorColumnType.BigInt),
        new CollectorColumn("offrow_version_cleaner_start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("offrow_version_cleaner_end_time", CollectorColumnType.Timestamp),
        new CollectorColumn("aborted_version_cleaner_start_time", CollectorColumnType.Timestamp),
        new CollectorColumn("aborted_version_cleaner_end_time", CollectorColumnType.Timestamp),
        new CollectorColumn("pvs_off_row_page_skipped_low_water_mark", CollectorColumnType.BigInt),
        new CollectorColumn("pvs_off_row_page_skipped_transaction_not_cleaned", CollectorColumnType.BigInt),
        new CollectorColumn("pvs_off_row_page_skipped_oldest_active_xdesid", CollectorColumnType.BigInt),
        new CollectorColumn("pvs_off_row_page_skipped_min_useful_xts", CollectorColumnType.BigInt),
        new CollectorColumn("pvs_off_row_page_skipped_oldest_snapshot", CollectorColumnType.BigInt),
        new CollectorColumn("pvs_off_row_page_skipped_oldest_aborted_xdesid", CollectorColumnType.BigInt),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                DatabaseName: reader.IsDBNull(0) ? null : reader.GetString(0),
                DatabaseId: Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture),
                IsAcceleratedDatabaseRecoveryOn: reader.IsDBNull(2) ? null : reader.GetBoolean(2),
                PvsFilegroupId: reader.IsDBNull(3) ? null : Convert.ToInt16(reader.GetValue(3), CultureInfo.InvariantCulture),
                PersistentVersionStoreSizeMb: reader.IsDBNull(4) ? null : reader.GetDecimal(4),
                OnlineIndexVersionStoreSizeMb: reader.IsDBNull(5) ? null : reader.GetDecimal(5),
                DatabaseDataSizeMb: reader.IsDBNull(6) ? null : reader.GetDecimal(6),
                CurrentAbortedTransactionCount: reader.IsDBNull(7) ? null : Convert.ToInt64(reader.GetValue(7), CultureInfo.InvariantCulture),
                OldestActiveTransactionId: reader.IsDBNull(8) ? null : Convert.ToInt64(reader.GetValue(8), CultureInfo.InvariantCulture),
                OldestAbortedTransactionId: reader.IsDBNull(9) ? null : Convert.ToInt64(reader.GetValue(9), CultureInfo.InvariantCulture),
                MinTransactionTimestamp: reader.IsDBNull(10) ? null : Convert.ToInt64(reader.GetValue(10), CultureInfo.InvariantCulture),
                OnlineIndexMinTransactionTimestamp: reader.IsDBNull(11) ? null : Convert.ToInt64(reader.GetValue(11), CultureInfo.InvariantCulture),
                SecondaryLowWaterMark: reader.IsDBNull(12) ? null : Convert.ToInt64(reader.GetValue(12), CultureInfo.InvariantCulture),
                OffrowVersionCleanerStartTime: reader.IsDBNull(13) ? null : reader.GetDateTime(13),
                OffrowVersionCleanerEndTime: reader.IsDBNull(14) ? null : reader.GetDateTime(14),
                AbortedVersionCleanerStartTime: reader.IsDBNull(15) ? null : reader.GetDateTime(15),
                AbortedVersionCleanerEndTime: reader.IsDBNull(16) ? null : reader.GetDateTime(16),
                PvsOffRowPageSkippedLowWaterMark: reader.IsDBNull(17) ? null : Convert.ToInt64(reader.GetValue(17), CultureInfo.InvariantCulture),
                PvsOffRowPageSkippedTransactionNotCleaned: reader.IsDBNull(18) ? null : Convert.ToInt64(reader.GetValue(18), CultureInfo.InvariantCulture),
                PvsOffRowPageSkippedOldestActiveXdesid: reader.IsDBNull(19) ? null : Convert.ToInt64(reader.GetValue(19), CultureInfo.InvariantCulture),
                PvsOffRowPageSkippedMinUsefulXts: reader.IsDBNull(20) ? null : Convert.ToInt64(reader.GetValue(20), CultureInfo.InvariantCulture),
                PvsOffRowPageSkippedOldestSnapshot: reader.IsDBNull(21) ? null : Convert.ToInt64(reader.GetValue(21), CultureInfo.InvariantCulture),
                PvsOffRowPageSkippedOldestAbortedXdesid: reader.IsDBNull(22) ? null : Convert.ToInt64(reader.GetValue(22), CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DatabaseName)                                 /* database_name VARCHAR */
            .Value(row.DatabaseId)                                   /* database_id INTEGER */
            .Value(row.IsAcceleratedDatabaseRecoveryOn)              /* is_accelerated_database_recovery_on BOOLEAN */
            .Value(row.PvsFilegroupId)                               /* pvs_filegroup_id SMALLINT */
            .Value(row.PersistentVersionStoreSizeMb)                 /* persistent_version_store_size_mb DECIMAL(19,2) */
            .Value(row.OnlineIndexVersionStoreSizeMb)                /* online_index_version_store_size_mb DECIMAL(19,2) */
            .Value(row.DatabaseDataSizeMb)                           /* database_data_size_mb DECIMAL(19,2) */
            .Value(row.CurrentAbortedTransactionCount)               /* current_aborted_transaction_count BIGINT */
            .Value(row.OldestActiveTransactionId)                    /* oldest_active_transaction_id BIGINT */
            .Value(row.OldestAbortedTransactionId)                   /* oldest_aborted_transaction_id BIGINT */
            .Value(row.MinTransactionTimestamp)                      /* min_transaction_timestamp BIGINT */
            .Value(row.OnlineIndexMinTransactionTimestamp)           /* online_index_min_transaction_timestamp BIGINT */
            .Value(row.SecondaryLowWaterMark)                        /* secondary_low_water_mark BIGINT */
            .Value(row.OffrowVersionCleanerStartTime)                /* offrow_version_cleaner_start_time TIMESTAMP */
            .Value(row.OffrowVersionCleanerEndTime)                  /* offrow_version_cleaner_end_time TIMESTAMP */
            .Value(row.AbortedVersionCleanerStartTime)               /* aborted_version_cleaner_start_time TIMESTAMP */
            .Value(row.AbortedVersionCleanerEndTime)                 /* aborted_version_cleaner_end_time TIMESTAMP */
            .Value(row.PvsOffRowPageSkippedLowWaterMark)             /* pvs_off_row_page_skipped_low_water_mark BIGINT */
            .Value(row.PvsOffRowPageSkippedTransactionNotCleaned)    /* pvs_off_row_page_skipped_transaction_not_cleaned BIGINT */
            .Value(row.PvsOffRowPageSkippedOldestActiveXdesid)       /* pvs_off_row_page_skipped_oldest_active_xdesid BIGINT */
            .Value(row.PvsOffRowPageSkippedMinUsefulXts)             /* pvs_off_row_page_skipped_min_useful_xts BIGINT */
            .Value(row.PvsOffRowPageSkippedOldestSnapshot)           /* pvs_off_row_page_skipped_oldest_snapshot BIGINT */
            .Value(row.PvsOffRowPageSkippedOldestAbortedXdesid);     /* pvs_off_row_page_skipped_oldest_aborted_xdesid BIGINT */
    }
}
