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
/// ADR persistent version store pressure, one row per database (#1951). The version store lives inside the user database, so
/// pinned cleanup grows data files with nothing in size telemetry to say why.
/// <para>Microsoft's published diagnostic query joins PVS to transaction DMVs on values that never match
/// (<c>oldest_active_transaction_id</c> is another ID space, <c>min_transaction_timestamp</c> is a low-water mark), so no
/// begin-time or session columns are collected. Cleanup is attributed through the aborted-transaction counts and IDs and the
/// <c>pvs_off_row_page_skipped_*</c> counters (the snapshot one really is <c>..._min_useful_xts</c>).</para>
/// <para>KB is converted to MB. The size is off-row versions only, so surfaces say "off-row".</para>
/// <para>SQL Server 2019+ (<see cref="AppliesTo"/>). The <c>..._oldest_aborted_xdesid</c> column is 2022+, a typed NULL before.</para>
/// <para>Azure SQL DB has its own text: <c>sys.database_files</c>, scoped to <c>DB_ID()</c>, and the ADR flag joined by name,
/// because <c>sys.databases.database_id</c> differs from <c>DB_ID()</c> there and an id join silently returns nothing.</para>
/// <para>NULL cleaner end times mean cleanup is running, so they are stored as read. Transaction ID columns are compared, never
/// charted raw. Not gated on ADR being on, as rows outlive a disable. The <c>sys.databases</c> join is INNER, as hidden internal
/// databases would otherwise come and go with the exclusion list (<c>NULL NOT IN</c> is UNKNOWN).</para>
/// <para>Needs <c>VIEW SERVER STATE</c>, and <c>##MS_ServerPerformanceStateReader##</c> on Azure Basic/S0/S1 and elastic pools.</para>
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

    /// <summary>Readers take the newest snapshot as the whole server, so a run is stored in one write (#14196).</summary>
    public override bool StoresPassAsOneBatch => true;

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
