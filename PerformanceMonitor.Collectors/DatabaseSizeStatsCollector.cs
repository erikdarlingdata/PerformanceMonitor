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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-file database sizes for growth trending and capacity planning. Extracted verbatim from
/// Lite's RemoteCollectorService.DatabaseSize.cs. On-prem: one batch stages per-database
/// FILEPROPERTY(SpaceUsed) via a server-side cursor + nested sp_executesql into #file_space, then
/// joins sys.master_files + sys.dm_os_volume_stats (the exclusion filter splices at BOTH the
/// cursor and outer SELECT — same parameters referenced twice).
///
/// <para>Azure SQL DB takes an entirely database-scoped query, run once per database (#5498,
/// <see cref="RunsPerDatabase"/>): the connected database's own <c>sys.database_files</c> and
/// <c>FILEPROPERTY(SpaceUsed)</c>, which MS Learn documents as the canonical way to read file space on that
/// platform and which need only the <c>public</c> role. Nothing on that path reads <c>master</c>,
/// <c>sys.master_files</c> (not documented for Azure SQL DB at all) or <c>sys.dm_os_volume_stats</c> (SQL
/// Server only).</para>
///
/// <para>Deliberately NOT <c>sys.dm_db_file_space_usage</c>, which looks like the natural Azure
/// choice: on Basic/S0/S1 service objectives AND on any database in an elastic pool it requires
/// server-admin, Entra-admin or <c>##MS_ServerStateReader##</c> rather than
/// <c>VIEW DATABASE STATE</c>, so it would fail for exactly the reporter's configuration while
/// appearing to work everywhere else.</para>
/// </summary>
public sealed class DatabaseSizeStatsCollector : CollectorDefinitionBase<DatabaseSizeStatsCollector.Row>
{
    public static DatabaseSizeStatsCollector Instance { get; } = new();

    private DatabaseSizeStatsCollector()
    {
    }

    /// <summary>
    /// <c>DatabaseId</c>, <c>FileId</c> and <c>PhysicalName</c> are nullable because the Azure
    /// sibling arm (#2643, removed by #5498; stored rows keep the shape) deliberately emitted them as NULL: <c>sys.resource_stats</c> has no
    /// per-file breakdown, so a sibling row carries a database name and a total size and honestly
    /// nothing else. Both stores hold the columns nullable (#3262).
    ///
    /// <para><c>TotalSizeMb</c> is nullable for one row: the LOG file of an Azure SQL Database Hyperscale
    /// database, whose size is not allocated storage (the log lives in the log service). See
    /// <see cref="PerformanceMonitor.Common.HyperscaleLogSize"/>.</para>
    ///
    /// <para><c>IsAutogrowAllFiles</c> (#8882) is tempdb's DATA-file rows only: whether the file's filegroup grows all
    /// its files together (<c>sys.filegroups.is_autogrow_all_files</c>). NULL on the log file, on every other
    /// database, and where the column does not exist (before SQL Server 2016).</para>
    ///
    /// <para><c>ServiceObjective</c> and <c>MaxSizeBytes</c> (#10597) are the Azure SQL Database arm's
    /// <c>DATABASEPROPERTYEX(DB_NAME(), 'ServiceObjective')</c> and <c>'MaxSizeInBytes'</c>, read in the same statement as the file rows so
    /// the objective, the max size and the files are one snapshot. Every other engine, and a result set from an older query shape, leaves
    /// both NULL. Neither is a payload column: <see cref="PayloadColumns"/> is shared with Lite's DuckDB schema and its positional
    /// appender, which have neither, so <see cref="WritePayload"/> leaves them out and Darling stamps them onto the stored rows after its
    /// COPY (<c>DatabaseSizeStatsObjective</c>, the way #10573 stamps <c>server_properties</c>).</para>
    /// </summary>
    public readonly record struct Row(
        string DatabaseName,
        int? DatabaseId,
        int? FileId,
        string FileTypeDesc,
        string FileName,
        string? PhysicalName,
        decimal? TotalSizeMb,
        decimal? UsedSizeMb,
        decimal? AutoGrowthMb,
        decimal? MaxSizeMb,
        string? RecoveryModel,
        int? CompatibilityLevel,
        string? StateDesc,
        string? VolumeMountPoint,
        decimal? VolumeTotalMb,
        decimal? VolumeFreeMb,
        bool? IsPercentGrowth,
        int? GrowthPct,
        int? VlfCount,
        bool? IsAutogrowAllFiles = null,
        string? ServiceObjective = null,
        long? MaxSizeBytes = null,
        /* #10935: the Azure SQL Database arm's sys.dm_user_db_resource_governance.logical_database_guid, the same for the database's life
           (a rename or a service objective change keeps it). NULL on every other engine and where the read was refused. Not a payload
           column, for the reason above: Darling stamps it after its COPY (DatabaseGuidFacts). */
        Guid? DatabaseGuid = null);

    private const string OnPremQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
SET NOCOUNT ON;

CREATE TABLE #file_space
(
    database_id integer NOT NULL,
    file_id integer NOT NULL,
    used_size_mb decimal(19,2) NULL,
    /* #2169: the file's CURRENT size, read in-database alongside SpaceUsed. sys.master_files.size is the
       size recorded at configuration time and does NOT track autogrowth for tempdb, so a grown tempdb
       reported used (current) against total (startup) and produced a used% above 100. Every database
       benefits — master_files can lag any autogrowth — but tempdb is where it is guaranteed to. */
    current_size_mb decimal(19,2) NULL
);

/* #8882: tempdb's filegroup flag for 'autogrow all files', joined to tempdb's data files in the payload below.
   sys.filegroups has the column from SQL Server 2016 on, so the read is dynamic and only runs where the column
   exists: older servers keep the table empty and every row's flag NULL. */
CREATE TABLE #tempdb_filegroups
(
    data_space_id integer NOT NULL,
    is_autogrow_all_files bit NULL
);

/* #1851: every failure below used to die in an empty CATCH, so a database that was mid-restore or
   inaccessible to the login contributed no used_size_mb and the cycle reported SUCCESS with that
   database's file space silently absent. These rows come back AFTER the payload as the payload path's
   probe-failure contract (EnumeratedCollectorDriver.ReadPayloadProbeFailuresAsync) — they cannot ride the
   payload result set, which is one row per FILE and is written to database_size_stats verbatim. */
DECLARE
    @probe_failures TABLE (name sysname, error_text nvarchar(4000));

/* #11294: the per-database statement is a pure SELECT that names no temp table, and the INSERT into #file_space sits in THIS batch
   (INSERT ... EXECUTE, the shape the Query Store probe uses). A dynamic statement that names a temp table its caller created is
   cached with the session id in its cache key, so no later session reuses it and every collection on a new connection compiled and
   cached a fresh single-use plan per database. This text is constant, so each database's plan is cached once and every session
   reuses it. */
DECLARE
    @db_name sysname,
    @exec_sp nvarchar(400),
    @sql nvarchar(max) = N'
SELECT /* PerformanceMonitorLite */
    DB_ID(),
    PerformanceMonitorLite.file_id,
    CONVERT(decimal(19,2), FILEPROPERTY(PerformanceMonitorLite.name, N''SpaceUsed'') * 8.0 / 1024.0),
    CONVERT(decimal(19,2), PerformanceMonitorLite.size * 8.0 / 1024.0)
FROM sys.database_files AS PerformanceMonitorLite;';

DECLARE db_cursor CURSOR LOCAL FAST_FORWARD FOR
    SELECT
        d.name
    FROM sys.databases AS d
    WHERE d.state_desc = N'ONLINE'
    AND   d.database_id > 0
        /*EXCLUSION_FILTER_CURSOR*/
    ORDER BY
        d.name;

OPEN db_cursor;
FETCH NEXT FROM db_cursor INTO @db_name;

WHILE @@FETCH_STATUS = 0
BEGIN" + NoDatabaseAccessNote.LoopGuardDbCursor + @"
    BEGIN TRY
        SET @exec_sp = QUOTENAME(@db_name) + N'.sys.sp_executesql';

        INSERT #file_space (database_id, file_id, used_size_mb, current_size_mb)
        EXECUTE @exec_sp @sql;
    END TRY
    BEGIN CATCH
        /* The failure modes this catches are ordinary and per-database (mid-restore, a database that
           went offline between the cursor and the probe, a login the cross-database reference is
           rejected for), so the cursor keeps going — but that database's files then join the payload
           below with used_size_mb NULL, on a row that still reports SUCCESS. */
        INSERT @probe_failures (name, error_text)
        VALUES (@db_name, ERROR_MESSAGE());
    END CATCH;

    FETCH NEXT FROM db_cursor INTO @db_name;
END;

CLOSE db_cursor;
DEALLOCATE db_cursor;

IF COL_LENGTH(N'sys.filegroups', N'is_autogrow_all_files') IS NOT NULL
BEGIN
    BEGIN TRY
        /* #11294: INSERT ... EXECUTE of a pure SELECT, for the same plan-reuse reason as the per-database read above. */
        INSERT #tempdb_filegroups (data_space_id, is_autogrow_all_files)
        EXECUTE tempdb.sys.sp_executesql N'
SELECT /* PerformanceMonitorLite */
    fg.data_space_id,
    fg.is_autogrow_all_files
FROM sys.filegroups AS fg;';
    END TRY
    BEGIN CATCH
        /* Same contract as the file-space probe above: a failure is reported, the cycle carries on, and tempdb's
           rows then carry a NULL flag. */
        INSERT @probe_failures (name, error_text)
        VALUES (N'tempdb', ERROR_MESSAGE());
    END CATCH;
END;

SELECT /* PerformanceMonitorLite */
    database_name = d.name,
    database_id = d.database_id,
    file_id = mf.file_id,
    file_type_desc = mf.type_desc,
    file_name = mf.name,
    physical_name = mf.physical_name,
    total_size_mb =
        /* #2169: in-database current size when the probe got it, else master_files. Both operands of the
           used% the viewer computes then come from the SAME snapshot, so used can no longer exceed total
           on a database whose files grew since configuration (tempdb, always). A probe that failed leaves
           this NULL and falls back — worse precision, never a wrong ratio direction. */
        CONVERT(decimal(19,2), COALESCE(fs.current_size_mb, mf.size * 8.0 / 1024.0)),
    used_size_mb =
        fs.used_size_mb,
    auto_growth_mb =
        CASE
            WHEN mf.is_percent_growth = 1
            THEN CONVERT(decimal(19,2), NULL)
            ELSE CONVERT(decimal(19,2), mf.growth * 8.0 / 1024.0)
        END,
    max_size_mb =
        CASE
            WHEN mf.max_size = -1
            THEN CONVERT(decimal(19,2), -1)
            WHEN mf.max_size = 268435456
            THEN CONVERT(decimal(19,2), 2097152)
            ELSE CONVERT(decimal(19,2), mf.max_size * 8.0 / 1024.0)
        END,
    recovery_model_desc =
        d.recovery_model_desc,
    compatibility_level =
        CONVERT(integer, d.compatibility_level),
    state_desc =
        d.state_desc,
    volume_mount_point =
        RTRIM(vs.volume_mount_point),
    volume_total_mb =
        CONVERT(decimal(19,2), vs.total_bytes / 1048576.0),
    volume_free_mb =
        CONVERT(decimal(19,2), vs.available_bytes / 1048576.0),
    is_percent_growth =
        mf.is_percent_growth,
    growth_pct =
        CASE WHEN mf.is_percent_growth = 1 THEN mf.growth ELSE NULL END,
    vlf_count =
        CASE WHEN mf.type = 1 /*LOG*/ THEN (SELECT CONVERT(integer, COUNT_BIG(*)) FROM sys.dm_db_log_info(mf.database_id) AS li WHERE li.file_id = mf.file_id) ELSE NULL END,
    is_autogrow_all_files =
        CASE
            WHEN mf.database_id = 2
            AND  mf.type = 0 /*ROWS*/
            THEN tfg.is_autogrow_all_files
            ELSE CONVERT(bit, NULL)
        END
FROM sys.master_files AS mf
JOIN sys.databases AS d
  ON d.database_id = mf.database_id
CROSS APPLY sys.dm_os_volume_stats(mf.database_id, mf.file_id) AS vs
LEFT JOIN #file_space AS fs
  ON  fs.database_id = mf.database_id
  AND fs.file_id = mf.file_id
LEFT JOIN #tempdb_filegroups AS tfg
  ON  tfg.data_space_id = mf.data_space_id
  AND mf.database_id = 2
WHERE d.state_desc = N'ONLINE'
/*EXCLUSION_FILTER_OUTER*/
ORDER BY
    d.name,
    mf.file_id
OPTION(RECOMPILE);

/* Trailing result set = the payload path's probe-failure contract (#1851,
   EnumeratedCollectorDriver.ReadPayloadProbeFailuresAsync). Always returned, normally empty; the host
   reads zero rows and attaches no note. */
SELECT /* PerformanceMonitorLite */
    name,
    error_text
FROM @probe_failures
ORDER BY
    name;";

    /* sys.database_files is database-scoped, so this query reports the CONNECTED database and nothing else.
       That is by design since #5498: the host runs it once per database (RunsPerDatabase), so every database
       on an Azure logical server reports its own real files. Before, a master-only sys.resource_stats arm
       tried to report the siblings from the one master connection (#2643), but that view lags database
       creation by about an hour and carries no per-file breakdown; see the note above the final SELECT.

       A table variable rather than a bare SELECT so the final projection stays the single place that fixes
       the payload's column order. */
    private const string AzureSqlDbQueryText = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

/* Hyperscale keeps its transaction log in the log service, and sys.database_files still lists a LOG row for it,
   sized at about 1 TB (1,046,528 MB) - the ceiling on the log's ACTIVE portion, not storage the database holds
   or pays for. Hyperscale bills allocated DATA storage only (Microsoft Learn, 'What is the Hyperscale service
   tier?'), so that row's size, growth and ceiling are not reported: a NULL here becomes 'n/a (log service)' in
   every reader and stays out of every allocated total. The data file keeps its real size.

   DATABASEPROPERTYEX needs only the current database, so this adds no permission to the Azure path. Learn's
   DATABASEPROPERTYEX page describes Edition as 'the database edition or service tier' and its list of returned
   values does not name Hyperscale; the tier string itself is the one Learn shows for
   sys.database_service_objectives.edition (which needs dbmanager, so it is not usable here). CONVERT because
   DATABASEPROPERTYEX returns sql_variant, the same way Recovery is read below. */
DECLARE
    @is_hyperscale bit =
        CASE
            WHEN CONVERT(nvarchar(64), DATABASEPROPERTYEX(DB_NAME(), N'Edition')) = N'Hyperscale'
            THEN 1
            ELSE 0
        END;

DECLARE
    @database_sizes TABLE
(
    database_name nvarchar(128) NULL,
    database_id integer NULL,
    file_id integer NULL,
    file_type_desc nvarchar(60) NULL,
    file_name nvarchar(128) NULL,
    physical_name nvarchar(260) NULL,
    total_size_mb decimal(19,2) NULL,
    used_size_mb decimal(19,2) NULL,
    auto_growth_mb decimal(19,2) NULL,
    max_size_mb decimal(19,2) NULL,
    recovery_model_desc nvarchar(12) NULL,
    compatibility_level integer NULL,
    state_desc nvarchar(60) NULL,
    volume_mount_point nvarchar(256) NULL,
    volume_total_mb decimal(19,2) NULL,
    volume_free_mb decimal(19,2) NULL,
    is_percent_growth bit NULL,
    growth_pct integer NULL,
    vlf_count integer NULL,
    is_autogrow_all_files bit NULL,
    service_objective nvarchar(128) NULL,
    max_size_bytes bigint NULL,
    database_guid uniqueidentifier NULL
);

/* #10935: this database's logical_database_guid, which Microsoft documents as unchanged for the life of a user database, a rename and a
   service objective change included. Filtered to the current database because the view can hold an elastic pool's other databases. The
   view needs VIEW DATABASE STATE (on Basic, S0, S1 and elastic pool databases the server admin or ##MS_ServerStateReader##), so it is
   read into a variable in its own sp_executesql batch inside its own TRY/CATCH before the file rows: a refused read leaves NULL, which
   the limits read as unknown, and the file rows are still collected. Read inline in the INSERT, a refusal would fail the statement. */
DECLARE @database_guid uniqueidentifier = NULL;

BEGIN TRY
    EXEC sys.sp_executesql
        N'SELECT TOP (1) /* PerformanceMonitorLite */ @g = rg.logical_database_guid FROM sys.dm_user_db_resource_governance AS rg WHERE rg.database_id = DB_ID();',
        N'@g uniqueidentifier OUTPUT', @g = @database_guid OUTPUT;
END TRY
BEGIN CATCH
    SET @database_guid = NULL;
END CATCH;

INSERT
    @database_sizes
SELECT /* PerformanceMonitorLite */
    database_name = DB_NAME(),
    database_id = DB_ID(),
    file_id = df.file_id,
    file_type_desc = df.type_desc,
    file_name = df.name,
    physical_name = df.physical_name,
    total_size_mb =
        CASE
            WHEN ls.is_log_service = 1
            THEN CONVERT(decimal(19,2), NULL)
            ELSE CONVERT(decimal(19,2), df.size * 8.0 / 1024.0)
        END,
    used_size_mb =
        CONVERT(decimal(19,2), FILEPROPERTY(df.name, N'SpaceUsed') * 8.0 / 1024.0),
    auto_growth_mb =
        CASE
            WHEN ls.is_log_service = 1
            THEN CONVERT(decimal(19,2), NULL)
            WHEN df.is_percent_growth = 1
            THEN CONVERT(decimal(19,2), NULL)
            ELSE CONVERT(decimal(19,2), df.growth * 8.0 / 1024.0)
        END,
    max_size_mb =
        CASE
            WHEN ls.is_log_service = 1
            THEN CONVERT(decimal(19,2), NULL)
            WHEN df.max_size = -1
            THEN CONVERT(decimal(19,2), -1)
            WHEN df.max_size = 268435456
            THEN CONVERT(decimal(19,2), 2097152)
            ELSE CONVERT(decimal(19,2), df.max_size * 8.0 / 1024.0)
        END,
    recovery_model_desc =
        CONVERT(nvarchar(12), DATABASEPROPERTYEX(DB_NAME(), N'Recovery')),
    compatibility_level =
        CONVERT(integer, NULL),
    state_desc =
        N'ONLINE',
    volume_mount_point =
        CONVERT(nvarchar(256), NULL),
    volume_total_mb =
        CONVERT(decimal(19,2), NULL),
    volume_free_mb =
        CONVERT(decimal(19,2), NULL),
    is_percent_growth =
        CASE
            WHEN ls.is_log_service = 1
            THEN CONVERT(bit, NULL)
            ELSE df.is_percent_growth
        END,
    growth_pct =
        CASE
            WHEN ls.is_log_service = 0
            AND  df.is_percent_growth = 1
            THEN df.growth
            ELSE NULL
        END,
    vlf_count =
        CASE WHEN df.type = 1 /*LOG*/ THEN (SELECT CONVERT(integer, COUNT_BIG(*)) FROM sys.dm_db_log_info(DB_ID()) AS li WHERE li.file_id = df.file_id) ELSE NULL END,
    is_autogrow_all_files =
        CONVERT(bit, NULL),
    /* #10597: this database's own service objective and max size, in the SAME statement as its file rows, so the objective, the max
       size and the files are one snapshot (a resize between two statements could pair the old objective with the new files).
       DATABASEPROPERTYEX needs only the current database, so no permission is added. Both are sql_variant, hence the CONVERTs. A
       value the engine does not return reads NULL, which the limits read as unknown, never as no limit. */
    service_objective =
        CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), N'ServiceObjective')),
    max_size_bytes =
        CONVERT(bigint, DATABASEPROPERTYEX(DB_NAME(), N'MaxSizeInBytes')),
    database_guid =
        @database_guid
FROM sys.database_files AS df
CROSS APPLY
(
    /* The one place that decides which row is the log service's: the LOG row (type 1) of a Hyperscale
       database. Used space and the VLF count stay as collected - neither feeds an allocated total. */
    SELECT
        is_log_service =
            CASE
                WHEN @is_hyperscale = 1
                AND  df.type = 1 /*LOG*/
                THEN CONVERT(bit, 1)
                ELSE CONVERT(bit, 0)
            END
) AS ls;

/* #5498: no sibling arm. Siblings used to be read here from master's resource-stats view, but that view
   ingests a new database only about an hour after it is created (#3262), and the collector runs rarely, so
   a fresh logical server stored master's two files and nothing else (the 3.10 release test: 45 minutes,
   two user databases, master only). The host now connects to EACH database (RunsPerDatabase) and every
   database reports its own real files, so the master-only view is not read at all: reading it beside the
   per-database runs would store every database twice. */

SELECT /* PerformanceMonitorLite */
    ds.database_name,
    ds.database_id,
    ds.file_id,
    ds.file_type_desc,
    ds.file_name,
    ds.physical_name,
    ds.total_size_mb,
    ds.used_size_mb,
    ds.auto_growth_mb,
    ds.max_size_mb,
    ds.recovery_model_desc,
    ds.compatibility_level,
    ds.state_desc,
    ds.volume_mount_point,
    ds.volume_total_mb,
    ds.volume_free_mb,
    ds.is_percent_growth,
    ds.growth_pct,
    ds.vlf_count,
    ds.is_autogrow_all_files,
    ds.service_objective,
    ds.max_size_bytes,
    ds.database_guid
FROM @database_sizes AS ds
ORDER BY
    ds.database_name,
    ds.file_id
OPTION(RECOMPILE);";

    /// <summary>
    /// Whole-collector version floor (#9099): the SQL below reads columns or objects that SQL Server 2014 and older do not have
    /// (sys.dm_db_log_info), so on a target below the supported floor the collector does not run and reads as not collected, instead of failing
    /// every cycle. Unknown version (0) assumes newest, and Azure SQL Database and Managed Instance are never version-gated.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) =>
        target.MeetsMinimumVersion(CollectorTargetInfo.SupportedFloorMajorVersion, unknownIsNewest: true);

    public override string Name => "database_size_stats";

    public override string TargetTable => "database_size_stats";

    /// <summary>
    /// Per-database on Azure SQL DB (#5498), the same gate database_scoped_config, index_object_stats and
    /// query_store use. The query is database-scoped, so one connection to master reported master's two files
    /// and nothing else: the siblings came from master's <c>sys.resource_stats</c>, which ingests a new
    /// database only about an hour after it exists (#3262), so a fresh logical server stored master alone (the
    /// 3.10 Azure release test). Connecting to each database reports every database's real files at once.
    ///
    /// <para>#1631 made this false because the enumeration connects to <c>master</c>, which a login admitted by a
    /// DATABASE-level firewall rule cannot open (error 40615). That is handled by the host now: a
    /// registration that names a database sweeps that database alone and never touches master (#2220), and a
    /// logical-server registration is connected to master anyway, so it had nothing to lose.</para>
    ///
    /// <para>On every other target the one connection reads every database through the cursor.</para>
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => target.IsAzureSqlDb;

    /// <summary>
    /// This collector's on-prem batch returns its per-database probe failures after the payload (#1851).
    /// Its cursor probes every ONLINE database it can enter with a cross-database
    /// <c>[db].sys.sp_executesql</c>, and that probe is exactly what fails for a database that goes
    /// mid-restore or offline between the cursor and the call: before this, the CATCH was empty, so that
    /// database's files landed in the payload with <c>used_size_mb</c> NULL — indistinguishable from a
    /// file whose space was genuinely unreadable — under a SUCCESS row that said nothing had happened.
    ///
    /// <para>Declared unconditionally, including for Azure SQL DB, whose query is a single cursor-less
    /// statement that emits no such set. The contract treats an absent trailing set as zero failures, so
    /// the flag needs no target branch and the Azure path is byte-for-byte unchanged — see
    /// <see cref="ICollectorDefinition{TRow}.EmitsProbeFailures"/>.</para>
    /// </summary>
    public override bool EmitsProbeFailures => true;

    public override CollectorQuery BuildQuery(CollectorContext context)
    {
        if (context.Target.IsAzureSqlDb)
        {
            /* Database exclusion happens in the host's database enumeration on Azure; this text runs once in
               each enumerated database (RunsPerDatabase). */
            return new CollectorQuery(AzureSqlDbQueryText);
        }

        /* Both filter sites (cursor SELECT and final SELECT) are in outer T-SQL, not nested dynamic
           SQL, so parameter bindings work fine and the same @excl_db_N can be referenced twice. */
        var (exclusionClause, exclusionParameters) = DatabaseExclusionFilter.Build(context.ExcludedDatabases, "d.name");
        var text = OnPremQueryText
            .Replace("/*EXCLUSION_FILTER_CURSOR*/", exclusionClause, StringComparison.Ordinal)
            .Replace("/*EXCLUSION_FILTER_OUTER*/", exclusionClause, StringComparison.Ordinal);

        return new CollectorQuery(text, exclusionParameters);
    }

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("database_name", CollectorColumnType.Varchar),
        new CollectorColumn("database_id", CollectorColumnType.Integer),
        new CollectorColumn("file_id", CollectorColumnType.Integer),
        new CollectorColumn("file_type_desc", CollectorColumnType.Varchar),
        new CollectorColumn("file_name", CollectorColumnType.Varchar),
        new CollectorColumn("physical_name", CollectorColumnType.Varchar),
        new CollectorColumn("total_size_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("used_size_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("auto_growth_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("max_size_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("recovery_model_desc", CollectorColumnType.Varchar),
        new CollectorColumn("compatibility_level", CollectorColumnType.Integer),
        new CollectorColumn("state_desc", CollectorColumnType.Varchar),
        new CollectorColumn("volume_mount_point", CollectorColumnType.Varchar),
        new CollectorColumn("volume_total_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("volume_free_mb", CollectorColumnType.Decimal, 19, 2),
        new CollectorColumn("is_percent_growth", CollectorColumnType.Boolean),
        new CollectorColumn("growth_pct", CollectorColumnType.Integer),
        new CollectorColumn("vlf_count", CollectorColumnType.Integer),
        new CollectorColumn("is_autogrow_all_files", CollectorColumnType.Boolean),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            /* Ordinals 1, 2 and 5 are never NULL in what this statement reads today (#5498 removed the
               sibling arm that emitted them as NULL), but the guards stay: an unguarded read here once
               killed the whole collection the moment the first NULL row appeared (#3262), and the store
               still holds those rows. */
            rows.Add(new Row(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : Convert.ToInt32(reader.GetValue(1), CultureInfo.InvariantCulture),
                reader.IsDBNull(2) ? null : Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
                reader.GetString(3),
                reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                /* Ordinal 6 is NULL on the Hyperscale log row (the log service is not allocated storage);
                   an unguarded GetDecimal here would kill the whole batch the way #3262 did. */
                reader.IsDBNull(6) ? null : reader.GetDecimal(6),
                reader.IsDBNull(7) ? null : reader.GetDecimal(7),
                reader.IsDBNull(8) ? null : reader.GetDecimal(8),
                reader.IsDBNull(9) ? null : reader.GetDecimal(9),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : Convert.ToInt32(reader.GetValue(11), CultureInfo.InvariantCulture),
                reader.IsDBNull(12) ? null : reader.GetString(12),
                reader.IsDBNull(13) ? null : reader.GetString(13),
                reader.IsDBNull(14) ? null : reader.GetDecimal(14),
                reader.IsDBNull(15) ? null : reader.GetDecimal(15),
                reader.IsDBNull(16) ? null : (bool?)(Convert.ToInt32(reader.GetValue(16), CultureInfo.InvariantCulture) == 1),
                reader.IsDBNull(17) ? null : Convert.ToInt32(reader.GetValue(17), CultureInfo.InvariantCulture),
                reader.IsDBNull(18) ? null : Convert.ToInt32(reader.GetValue(18), CultureInfo.InvariantCulture),
                reader.IsDBNull(19) ? null : (bool?)(Convert.ToInt32(reader.GetValue(19), CultureInfo.InvariantCulture) == 1),
                /* Ordinals 20 and 21 exist only in the Azure SQL Database query (#10597): the on-premises result has 20 columns. */
                reader.FieldCount > 20 && !reader.IsDBNull(20) ? reader.GetString(20) : null,
                reader.FieldCount > 21 && !reader.IsDBNull(21) ? Convert.ToInt64(reader.GetValue(21), CultureInfo.InvariantCulture) : null,
                /* Ordinal 22, the Azure SQL Database query's database guid (#10935), NULL where the read was refused. */
                reader.FieldCount > 22 && !reader.IsDBNull(22) ? reader.GetGuid(22) : null));
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.DatabaseName)
            .Value(row.DatabaseId)
            .Value(row.FileId)
            .Value(row.FileTypeDesc)
            .Value(row.FileName)
            .Value(row.PhysicalName)
            .Value(row.TotalSizeMb)
            .Value(row.UsedSizeMb)
            .Value(row.AutoGrowthMb)
            .Value(row.MaxSizeMb)
            .Value(row.RecoveryModel)
            .Value(row.CompatibilityLevel)
            .Value(row.StateDesc)
            .Value(row.VolumeMountPoint)
            .Value(row.VolumeTotalMb)
            .Value(row.VolumeFreeMb)
            .Value(row.IsPercentGrowth)
            .Value(row.GrowthPct)
            .Value(row.VlfCount)
            .Value(row.IsAutogrowAllFiles);
    }
}
