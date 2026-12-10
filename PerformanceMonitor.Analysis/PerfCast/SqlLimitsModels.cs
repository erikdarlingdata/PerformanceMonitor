/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>Which SQL Server or edition limit a finding is about (#10526).</summary>
public enum SqlLimitKind
{
    /// <summary>Worker threads against <c>max_workers_count</c>.</summary>
    WorkerThreads,

    /// <summary>A file's size against its max size or the engine's file size cap.</summary>
    FileSize,

    /// <summary>A database's data size against the edition or tier cap.</summary>
    DatabaseSize,

    /// <summary>Cores needed against the cores the edition or tier can use.</summary>
    EditionCores,

    /// <summary>The server's sockets against the sockets the edition can use.</summary>
    EditionSockets,

    /// <summary>Memory against the buffer pool memory the edition can use.</summary>
    EditionMemory,

    /// <summary>Databases on the instance against the most it allows.</summary>
    DatabasesPerInstance,

    /// <summary>An identity column, linked from the projection <c>get_identity_capacity</c> makes.</summary>
    IdentityColumn,
}

/// <summary>The server's edition and platform, as <c>server_properties</c> gives them (#10526).</summary>
/// <param name="Platform">Where the engine runs.</param>
/// <param name="MajorVersion">The SQL Server major version, or null for an Azure tier.</param>
/// <param name="Edition">The edition text, or the Azure service tier.</param>
/// <param name="EngineEdition">SERVERPROPERTY('EngineEdition'), or null.</param>
/// <param name="ServiceObjective">The Azure SQL Database service objective, for example "HS_Gen5_8", or null.</param>
/// <param name="DatabaseName">
/// On Azure SQL Database, the database the service objective and tier describe (the database <c>server_properties</c> is read in), or
/// null when it is not known. Only that database's size is checked against the tier, because every other database on the logical
/// server has its own service objective.
/// </param>
/// <param name="ObjectiveOlderThanFiles">
/// On Azure SQL Database, true when the service objective was read before the database's newest file rows and those rows do not confirm
/// it (#10895): they name another objective, so the database was scaled after the read, or the reads may describe different databases
/// under that name (<paramref name="SameDatabaseGuidOnBothReads"/> tells a scale from another database under the name, #10935), or they
/// settle nothing (no objective on some row, a build before V343 or a stamp that failed, or different objectives on different rows). File rows that all name the same
/// objective, trimmed and case-insensitive, confirm it, and the flag is false. With the flag set the database size is judged against the
/// cap of the objective the files name (<paramref name="FilesObjective"/>) when the reference table has a row for it, a verdict at every
/// size (#10906). With no such objective or row the size is kept and gives no verdict at any size, an assumption instead
/// (<see cref="SqlLimitFinding.Unverified"/>). The cores needed are
/// counted from that properties row's vCores (an Azure SQL Database's CPU count is its vcore_count), so they give neither a need nor a
/// verdict at any need (<see cref="SqlLimitFinding.UseUnknown"/> and <see cref="SqlLimitFinding.Unverified"/>).
/// </param>
/// <param name="FilesPredateDatabase">
/// On Azure SQL Database, true when the database now under <paramref name="DatabaseName"/> was created after its newest file rows were
/// collected (#10651), so those files may be a dropped database's of the same name. The database size and those files then claim no
/// size and no crossing, whatever their size. Never set when both reads carry the same database guid
/// (<paramref name="SameDatabaseGuidOnBothReads"/>): a cross-tier scale moves create_date, so a create date after the files does not
/// prove another database (#10935).
/// </param>
/// <param name="ObjectivePredatesDatabase">
/// On Azure SQL Database, true when the database now under <paramref name="DatabaseName"/> was created after the service objective was
/// read (#10878), so the objective may be a dropped database's of the same name. Never set when both reads carry the same database
/// guid, for the same reason as <paramref name="FilesPredateDatabase"/> (#10935). The scale-up, elastic pool, sibling, database size and
/// cores needed sentences then say so and do not call it the database's, and neither the database size, at any size, nor the cores
/// needed is checked against its cap (<see cref="SqlLimitFinding.Unverified"/>, #10888). The cores needed are counted from that
/// objective's vCores, so the need is not given either (<see cref="SqlLimitFinding.UseUnknown"/>, #10895).
/// </param>
/// <param name="FilesObjective">
/// On Azure SQL Database, the one service objective every newest file row of <paramref name="DatabaseName"/> names, trimmed, or null when
/// they settle none (no objective on some row, or different objectives on different rows), by <see cref="SingleFileObjective"/> (#10906).
/// </param>
/// <param name="SameDatabaseGuidOnBothReads">
/// On Azure SQL Database, true when the service objective's read and the newest file rows of <paramref name="DatabaseName"/> carry the
/// same <paramref name="ObjectiveDatabaseGuid"/> and <paramref name="FilesDatabaseGuid"/> (#10935), so both describe one database. Files
/// that name another objective than the one read then say the two reads saw different objectives for one database, which was scaled
/// between them: the database those reads describe, not the database under that name now, which another database may have taken after
/// both reads, and in no order, because each collection_time is its run's start and a run that started first may have read last (#10991).
/// Files that do not confirm the objective read say the two reads may have seen different objectives for one database. logical_database_guid stays the same across
/// every scale, and a copy, a point-in-time restore and a rename swap each read as another guid (the release's Azure check). The create
/// date plays no part: a database renamed into the name keeps its own create date, and the Azure check saw a cross-tier scale move
/// create_date. False when either guid is missing (a row collected before V347, a refused read) or the two differ: the sentences then
/// say it was scaled since, or the reads may describe different databases under that name.
/// </param>
/// <param name="ObjectiveDatabaseGuid">
/// On Azure SQL Database, the service objective read's <c>logical_database_guid</c> (#10935). Null on a row collected before V347, on
/// every other engine, and where the read was refused.
/// </param>
/// <param name="FilesDatabaseGuid">
/// On Azure SQL Database, the <c>logical_database_guid</c> on the newest file rows of <paramref name="DatabaseName"/> (#10935), when every
/// row of that run carries the same one. Null when any row carries none.
/// </param>
/// <param name="FilesOfAnotherDatabase">
/// On Azure SQL Database, true when the service objective's row is newer than the newest file rows of <paramref name="DatabaseName"/>
/// by their stamps and the two carry different database guids, both present (#10991): the two reads describe different databases under
/// that name, as when one is renamed into the name or created again under it after both reads, so the files may be another database's
/// than the one under it now. Like <paramref name="FilesPredateDatabase"/>, the database size and those files then claim no size and no
/// crossing, whatever their size, and the sentences name the other guid. The sentences say "may": each stamp is its run's start, so the
/// files run may have read last. A missing guid on either read never sets it.
/// </param>
public sealed record SqlServerEditionInfo(
    PerfCastPlatform Platform, int? MajorVersion, string? Edition, int? EngineEdition = null, string? ServiceObjective = null,
    string? DatabaseName = null, bool ObjectiveOlderThanFiles = false, bool FilesPredateDatabase = false,
    bool ObjectivePredatesDatabase = false, string? FilesObjective = null, bool SameDatabaseGuidOnBothReads = false,
    Guid? ObjectiveDatabaseGuid = null, Guid? FilesDatabaseGuid = null, bool FilesOfAnotherDatabase = false)
{
    /// <summary>
    /// The one service objective these file rows all name, trimmed and compared case-insensitive, or null when some row names none or the
    /// rows name different objectives (#10895, #10906). The stale objective rule and the database's own limits use this one rule.
    /// </summary>
    public static string? SingleFileObjective(IEnumerable<string?> fileObjectives)
    {
        ArgumentNullException.ThrowIfNull(fileObjectives);
        return fileObjectives.Select(o => o?.Trim()).Distinct(StringComparer.OrdinalIgnoreCase).ToList() is [{ Length: > 0 } objective]
            ? objective
            : null;
    }
}

/// <summary>
/// One sample of worker threads: <c>total_current_workers_count</c>, that sample's own <c>max_workers_count</c>, and
/// <c>total_work_queue_count</c>, the tasks waiting for a worker, or null when the work queue was not collected for the sample.
/// </summary>
public sealed record WorkerThreadSample(DateTime SampleTimeUtc, int CurrentWorkers, int MaxWorkers, int? WorkQueueCount = null);

/// <summary>
/// One database file's latest size from <c>database_size_stats</c>. <paramref name="MaxSizeMb"/> is null or below zero
/// when the file has no max size (unlimited growth), and zero when growth is disabled.
/// </summary>
/// <param name="DatabaseName">The database the file belongs to.</param>
/// <param name="FileName">The file's logical name.</param>
/// <param name="IsLog">True for a log file.</param>
/// <param name="SizeMb">The file's current size.</param>
/// <param name="MaxSizeMb">The file's max size, null or below zero for unlimited, zero when growth is disabled.</param>
/// <param name="UsedSizeMb">The space used inside the file, or null when it was not collected.</param>
/// <param name="GrowthDisabled">
/// True when the file's growth increment is zero (FILEGROWTH = 0), whatever its max size: the file cannot autogrow. False when the
/// increment is above zero or was not collected.
/// </param>
/// <param name="IsFilestream">True for a FILESTREAM container, which no edition's database size cap counts.</param>
/// <param name="ServiceObjective">
/// On Azure SQL Database, the database's own service objective as <c>DATABASEPROPERTYEX</c> read it in the collection run that read this
/// file (#10597), or null when that run did not carry it. Never taken from another run's rows: an objective and file sizes captured on
/// either side of a resize would be paired wrongly.
/// </param>
/// <param name="MaxSizeBytes">
/// On Azure SQL Database, the database's own <c>MaxSizeInBytes</c> from the same run as <paramref name="ServiceObjective"/>, or null.
/// </param>
public sealed record DatabaseFileSize(
    string DatabaseName, string FileName, bool IsLog, double SizeMb, double? MaxSizeMb, double? UsedSizeMb = null,
    bool GrowthDisabled = false, bool IsFilestream = false, string? ServiceObjective = null, long? MaxSizeBytes = null);

/// <summary>
/// One identity column as <c>get_identity_capacity</c> reads it: its percent used, whether it is at its limit, and the
/// date its days left reach from the scan's capture time.
/// </summary>
public sealed record IdentityCapacityLink(
    string DatabaseName,
    string SchemaName,
    string TableName,
    string ColumnName,
    double PercentUsed,
    bool AtLimit,
    DateTime CapturedAtUtc,
    DateTime? ProjectedExhaustionUtc);

/// <summary>
/// The inputs of the SQL Server and edition limits (#10526). <paramref name="CoresNeeded"/> is the CPU slice's
/// projected peak in CPUs as <paramref name="CpuCount"/> counts them (logical CPUs, or vCores on Azure) at <paramref name="QueriesMultiplier"/>, and <paramref name="QueriesCheckPassed"/> is
/// the CPU slice's per-server queries check: the multiplier scales worker threads only where it passes.
/// <paramref name="BufferPoolMb"/> is the newest buffer pool size, or null when none was collected.
/// <paramref name="CpuCount"/> is the logical CPU count. <paramref name="SocketCount"/> and <paramref name="CoresPerSocket"/> are
/// the sockets the server presents and the cores in each, or null. <paramref name="VirtualMachineType"/> is
/// <c>sys.dm_os_sys_info.virtual_machine_type_desc</c>: NONE on a physical host, HYPERVISOR or OTHER in a virtual machine, or null when the
/// row does not carry it (#10573).
/// </summary>
public sealed record SqlLimitsRequest(
    SqlServerEditionInfo Edition,
    int? CpuCount,
    double QueriesMultiplier,
    bool QueriesCheckPassed,
    double? CoresNeeded,
    double? BufferPoolMb,
    int? DatabaseCount,
    IReadOnlyList<WorkerThreadSample> WorkerSamples,
    IReadOnlyList<DatabaseFileSize> Files,
    IReadOnlyList<IdentityCapacityLink> IdentityColumns,
    int? SocketCount = null,
    int? CoresPerSocket = null,
    string? VirtualMachineType = null)
{
    /// <summary>
    /// True to get a file size finding for every file. False, the default, lists every crossed or unmeasured file and the
    /// <see cref="SqlLimitsEngine.NearestFilesListed"/> nearest their cap, and counts the rest in the files_not_listed assumption. A caller
    /// that lists and counts the files itself (the get_headroom_projection limits section) sets it, so one count of left-out files is given.
    /// </summary>
    public bool ListEveryFile { get; init; }

    /// <summary>
    /// True when <see cref="DatabaseCount"/> is a lower bound: it counts only the databases with file rows, and an offline or excluded
    /// database is missing from it. The databases per instance limit then gives no verdict, only an assumption with the count.
    /// </summary>
    public bool DatabaseCountIsLowerBound { get; init; }

    /// <summary>
    /// True when <see cref="CoresNeeded"/> is today's need although <see cref="QueriesMultiplier"/> is under 1: the CPU slice's hourly 95th
    /// percentile fit is weak, so its drop below today's queries is not known and its peak stays at today's (#10796). The cores needed
    /// finding is then labeled at today's queries.
    /// </summary>
    public bool CoresNeededAtTodaysQueries { get; init; }

    /// <summary>
    /// The whole instance's files when <see cref="Files"/> is narrowed to one database, or null when it is not. A Managed Instance's
    /// storage is the instance's, so its check sums these and never one database's files (#10566).
    /// </summary>
    public IReadOnlyList<DatabaseFileSize>? InstanceFiles { get; init; }

    /// <summary>
    /// On an Azure SQL Managed Instance, the instance's vCores as <c>server_properties</c> records them (<c>vcore_count</c>, from
    /// sys.server_resource_stats), or null on every other platform or when none was recorded. Over the classic General Purpose cap it
    /// proves the Next-gen General Purpose option (#10905).
    /// </summary>
    public int? InstanceVcores { get; init; }

    /// <summary>
    /// On an Azure SQL Managed Instance, the user databases the newest <c>database_states</c> snapshot lists, or null with no snapshot.
    /// They coexisted at the snapshot's time, so over the classic General Purpose cap they prove the Next-gen General Purpose option
    /// (#10905). <see cref="DatabaseCount"/> adds the databases whose file rows are newer than the snapshot, so with a database dropped and
    /// another created after it, it reads more than the instance held at once, and it never proves the option.
    /// </summary>
    public int? SnapshotUserDatabaseCount { get; init; }

    /// <summary>
    /// True when every file of the instance's storage sum (<see cref="InstanceFiles"/>, else <see cref="Files"/>) comes from one collection
    /// run, so the sizes coexisted. Only then can the sum prove the Next-gen General Purpose option (#10905): each database's newest rows
    /// can be days apart, and one database's older, larger size added to another's newer growth can read over a cap the instance never
    /// reached.
    /// </summary>
    public bool FilesFromOneRun { get; init; }
}

/// <summary>
/// A limit as a finding states it, the same shape as the CPU slice's limit (#10523): what is limited, the limit in its
/// unit, and where the limit comes from in a plain sentence.
/// </summary>
public sealed record SqlLimitValue(string Resource, double Value, string Unit, string Basis);

/// <summary>One assumption the limits rest on, in a plain sentence (#10523).</summary>
public sealed record SqlLimitAssumption(string Key, string Sentence);

/// <summary>
/// One SQL Server or edition limit (#10526): today's use (or the projected use at the multiplier), the limit, whether
/// it is crossed, and a plain sentence. <paramref name="Untested"/> marks a limit no lab window has scored yet.
/// <paramref name="SourceUrl"/> and <paramref name="CheckedOn"/> are the reference row's, for a limit read from it.
/// </summary>
public sealed record SqlLimitFinding(
    SqlLimitKind Kind,
    string Subject,
    double Used,
    SqlLimitValue Limit,
    bool Crossed,
    bool Untested,
    string Sentence,
    string? SourceUrl,
    DateOnly? CheckedOn,
    DateTime? ReachedAtUtc)
{
    /// <summary>
    /// True when the use was not measured in the limit's unit or the limit it is read against is not known (a file that cannot grow whose
    /// used space was not collected, cores needed in logical CPUs above a limit in cores they do not convert to, cores needed above the
    /// logical CPUs of a server showing fewer logical CPUs than sockets, whose socket size in logical CPUs is not known, or an Azure SQL
    /// Database's files or database size collected before the database now under that name was created, or its cores needed counted from
    /// the vCores of a service objective read before that create date, or read before its newest files and not confirmed by them, #10895):
    /// <see cref="Used"/> is 0 and is not a reading,
    /// <see cref="Crossed"/> is false and is not a verdict, and the summary's state is <see cref="PerfCastHeadroomState.NoData"/> with no
    /// today's use, also when <see cref="Unverified"/> is set beside it.
    /// </summary>
    public bool UseUnknown { get; init; }

    /// <summary>The use as the sentence shows it, for a finding whose <see cref="Used"/> is a projected fraction of a count: worker
    /// threads, the whole count at or above <see cref="Used"/>, held under the max when the projection does not reach it (#11073). The
    /// reply gives this in place of the unrounded <see cref="Used"/>, which the summaries and saved projections keep. Null on every other
    /// finding.</summary>
    public double? UsedShown { get; init; }

    /// <summary>
    /// True when the limit is withheld with the use (#11008): an Azure SQL Database file collected before the database now under its name
    /// was created, or carrying another database guid than a server properties row with a later collection time, whose limit (its own size
    /// with growth disabled, its own max size, or the engine's cap) says nothing about the database now under that name. Set beside
    /// <see cref="UseUnknown"/>: <see cref="Limit"/> keeps its resource and unit, its value is 0 and is not a limit, its basis says the
    /// limit is not known, and every surface shows no limit amount for it.
    /// </summary>
    public bool LimitUnknown { get; init; }

    /// <summary>
    /// True when the finding gives no verdict, because the limit it would be judged against is not known to be this database's or
    /// server's (#10888): an Azure SQL Database size against a service objective read before the database now under that name was
    /// created, or read before the files were sized and not confirmed by them when the files name no objective of their own that the
    /// reference table has a row for (#10906), at any size, the cores needed against an objective read before that create date, or
    /// read before the files and not confirmed by them (#10895), and a General Purpose Managed Instance's cores needed, user databases or
    /// instance storage between the classic and Next-gen caps, or a Business Critical instance's storage between its regional caps
    /// (#10905). <see cref="Crossed"/> is false and is not a verdict. Alone, it keeps <see cref="Used"/> as the measured use, and the
    /// summary's state is <see cref="PerfCastHeadroomState.NoDate"/> with that use as today's use. With <see cref="UseUnknown"/> beside it
    /// (the cores needed, counted from that objective's vCores) nothing was measured, and <see cref="UseUnknown"/> decides the use and
    /// the state.
    /// </summary>
    public bool Unverified { get; init; }
}

/// <summary>The SQL Server and edition limits for one server, with their assumptions (#10526).</summary>
public sealed record SqlLimitsResult(
    PlatformLimitRow? EditionRow,
    IReadOnlyList<SqlLimitFinding> Findings,
    IReadOnlyList<SqlLimitAssumption> Assumptions);
