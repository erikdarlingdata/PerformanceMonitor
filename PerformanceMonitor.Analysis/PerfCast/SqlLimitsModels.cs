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
/// <param name="DatabaseName">On Azure SQL Database, the database the objective and tier describe, or null. Only its size is
/// checked against the tier, since other databases have their own objective.</param>
/// <param name="ObjectiveOlderThanFiles">Azure: the objective was read before the newest file rows and they do not confirm
/// it (#10895, #10935): another objective, or nothing settled. The size is then judged against
/// <paramref name="FilesObjective"/> if the reference table has it (#10906), else it is only
/// <see cref="SqlLimitFinding.Unverified"/>. Cores needed are neither a need nor a verdict.</param>
/// <param name="FilesPredateDatabase">Azure: the database under <paramref name="DatabaseName"/> was created after its newest
/// file rows (#10651), so they may be a dropped namesake's and claim no size or crossing. Never set when
/// <paramref name="SameDatabaseGuidOnBothReads"/>, since a cross-tier scale moves create_date (#10935).</param>
/// <param name="ObjectivePredatesDatabase">Azure: that database was created after the objective was read (#10878), so
/// neither the size nor cores needed is checked against its cap (#10888, #10895). Never set when the guids match.</param>
/// <param name="FilesObjective">Azure: the one objective every newest file row names, or null, by
/// <see cref="SingleFileObjective"/> (#10906).</param>
/// <param name="SameDatabaseGuidOnBothReads">Azure: the objective read and the newest file rows carry the same
/// <c>logical_database_guid</c>, so a differing objective means a scale between them (#10935, #10991). The guid survives
/// scales but not a copy, restore or rename. create_date plays no part. False when either guid is missing or they differ.</param>
/// <param name="ObjectiveDatabaseGuid">Azure: the objective read's <c>logical_database_guid</c> (#10935), or null (before
/// V347, other engines, refused read).</param>
/// <param name="FilesDatabaseGuid">Azure: the guid on the newest file rows (#10935) when all rows of the run agree, else
/// null.</param>
/// <param name="FilesOfAnotherDatabase">Azure: the objective row is newer than the newest file rows and the two guids, both
/// present, differ (#10991), so the files may be another database's and claim no size or crossing. A missing guid never
/// sets it.</param>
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
/// One database file's latest size from <c>database_size_stats</c>. <paramref name="MaxSizeMb"/> is null or below zero for
/// unlimited growth and zero when growth is disabled.
/// </summary>
/// <param name="DatabaseName">The database the file belongs to.</param>
/// <param name="FileName">The file's logical name.</param>
/// <param name="IsLog">True for a log file.</param>
/// <param name="SizeMb">The file's current size.</param>
/// <param name="MaxSizeMb">The file's max size, null or below zero for unlimited, zero when growth is disabled.</param>
/// <param name="UsedSizeMb">The space used inside the file, or null when not collected.</param>
/// <param name="GrowthDisabled">True when FILEGROWTH = 0. False when above zero or not collected.</param>
/// <param name="IsFilestream">True for a FILESTREAM container, which no edition's size cap counts.</param>
/// <param name="ServiceObjective">Azure: the database's own objective from the same collection run as this file (#10597), or
/// null. Never taken from another run, which a resize could mispair.</param>
/// <param name="MaxSizeBytes">Azure: the database's <c>MaxSizeInBytes</c> from the same run, or null.</param>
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
/// The inputs of the SQL Server and edition limits (#10526). <paramref name="CoresNeeded"/> is the CPU slice's projected
/// peak, in the CPUs <paramref name="CpuCount"/> counts, at <paramref name="QueriesMultiplier"/>. The multiplier scales
/// worker threads only where <paramref name="QueriesCheckPassed"/>. <paramref name="BufferPoolMb"/>,
/// <paramref name="SocketCount"/> and <paramref name="CoresPerSocket"/> are null when unknown.
/// <paramref name="VirtualMachineType"/> is <c>virtual_machine_type_desc</c>: NONE, HYPERVISOR, OTHER or null (#10573).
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
    /// True to get a file size finding for every file. False lists every crossed or unmeasured file and the
    /// <see cref="SqlLimitsEngine.NearestFilesListed"/> nearest their cap, and counts the rest in the files_not_listed assumption. A caller
    /// that lists and counts the files itself (the get_headroom_projection limits section) sets it.
    /// </summary>
    public bool ListEveryFile { get; init; }

    /// <summary>
    /// True when <see cref="DatabaseCount"/> is a lower bound: it counts only the databases with file rows, and an offline or excluded
    /// database is missing from it. The databases per instance limit then gives no verdict, only an assumption with the count.
    /// </summary>
    public bool DatabaseCountIsLowerBound { get; init; }

    /// <summary>
    /// True when <see cref="CoresNeeded"/> is today's need although <see cref="QueriesMultiplier"/> is under 1: the CPU slice's 95th
    /// percentile fit is weak, so its drop below today's queries is not known (#10796). The finding is then labeled at today's queries.
    /// </summary>
    public bool CoresNeededAtTodaysQueries { get; init; }

    /// <summary>
    /// The whole instance's files when <see cref="Files"/> is narrowed to one database, or null when it is not. A Managed Instance's
    /// storage is the instance's, so its check sums these and never one database's files (#10566).
    /// </summary>
    public IReadOnlyList<DatabaseFileSize>? InstanceFiles { get; init; }

    /// <summary>
    /// On an Azure SQL Managed Instance, the instance's vCores as <c>server_properties</c> records them (<c>vcore_count</c>), or null.
    /// Over the classic General Purpose cap it proves the Next-gen General Purpose option (#10905).
    /// </summary>
    public int? InstanceVcores { get; init; }

    /// <summary>
    /// On an Azure SQL Managed Instance, the user databases the newest <c>database_states</c> snapshot lists, or null with no snapshot.
    /// They coexisted at the snapshot's time, so over the classic General Purpose cap they prove the Next-gen option (#10905).
    /// <see cref="DatabaseCount"/> adds databases whose file rows are newer than the snapshot, so it can read more than the instance held
    /// at once and never proves the option.
    /// </summary>
    public int? SnapshotUserDatabaseCount { get; init; }

    /// <summary>
    /// True when every file of the instance's storage sum (<see cref="InstanceFiles"/>, else <see cref="Files"/>) comes from one
    /// collection run, so the sizes coexisted. Only then can the sum prove the Next-gen General Purpose option (#10905): each database's
    /// newest rows can be days apart, so the sum can read over a cap the instance never reached.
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
/// One SQL Server or edition limit (#10526): today's use (or the projected use at the multiplier), the limit, whether it is crossed, and
/// a plain sentence. <paramref name="Untested"/> marks a limit no lab window has scored yet. <paramref name="SourceUrl"/> and
/// <paramref name="CheckedOn"/> are the reference row's, for a limit read from it.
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
    /// True when use was not measured in the limit's unit or the limit is unknown (also #10895's ahead-of-create-date and
    /// unconfirmed reads): <see cref="Used"/> is 0 and not a reading, <see cref="Crossed"/> is not a verdict, and the summary
    /// state is <see cref="PerfCastHeadroomState.NoData"/>, even with <see cref="Unverified"/> set.
    /// </summary>
    public bool UseUnknown { get; init; }

    /// <summary>The use as the sentence shows it, for a finding whose <see cref="Used"/> is a projected fraction of a count: worker
    /// threads, the whole count at or above <see cref="Used"/>, held under the max when the projection does not reach it (#11073). The
    /// reply gives this in place of the unrounded <see cref="Used"/>, which the summaries and saved projections keep. Null on every other
    /// finding.</summary>
    public double? UsedShown { get; init; }

    /// <summary>
    /// True when the limit is withheld with the use (#11008): an Azure SQL Database file collected before the database now under its name
    /// was created, or carrying another database guid than a later server properties row, whose limit says nothing about the database now
    /// under that name. Set beside <see cref="UseUnknown"/>: <see cref="Limit"/> keeps its resource and unit, its value is 0 and is not a
    /// limit, its basis says the limit is not known, and every surface shows no limit amount for it.
    /// </summary>
    public bool LimitUnknown { get; init; }

    /// <summary>
    /// True when the finding gives no verdict because the limit is not known to be this database's or server's (#10888, #10895,
    /// #10906, #10905): an Azure SQL Database objective that predates the database or is unconfirmed by its files, or a Managed
    /// Instance between two caps. <see cref="Crossed"/> is not a verdict. Alone, <see cref="Used"/> stays measured and the
    /// summary state is <see cref="PerfCastHeadroomState.NoDate"/>. <see cref="UseUnknown"/> beside it wins.
    /// </summary>
    public bool Unverified { get; init; }
}

/// <summary>The SQL Server and edition limits for one server, with their assumptions (#10526).</summary>
public sealed record SqlLimitsResult(
    PlatformLimitRow? EditionRow,
    IReadOnlyList<SqlLimitFinding> Findings,
    IReadOnlyList<SqlLimitAssumption> Assumptions);
