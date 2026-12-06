/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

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
public sealed record SqlServerEditionInfo(PerfCastPlatform Platform, int? MajorVersion, string? Edition);

/// <summary>One sample of worker threads: <c>total_current_workers_count</c> against <c>max_workers_count</c>.</summary>
public sealed record WorkerThreadSample(DateTime SampleTimeUtc, int CurrentWorkers, int MaxWorkers);

/// <summary>
/// One database file's latest size from <c>database_size_stats</c>. <paramref name="MaxSizeMb"/> is null or at or
/// below zero when the file has no max size (unlimited growth).
/// </summary>
public sealed record DatabaseFileSize(string DatabaseName, string FileName, bool IsLog, double SizeMb, double? MaxSizeMb);

/// <summary>
/// One identity column's projection as <c>get_identity_capacity</c> already makes it. PerfCast links it and never
/// computes it again.
/// </summary>
public sealed record IdentityCapacityLink(
    string DatabaseName,
    string SchemaName,
    string TableName,
    string ColumnName,
    double PercentUsed,
    DateTime? ProjectedExhaustionUtc);

/// <summary>
/// The inputs of the SQL Server and edition limits (#10526). <paramref name="CoresNeeded"/> is the CPU slice's
/// projected peak in cores at <paramref name="QueriesMultiplier"/>, and <paramref name="QueriesCheckPassed"/> is
/// the CPU slice's per-server queries check: the multiplier scales worker threads only where it passes.
/// </summary>
public sealed record SqlLimitsRequest(
    SqlServerEditionInfo Edition,
    int? CpuCount,
    double QueriesMultiplier,
    bool QueriesCheckPassed,
    double? CoresNeeded,
    double? MemoryInUseMb,
    int? DatabaseCount,
    IReadOnlyList<WorkerThreadSample> WorkerSamples,
    IReadOnlyList<DatabaseFileSize> Files,
    IReadOnlyList<IdentityCapacityLink> IdentityColumns);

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
    DateTime? ReachedAtUtc);

/// <summary>The SQL Server and edition limits for one server, with their assumptions (#10526).</summary>
public sealed record SqlLimitsResult(
    PlatformLimitRow? EditionRow,
    IReadOnlyList<SqlLimitFinding> Findings,
    IReadOnlyList<SqlLimitAssumption> Assumptions);
