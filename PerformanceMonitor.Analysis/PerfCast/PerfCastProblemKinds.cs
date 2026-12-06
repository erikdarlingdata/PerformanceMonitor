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

/// <summary>
/// The kinds of PerfCast problem a mark of resolved can name (#10531). A problem key is <c>kind</c> or <c>kind:detail</c>, and its kind is
/// the part before the first colon. Each kind names the engine that raises it, and an engine wired into <c>get_headroom_projection</c>
/// raises its problems under these spellings. A kind is the engine's limit name in snake case.
/// </summary>
public static class PerfCastProblemKinds
{
    /// <summary>CPU reaching its ceiling, from the CPU headroom engine (#10524). Detail: <c>crossed</c>.</summary>
    public const string Cpu = "cpu";

    /// <summary>A data or log volume filling, from the storage projection (#10525). Detail: <c>data</c> or <c>log</c>.</summary>
    public const string Storage = "storage";

    /// <summary>The worker thread limit, from the SQL Server limits engine (#10526, <c>SqlLimitKind.WorkerThreads</c>). No detail.</summary>
    public const string WorkerThreads = "worker_threads";

    /// <summary>A file reaching its size cap, from the SQL Server limits engine (#10526, <c>SqlLimitKind.FileSize</c>). Detail: the database and file.</summary>
    public const string FileSize = "file_size";

    /// <summary>A database or the instance reaching an edition's size cap, from the SQL Server limits engine (#10526, <c>SqlLimitKind.DatabaseSize</c>).
    /// Detail: the database, or <c>instance</c>.</summary>
    public const string DatabaseSize = "database_size";

    /// <summary>The cores an edition or service tier can use, from the SQL Server limits engine (#10526, <c>SqlLimitKind.EditionCores</c>).
    /// Detail: <c>today</c> or <c>needed</c>.</summary>
    public const string EditionCores = "edition_cores";

    /// <summary>The buffer pool memory an edition or service tier can use, from the SQL Server limits engine (#10526, <c>SqlLimitKind.EditionMemory</c>). No detail.</summary>
    public const string EditionMemory = "edition_memory";

    /// <summary>The databases an instance or service tier can hold, from the SQL Server limits engine (#10526, <c>SqlLimitKind.DatabasesPerInstance</c>). No detail.</summary>
    public const string DatabasesPerInstance = "databases_per_instance";

    /// <summary>An identity column running out of values, from the SQL Server limits engine (#10526, <c>SqlLimitKind.IdentityColumn</c>).
    /// Detail: the database, schema, table and column.</summary>
    public const string IdentityColumn = "identity_column";

    /// <summary>A maintenance job crossing or already past its window, from the maintenance window projection (#10527). Detail: the job.</summary>
    public const string Maintenance = "maintenance";

    /// <summary>Every kind, in the order the design lists the limits: resources, SQL Server and edition limits, then maintenance windows.</summary>
    public static IReadOnlyList<string> All { get; } =
    [
        Cpu, Storage, WorkerThreads, FileSize, DatabaseSize, EditionCores, EditionMemory, DatabasesPerInstance, IdentityColumn, Maintenance,
    ];

    /// <summary><see cref="All"/> as text, for a tool description: a constant, so an attribute can carry it.</summary>
    public const string Listed =
        Cpu + ", " + Storage + ", " + WorkerThreads + ", " + FileSize + ", " + DatabaseSize + ", " + EditionCores + ", " + EditionMemory + ", " +
        DatabasesPerInstance + ", " + IdentityColumn + ", " + Maintenance;

    /// <summary>The kind of a problem key: the part before its first colon, or the whole key when it has none.</summary>
    public static string KindOf(string problemKey)
    {
        ArgumentNullException.ThrowIfNull(problemKey);
        var colon = problemKey.IndexOf(':', StringComparison.Ordinal);
        return colon < 0 ? problemKey : problemKey[..colon];
    }

    /// <summary>True when the key's kind is one of <see cref="All"/>, matched exactly.</summary>
    public static bool IsKnown(string problemKey) => All.Contains(KindOf(problemKey), StringComparer.Ordinal);

    /// <summary>The answer to a key whose kind is not one of <see cref="All"/>: it names the kind it read and every allowed kind.</summary>
    public static string RefusalOf(string problemKey) =>
        $"problem_key's kind '{KindOf(problemKey)}' is not a PerfCast problem kind. The kinds are {Listed}. A key is the kind, or the kind, a colon and its detail. Nothing was changed.";
}
