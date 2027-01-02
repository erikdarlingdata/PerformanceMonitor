/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// When an Always On collector's answer is known without its query (#14704). Both runners then record the run as a success with zero
/// rows, which collection health and the reads that end a distributed link (<see cref="DistributedGroupRole.EmptyRunSql"/>) rely on.
/// </summary>
public static class AlwaysOnOffRule
{
    /// <summary>The property as the connect probes read it: 1 on, 0 off, NULL unknown.</summary>
    public const string PropertySql = "CONVERT(integer, SERVERPROPERTY('IsHadrEnabled'))";

    /// <summary>
    /// True only when Always On is known to be off. Unknown collects, and so does a Managed Instance, for which Microsoft does not
    /// document the property: https://learn.microsoft.com/sql/t-sql/functions/serverproperty-transact-sql
    /// </summary>
    public static bool AnswerIsKnownEmpty(string collectorName, bool? isHadrEnabled, CollectorTargetInfo target) =>
        isHadrEnabled == false
        && !target.IsAzureManagedInstance
        && CollectorHealthClassifier.IsAlwaysOnCollector(collectorName);
}
