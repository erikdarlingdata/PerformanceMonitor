/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Diagnostics.CodeAnalysis;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Where a wait-type name the server reports is cleaned before a collector stores it, keys a delta on it, or matches
/// it against an ignore list.
///
/// <para>Four SQL Server 2022 and 2025 wait names (<c>EXTERNAL_GOVERNANCE_ATTR_SYNC_BACKGROUND</c>,
/// <c>EDC_DOPP_LOCK</c>, <c>EDC_DOPP_BACKGROUND</c>, <c>SQP_STATS_REPORTING</c>) end in a trailing space in
/// <c>sys.dm_os_wait_stats</c>. T-SQL ignores it but C#, DuckDB and PostgreSQL compare exactly, so an ignore entry
/// never matched the stored name. Trimming happens at the read in C#, not with <c>RTRIM</c> in the T-SQL, because the
/// query text is a pinned parity contract. Only trailing whitespace is removed.</para>
///
/// <para>This assembly and <c>PerformanceMonitor.Common</c> share no compiled reference (<c>PerfmonCounterTypeTests</c>
/// pins it), so the system_health parser in Common repeats the rule with <c>TrimEnd()</c>
/// (<c>WaitNameTrimDarlingTests</c>).</para>
///
/// <para>On Azure SQL Database <c>SQP_STATS_REPORTING</c> accrues wait time, so its delta key changes and the first
/// sample under it is a baseline. Rows stored with the spaced name age out with retention.</para>
/// </summary>
public static class WaitTypeName
{
    /// <summary>
    /// <paramref name="waitType"/> with any trailing whitespace removed. Null stays null, so a reader can pass
    /// a nullable column straight through.
    /// </summary>
    [return: NotNullIfNotNull(nameof(waitType))]
    public static string? Trim(string? waitType) => waitType?.TrimEnd();
}
