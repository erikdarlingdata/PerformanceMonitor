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
/// Cleans a server's wait-type name before a collector stores it, keys a delta on it or matches an ignore list: four SQL Server
/// 2022/2025 names end in a space that T-SQL ignores but C#, DuckDB and PostgreSQL do not.
/// <para>Trimmed in C#, not T-SQL, because the query text is a pinned parity contract. Trailing whitespace only.</para>
/// <para>The system_health parser in <c>PerformanceMonitor.Common</c> repeats it with <c>TrimEnd()</c>: the assemblies share no
/// reference (<c>PerfmonCounterTypeTests</c>, <c>WaitNameTrimDarlingTests</c>).</para>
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
