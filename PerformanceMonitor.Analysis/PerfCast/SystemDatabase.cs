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
/// The system database names (#11019). SQL Server names master, model, msdb and tempdb in lower case on every collation, so only
/// that exact case is a system database. On a case-sensitive instance <c>Master</c> or <c>Tempdb</c> is a user database.
/// </summary>
public static class SystemDatabase
{
    /// <summary>The system database names, in their own lower case.</summary>
    public static IReadOnlyList<string> Names { get; } = ["master", "model", "msdb", "tempdb"];

    /// <summary>True when <paramref name="name"/> is exactly a system database's name.</summary>
    public static bool IsName(string? name) => name is not null && Names.Contains(name, StringComparer.Ordinal);

    /// <summary>True when <paramref name="name"/> is exactly tempdb.</summary>
    public static bool IsTempdb(string? name) => string.Equals(name, "tempdb", StringComparison.Ordinal);
}
