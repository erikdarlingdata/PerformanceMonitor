/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The "statement starts with WAITFOR" rule, in any letter case (#13797). <see cref="Before"/> + a text column +
/// <see cref="After"/> keeps the rows that do not, on DuckDB and PostgreSQL alike; a NULL text gives NULL, as NOT LIKE does.
/// </summary>
public static class WaitForText
{
    /* Only the first 7 characters are read, so a long statement is not case-folded whole. */
    public const string Before = "upper(left(";
    public const string After = ", 7)) <> 'WAITFOR'";

    public static bool StartsWithWaitFor(string text) => text.StartsWith("WAITFOR", StringComparison.OrdinalIgnoreCase);
}
