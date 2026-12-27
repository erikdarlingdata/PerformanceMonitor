/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>The warning every PostgreSQL text carries that sends a person to free space where WAL can be the cause (#13463).</summary>
public static class PgWalFileText
{
    public const string NeverDelete =
        "Never delete files from pg_wal by hand: the server may not start again, and a replica can lose its source.";
}
