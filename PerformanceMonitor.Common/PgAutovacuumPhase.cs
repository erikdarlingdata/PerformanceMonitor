/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>The phase stored for an autovacuum worker that vacuums no table and so has no <c>pg_stat_progress_vacuum</c> row (#13475).</summary>
public static class PgAutovacuumPhase
{
    /// <summary>A BRIN summarize work item: its relation is an index. An ANALYZE has no phase, so a missing one does not mean this.</summary>
    public const string BrinSummarize = "summarizing BRIN ranges";
}
