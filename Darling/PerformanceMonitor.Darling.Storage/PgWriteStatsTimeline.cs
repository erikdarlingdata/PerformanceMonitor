/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V377 (#12106): the timeline id and the recovery state on <c>collect.pg_write_stats</c>. Two nullable columns, no default and no backfill, a
/// catalog change only (V139's shape on this table). <c>timeline_id</c> is <c>pg_control_checkpoint().timeline_id</c>, NULL when the login holds no
/// EXECUTE on it or the target is Aurora, and <c>in_recovery</c> is <c>pg_is_in_recovery()</c>. A promotion raises the first and turns the second
/// from true to false without moving the postmaster start time, so the restart list reads both across consecutive samples. NULL is the honest value
/// for a row stored before this rung and a read treats it as unknown, never as a change. An older build writes its own column list, so the columns
/// stay NULL for the rows it writes.
/// </summary>
public static class PgWriteStatsTimeline
{
    /// <summary>The store schema version that has these columns.</summary>
    public const int Version = 377;

    /// <summary>The column the schema probe looks for: the last one the rung adds.</summary>
    public const string SentinelColumnName = "in_recovery";

    /// <summary>The rung's script: two nullable columns appended in the order the collector's payload gives them.</summary>
    public const string MigrationSql = """
/* V377 (#12106): the timeline id and the recovery state of each pg_write_stats sample. NULL for a row written before this rung. */
ALTER TABLE collect.pg_write_stats
    ADD COLUMN IF NOT EXISTS timeline_id integer,
    ADD COLUMN IF NOT EXISTS in_recovery boolean;
""";
}
