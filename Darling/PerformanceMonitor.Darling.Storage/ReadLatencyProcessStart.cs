/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service process's start instant on each <c>collect.read_latency</c> bucket (#9434), so <c>get_read_latency</c> can split a route's
/// timings before and after a new build started.
/// <para>The table keeps one row per hour, route, outcome and window band, and a flush adds into an existing row, so a restart inside an
/// hour mixed two processes in one row. <c>process_started_at</c> in the key writes a second row for that hour.</para>
/// <para>V148's primary key (rewritten by V182) cannot name a nullable column and older rows have no start, so the primary key is
/// dropped for a unique index with <c>NULLS NOT DISTINCT</c> (PostgreSQL 15, the store minimum is 16). The flush's <c>ON CONFLICT</c>
/// names the index's columns. An older build's flush names the old key, which no index matches, so it fails (42P10) until the rollback
/// statement in docs/darling/admin.md restores the primary key. No Lite twin: Lite records no read latency.</para>
/// <para>Idempotent: IF NOT EXISTS and IF EXISTS throughout.</para>
/// </summary>
public static class ReadLatencyProcessStart
{
    /// <summary>The store migration that adds the column and moves the key. One constant so a renumber is mechanical.</summary>
    public const int Version = 315;

    /// <summary>The unique index that is the bucket key from this rung on. The probe finds the rung by this name.</summary>
    public const string KeyIndexName = "uq_read_latency_key";

    /// <summary>The rung's statement.</summary>
    public const string Sql = @"
ALTER TABLE collect.read_latency
    ADD COLUMN IF NOT EXISTS process_started_at timestamptz;

ALTER TABLE collect.read_latency DROP CONSTRAINT IF EXISTS read_latency_pkey;

CREATE UNIQUE INDEX IF NOT EXISTS uq_read_latency_key
    ON collect.read_latency (metric_time, surface, route, outcome, window_band, process_started_at)
    NULLS NOT DISTINCT;";
}
