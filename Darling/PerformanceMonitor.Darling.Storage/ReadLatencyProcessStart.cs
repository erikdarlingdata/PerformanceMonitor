/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The service process start instant in each <c>collect.read_latency</c> bucket key (#9434), so
/// <c>get_read_latency</c> can split timings by build and a restart inside an hour writes a second row.
/// <para>A primary key cannot name a nullable column and older rows have no start, so the key is a unique index
/// with <c>NULLS NOT DISTINCT</c> (PostgreSQL 15+). An older build's flush names the old key and fails (42P10)
/// until the rollback statement in docs/darling/admin.md restores it. No Lite twin.</para>
/// <para>Idempotent.</para>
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
