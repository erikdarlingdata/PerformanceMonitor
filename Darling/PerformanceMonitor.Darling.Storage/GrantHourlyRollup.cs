/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V354 (#11213): <c>collect.query_stats_grant_hourly</c>, a grant-only hourly continuous aggregate over
/// <c>collect.query_stats</c> that holds each hour's newest grant for the high-impact read's memory rank.
/// <para><c>grant_pick</c> is <c>MAX(ARRAY[...])</c> of the four-element array the reader's hourly route builds:
/// collection time and plan creation time as epoch microseconds, the CPU delta, then the grant. A missing
/// creation time or CPU delta takes the smallest bigint and a missing grant takes -1, so each sorts below every
/// real value, and the reader maps -1 back to NULL.</para>
/// <para>Created <c>WITH NO DATA</c>, materialized only, off the hourly phase grid
/// (<see cref="TimescaleSupport.OffGridAggregates"/>) with the io hourly's refresh policy, so its first run
/// fills the last day. Not compressed. A store without TimescaleDB gets nothing. An older build never reads it,
/// so rolling back needs no step.</para>
/// </summary>
public static class GrantHourlyRollup
{
    /// <summary>The store schema version of the rung that creates the aggregate.</summary>
    public const int Version = 354;

    /// <summary>The aggregate's name in the <c>collect</c> schema.</summary>
    public const string View = "query_stats_grant_hourly";

    /// <summary>The table the aggregate reads.</summary>
    public const string SourceTable = "query_stats";

    /// <summary>How long the aggregate keeps its buckets: three days, past the one day its refresh policy re-materializes.</summary>
    public const string RetentionInterval = "3 days";

    /// <summary>The refresh policy's window start: the io hourly's, one day back.</summary>
    public const string RefreshStartOffset = "1 day";

    /// <summary>The aggregate's CREATE, materialized only and <c>WITH NO DATA</c>: the refresh policy from the ensure sweep fills it.</summary>
    public static readonly string CreateSql = $@"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.{View}
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT server_id, query_hash, time_bucket('1 hour', collection_time) AS bucket,
    MAX(ARRAY[
               CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint),
               COALESCE(CAST(EXTRACT(EPOCH FROM creation_time) * 1000000 AS bigint), -9223372036854775807),
               COALESCE(delta_worker_time, -9223372036854775807),
               COALESCE(max_grant_kb, -1)]) AS grant_pick
FROM collect.{SourceTable}
WHERE {TimescaleSupport.IntervalHonestSourceFilter}
AND   delta_execution_count > 0
AND   query_hash IS NOT NULL AND query_hash <> ''
GROUP BY server_id, query_hash, bucket
WITH NO DATA";

    /// <summary>The refresh policy: the io hourly's window (one day), end offset and cadence (one hour), off the phase grid.</summary>
    public static string AddRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            View,
            RefreshStartOffset,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            phaseMinutes: null);

    /// <summary>
    /// The rung's text: the aggregate where TimescaleDB is installed and <c>query_stats</c> is a hypertable, nothing
    /// elsewhere. Idempotent, with no refill marker because the refresh policy fills the day the reader needs.
    /// </summary>
    public static readonly string MigrationSql = $@"
DO $$
DECLARE
    v_hypertable boolean := false;
BEGIN
    IF to_regclass('timescaledb_information.hypertables') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''{SourceTable}'')'
        INTO v_hypertable;
    END IF;

    IF v_hypertable THEN
        EXECUTE '{CreateSql.Replace("'", "''", StringComparison.Ordinal)}';
    END IF;
END $$;";
}
