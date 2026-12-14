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
/// V354 (#11213): <c>collect.query_stats_grant_hourly</c>, a grant-only hourly continuous aggregate over <c>collect.query_stats</c>. The high-impact
/// read's memory rank takes each hash's newest grant inside its span. The io hourly cannot carry that (a continuous aggregate's query takes no new
/// column, and a sibling io hourly would hold a second copy of every rollup column), so this aggregate holds one column, the newest row's pick.
///
/// <para><b>Key and column.</b> (server_id, query_hash, bucket), <c>bucket = time_bucket('1 hour', collection_time)</c>. <c>grant_pick</c> is
/// <c>MAX(ARRAY[...])</c> of the same four-element array the high-impact reader's hourly route builds for its <c>newest</c> pick: collection time and
/// plan creation time as epoch microseconds, the CPU delta, then the grant. A missing creation time or CPU delta takes the smallest bigint and a missing
/// grant takes -1, so each sorts below every real value, and the reader maps -1 back to NULL. Collection time leads, so the array's maximum is the
/// hour's newest row under the raw statement's own order (collection time, creation time, CPU delta). The database is not in the key because the
/// grant pass groups by hash alone.</para>
///
/// <para><b>Row filter.</b> The honest-source filter (<see cref="TimescaleSupport.IntervalHonestSourceFilter"/>), <c>delta_execution_count &gt; 0</c> and
/// a non-empty <c>query_hash</c>, the filter the reader's raw statement applies.</para>
///
/// <para><b>Lifecycle.</b> Materialized only and created <c>WITH NO DATA</c>, nothing refilled by the rung. It is off the hourly phase grid
/// (<see cref="TimescaleSupport.OffGridAggregates"/>) with the io hourly's refresh policy (start offset one day, end offset and schedule one hour), so its
/// first run fills the last day. The reader gates on this aggregate's coverage, so an empty aggregate is safe. Retention
/// <see cref="RetentionInterval"/> through the registry's retention list, a leaf whose coverage is itself. It is not compressed: it holds three days,
/// and the off-grid rollups of that size (the hourly wait totals, five days) are not either.</para>
///
/// <para><b>A store without TimescaleDB</b> gets nothing: the rung and the ensure sweep return early. The reader that uses this aggregate never runs there.</para>
///
/// <para><b>Rolling back.</b> An older build never reads this aggregate, so rolling back past it needs no step and no README line.</para>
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
    /// The rung's text: the aggregate where TimescaleDB is installed and <c>query_stats</c> is a hypertable (catalog-only, <c>WITH NO DATA</c>), nothing
    /// elsewhere. The ensure sweep that follows gives it the refresh policy and the retention. Idempotent, and no refill marker, because the policy fills
    /// the one day the reader needs.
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
