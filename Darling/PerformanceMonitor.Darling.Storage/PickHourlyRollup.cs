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
/// V357 (#11213): <c>collect.query_stats_pick_hourly</c>, a continuous aggregate over <c>collect.query_stats</c> that keeps each (server, hash, hour)'s best
/// text pick and best plan pick as one sortable string each. The high-impact read's sample lookup reads it for the span's whole hours below the rollup's
/// ceiling, so the lookup no longer reads every raw row of every kept hash (about 3,400 random buffers for each hash on a cold store). It is a separate
/// aggregate, not a column of <see cref="GrantHourlyRollup"/>: a continuous aggregate's query takes no new column, and changing V354's would drop and recreate
/// an aggregate that stores already hold.
///
/// <para><b>Key and columns.</b> (server_id, query_hash, bucket), <c>bucket = time_bucket('1 hour', collection_time)</c>. <c>text_pick</c> is the maximum, over
/// the hour's rows that carry text, of a fixed-width string: the execution count (offset to an unsigned 20 digit number, a missing count lowest), the collection
/// time and the plan creation time as epoch microseconds (a missing creation time lowest), a flag that is 1 when the row holds the text inline, then the text
/// digest as lowercase hex with each digit mirrored (<c>0</c> to <c>f</c>), so the maximum is the smallest digest and a missing digest, which is shorter,
/// loses. Its order is the sample lookup's own: busiest row, then newest, then newest plan creation, then inline text, then the smallest digest.
/// <c>plan_pick</c> is the same over the rows that carry a plan: execution count, collection time, the inline flag, then the plan digest as hex (not mirrored,
/// so a tie takes the largest digest).</para>
///
/// <para><b>The digest is fixed width.</b> <c>query_text_digest</c> and <c>query_plan_digest</c> are <c>bytea</c> holding a SHA-256
/// (<see cref="PayloadDimensions.Digest"/>, 32 bytes), and <c>encode(.., 'hex')</c> writes two lowercase hex digits per byte, so the key is 64 characters wide
/// with no padding needed. The reader decodes the hex back to <c>bytea</c> to find the row.</para>
///
/// <para><b>Row filter.</b> A non-empty <c>query_hash</c> only: the sample lookup reads rows the honest-source filter and the execution-count filter leave in.</para>
///
/// <para><b>Lifecycle.</b> Materialized only and created <c>WITH NO DATA</c>, nothing refilled by the rung. It is off the hourly phase grid
/// (<see cref="TimescaleSupport.OffGridAggregates"/>) with the grant rollup's refresh policy (start offset one day, end offset and schedule one hour), so its
/// first run fills the last day. The reader gates on this aggregate's ceiling, so an empty aggregate is safe. Retention
/// <see cref="RetentionInterval"/> through the registry's retention list, a leaf whose coverage is itself. It is not compressed: it holds three days.</para>
///
/// <para><b>A store without TimescaleDB</b> gets nothing: the rung and the ensure sweep return early, and the sample lookup runs its raw statement.</para>
///
/// <para><b>Rolling back.</b> An older build never reads this aggregate, so rolling back past it needs no step and no README line.</para>
/// </summary>
public static class PickHourlyRollup
{
    /// <summary>The store schema version of the rung that creates the aggregate.</summary>
    public const int Version = 357;

    /// <summary>The aggregate's name in the <c>collect</c> schema.</summary>
    public const string View = "query_stats_pick_hourly";

    /// <summary>The table the aggregate reads.</summary>
    public const string SourceTable = "query_stats";

    /// <summary>How long the aggregate keeps its buckets: three days, past the one day its refresh policy re-materializes.</summary>
    public const string RetentionInterval = "3 days";

    /// <summary>The refresh policy's window start: one day back, as the grant rollup's.</summary>
    public const string RefreshStartOffset = "1 day";

    /// <summary>
    /// The text pick's key over a group of rows, as an aggregate. The key is a byte-ordered string, so <c>MAX</c> compares it <c>COLLATE "C"</c> (#11213): in the
    /// database's default collation an ICU collation with numeric ordering (<c>-u-kn</c>) reads each run of digits as a number, and the key's leading digit run
    /// changes length with the digest's first hex character, so such a store would pick the wrong row.
    /// The sample lookup builds the same expression from raw rows for the hours the rollup does
    /// not hold, so a rollup bucket and a raw edge compare under one order.
    /// </summary>
    public const string TextPickKeySql = @"MAX((CASE WHEN ((query_text IS NOT NULL AND query_text <> '') OR query_text_digest IS NOT NULL) THEN lpad((COALESCE(delta_execution_count, -9223372036854775807)::numeric + 9223372036854775808)::text, 20, '0') || lpad(CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint)::text, 17, '0') || lpad((COALESCE(CAST(EXTRACT(EPOCH FROM creation_time) * 1000000 AS bigint), -1) + 1)::text, 17, '0') || CASE WHEN query_text IS NOT NULL THEN '1' ELSE '0' END || translate(COALESCE(encode(query_text_digest, 'hex'), ''), '0123456789abcdef', 'fedcba9876543210') END) COLLATE ""C"")";

    /// <summary>The plan pick's key over a group of rows, as an aggregate (see <see cref="TextPickKeySql"/>).</summary>
    public const string PlanPickKeySql = @"MAX((CASE WHEN ((query_plan_xml IS NOT NULL AND query_plan_xml <> '') OR query_plan_digest IS NOT NULL) THEN lpad((COALESCE(delta_execution_count, -9223372036854775807)::numeric + 9223372036854775808)::text, 20, '0') || lpad(CAST(EXTRACT(EPOCH FROM collection_time) * 1000000 AS bigint)::text, 17, '0') || CASE WHEN query_plan_xml IS NOT NULL THEN '1' ELSE '0' END || COALESCE(encode(query_plan_digest, 'hex'), '') END) COLLATE ""C"")";

    /// <summary>The aggregate's CREATE, materialized only and <c>WITH NO DATA</c>: the refresh policy from the ensure sweep fills it.</summary>
    public static readonly string CreateSql = $@"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.{View}
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT server_id, query_hash, time_bucket('1 hour', collection_time) AS bucket,
    {TextPickKeySql} AS text_pick,
    {PlanPickKeySql} AS plan_pick
FROM collect.{SourceTable}
WHERE query_hash IS NOT NULL AND query_hash <> ''
GROUP BY server_id, query_hash, bucket
WITH NO DATA";

    /// <summary>The refresh policy: one day, end offset and cadence one hour, off the phase grid.</summary>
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
