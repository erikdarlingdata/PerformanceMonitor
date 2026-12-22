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
/// V357 (#11213): <c>collect.query_stats_pick_hourly</c>, a continuous aggregate keeping each (server, hash, hour)'s best
/// text and plan pick as sortable strings, so the high-impact sample lookup skips raw rows. Separate from
/// <see cref="GrantHourlyRollup"/> because a continuous aggregate's query takes no new column.
///
/// <para><c>text_pick</c> is the max of a fixed-width string in the sample lookup's order: execution count, collection and
/// plan creation time, inline-text flag, then the digest hex mirrored so the smallest wins. <c>plan_pick</c> covers rows
/// with a plan, digest not mirrored. Digests are SHA-256 (<see cref="PayloadDimensions.Digest"/>), fixed width.</para>
///
/// <para>Materialized only, <c>WITH NO DATA</c>, off the hourly phase grid (<see cref="TimescaleSupport.OffGridAggregates"/>).
/// The reader gates on its ceiling. Retention is <see cref="RetentionInterval"/>, not compressed. Without TimescaleDB the
/// lookup runs its raw statement.</para>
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
    /// The text pick's key over a group of rows, as an aggregate. <c>MAX</c> compares it <c>COLLATE "C"</c> (#11213): an ICU collation with numeric
    /// ordering (<c>-u-kn</c>) reads digit runs as numbers, and the key's leading digit run changes length with the digest's first hex character.
    /// The sample lookup builds the same expression from raw rows for hours the rollup lacks.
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
    /// The rung's text: the aggregate where TimescaleDB is installed and <c>query_stats</c> is a hypertable, nothing elsewhere. Idempotent, with no refill
    /// marker because the refresh policy from the ensure sweep fills the one day the reader needs.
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
