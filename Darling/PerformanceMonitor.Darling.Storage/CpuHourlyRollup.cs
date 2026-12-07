/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V337 (#10530): the hourly CPU rollups kept 13 months, so a CPU lookback can reach past the 30 days of raw minute CPU.
/// <c>collect.cpu_utilization_hourly</c> over <c>collect.cpu_utilization_stats</c> (SQL Server) and <c>collect.pg_cpu_utilization_hourly</c>
/// over <c>collect.pg_cpu_utilization</c> (PostgreSQL).
///
/// <para><b>Key.</b> (server_id, bucket, sample_hour). Both raw tables are hypertables on <c>collection_time</c>, so the aggregate's
/// <c>time_bucket</c> is on that column, while the minute a row measures is <c>sample_time_utc</c> (SQL Server) or <c>sample_time</c>
/// (PostgreSQL). A poll that catches up after a gap writes earlier minutes under a later <c>collection_time</c>, and a five minute
/// PostgreSQL poll carries minutes of the hour before. The third key, the sample's own hour, keeps each minute in the hour it measures.
/// One sample hour can then sit in two or more bucket rows, and <see cref="CpuHourlyRollupReader"/> adds them back together.</para>
///
/// <para><b>Combinable pieces, not finished values.</b> Each row holds the count of sampled rows, the sum and the max of CPU, and a
/// 130-slot per-value count, TimescaleDB's core <c>histogram(cpu, 0, 128, 128)</c>: slot 1 counts values below 0, slot k + 2 counts
/// values in [k, k + 1) for k from 0 to 127, slot 130 counts values of 128 and above. The bounds are a power of two so the bucket
/// arithmetic is exact for every whole percent: with bounds of 0 to 101 the double rounding puts 29, 57, 58 and 59 one bucket low.
/// Counts and sums add, maxima take the max, and the
/// histogram adds slot by slot, so the combined hour's mean, max and p95 are the same as one row over all its minutes. SQL Server CPU is a
/// whole percent, so its p95 is exact. PostgreSQL CPU is fractional, so its p95 is the whole percent at or below the exact value. The
/// histogram is one array column and is kept because #10524's hourly p95 projection reads it. The SQL Server rollup also keeps the
/// other-process CPU's count of non-NULL values, sum and max, so its mean and max can be read beside the SQL Server CPU.</para>
///
/// <para><b>No CPU count inside.</b> The reader takes each hour's CPU count from <c>collect.server_properties</c>
/// (<see cref="CpuHourlyRollupReader"/>), never stored here. The rung also moves <c>server_properties</c>' retention to the rollups'
/// 396 days where it still holds the old 365 day default (<see cref="ServerPropertiesRetentionSql"/>).</para>
///
/// <para><b>A minute stored twice is counted twice.</b> The raw tables carry no key on the sample minute (<c>PgSchemaGenerator</c>). The
/// SQL Server collector skips a re-read ring buffer record by a 20 s watermark tolerance, so a step of the monitored server's clock past
/// that tolerance can store a minute again under a new stamp, and two writers for one server at once could do the same on either engine.
/// Both are rare by construction. The reader flags a combined sample hour with more rows than its engine writes in an hour (one per
/// sampled minute, and one per 15 seconds on Azure SQL Database, <see cref="MaxRowsPerSampleHourFor"/>) and never trims it.</para>
///
/// <para><b>Lifecycle.</b> A continuous aggregate (materialized only, created <c>WITH NO DATA</c>) where the raw table is a hypertable, a
/// plain view over the same select elsewhere (<see cref="CreateSqlServerFallbackViewSql"/>), which the ensure sweep drops for the
/// aggregate once the table is a hypertable. Off the hourly phase grid (<see cref="TimescaleSupport.OffGridAggregates"/>): the
/// refresh policy is <c>wait_stats_hourly</c>'s, four days of window on the hourly cadence. Retention <see cref="RetentionInterval"/>
/// through the registry's retention list, a leaf whose coverage is itself.</para>
/// </summary>
public static class CpuHourlyRollup
{
    /// <summary>The store schema version of the rung that creates the two rollups.</summary>
    public const int Version = 337;

    /// <summary>The SQL Server CPU rollup.</summary>
    public const string SqlServerView = "cpu_utilization_hourly";

    /// <summary>The PostgreSQL CPU rollup.</summary>
    public const string PostgresView = "pg_cpu_utilization_hourly";

    /// <summary>How long both rollups keep their buckets: 13 months, so a lookback can hold a year and the same weeks of the year before.
    /// Written in days, as every retention horizon in the registry is: 396 days is the first whole day past 13 average months.</summary>
    public const string RetentionInterval = "396 days";

    /// <summary>The materialization chunk width of both rollups, in days (#10585). The ensure sweep holds every other off-grid aggregate
    /// at one day (#3893) so a short horizon is not over-held. These two keep 396 days, where one day left about 396 uncompressed chunks
    /// each for a 13 month read to plan, so they take 30. A 30 day chunk holds data up to 426 days against the 396 day horizon, because
    /// <c>drop_chunks</c> removes a chunk only once its whole range is past it. See
    /// <see cref="TimescaleSupport.OffGridMaterializationChunkIntervalSpanFor"/>.</summary>
    public const int MaterializationChunkDays = 30;

    /// <summary>The most rows one sample hour holds when no minute is stored twice, for a target that writes one row per sampled minute:
    /// a PostgreSQL target, and a SQL Server read from the scheduler ring buffer.</summary>
    public const int MaxRowsPerSampleHour = 60;

    /// <summary>The most rows one Azure SQL Database sample hour holds: its collector reads <c>sys.dm_db_resource_stats</c>, which holds one
    /// row per 15 seconds.</summary>
    public const int AzureSqlDatabaseMaxRowsPerSampleHour = 240;

    /// <summary>The row bound of a SQL Server sample hour by the engine edition of its <c>server_properties</c> snapshot. A server with no
    /// snapshot reads as one row per minute.</summary>
    public static int MaxRowsPerSampleHourFor(int? engineEdition)
        => ServerHardwareScope.HardwareIsTheHosts(engineEdition) ? AzureSqlDatabaseMaxRowsPerSampleHour : MaxRowsPerSampleHour;

    /// <summary>The histogram's upper bound and bucket count: one bucket per whole value from 0 to 127. A power of two, so
    /// <c>width_bucket(v, 0, 128, 128)</c> is exactly v + 1 for every whole percent v.</summary>
    public const int HistogramBuckets = 128;

    /// <summary>The histogram's slot count: an underflow slot, one slot per whole value from 0 to 127, and an overflow slot.</summary>
    public const int HistogramSlots = HistogramBuckets + 2;

    /// <summary>The plain SQL twin of <c>histogram(value, 0, 128, 128)</c>: slot k (1-based) counts the rows whose
    /// <c>width_bucket(value, 0, 128, 128)</c> is k - 1, the bucket rule TimescaleDB's histogram uses.</summary>
    private static string PlainHistogram(string value)
        => "ARRAY[" + string.Join(", ", Enumerable.Range(0, HistogramSlots).Select(slot =>
            $"count(*) FILTER (WHERE width_bucket(({value})::double precision, 0, {HistogramBuckets}, {HistogramBuckets}) = {slot})")) + "]::integer[]";

    private static string SqlServerSelect(string bucket, Func<string, string> histogram) => $@"SELECT
    server_id,
    {bucket} AS bucket,
    date_trunc('hour', sample_time_utc) AS sample_hour,
    count(*) AS sample_count,
    sum(sqlserver_cpu_utilization) AS cpu_sum,
    max(sqlserver_cpu_utilization) AS cpu_max,
    {histogram("sqlserver_cpu_utilization")} AS cpu_histogram,
    count(other_process_cpu_utilization) AS other_sample_count,
    sum(other_process_cpu_utilization) AS other_cpu_sum,
    max(other_process_cpu_utilization) AS other_cpu_max
FROM collect.cpu_utilization_stats
WHERE sample_time_utc IS NOT NULL
AND   sqlserver_cpu_utilization IS NOT NULL";

    private static string PostgresSelect(string bucket, Func<string, string> histogram) => $@"SELECT
    server_id,
    {bucket} AS bucket,
    date_trunc('hour', sample_time) AS sample_hour,
    count(*) AS sample_count,
    sum(cpu_percent) AS cpu_sum,
    max(cpu_percent) AS cpu_max,
    {histogram("cpu_percent")} AS cpu_histogram
FROM collect.pg_cpu_utilization
WHERE sample_time IS NOT NULL
AND   cpu_percent IS NOT NULL";

    private static string TimescaleHistogram(string value) => $"histogram({value}, 0, {HistogramBuckets}, {HistogramBuckets})";

    /// <summary>The SQL Server rollup's CREATE, materialized only and <c>WITH NO DATA</c>: the refresh policy from the ensure sweep fills it.</summary>
    public static readonly string CreateSqlServerSql = $@"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.{SqlServerView}
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
{SqlServerSelect("time_bucket('1 hour', collection_time)", TimescaleHistogram)}
GROUP BY server_id, bucket, sample_hour
WITH NO DATA";

    /// <summary>The PostgreSQL rollup's CREATE, materialized only and <c>WITH NO DATA</c>.</summary>
    public static readonly string CreatePostgresSql = $@"CREATE MATERIALIZED VIEW IF NOT EXISTS collect.{PostgresView}
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
{PostgresSelect("time_bucket('1 hour', collection_time)", TimescaleHistogram)}
GROUP BY server_id, bucket, sample_hour
WITH NO DATA";

    /// <summary>The plain view <see cref="SqlServerView"/> is on a store whose <c>cpu_utilization_stats</c> is not a hypertable: the same
    /// select with <c>date_trunc('hour')</c> for <c>time_bucket</c> and the plain SQL histogram, so it answers the rows the aggregate holds.</summary>
    public static readonly string CreateSqlServerFallbackViewSql = $@"CREATE OR REPLACE VIEW collect.{SqlServerView} AS
{SqlServerSelect("date_trunc('hour', collection_time)", PlainHistogram)}
GROUP BY server_id, date_trunc('hour', collection_time), date_trunc('hour', sample_time_utc)";

    /// <summary>The plain view <see cref="PostgresView"/> is on a store whose <c>pg_cpu_utilization</c> is not a hypertable.</summary>
    public static readonly string CreatePostgresFallbackViewSql = $@"CREATE OR REPLACE VIEW collect.{PostgresView} AS
{PostgresSelect("date_trunc('hour', collection_time)", PlainHistogram)}
GROUP BY server_id, date_trunc('hour', collection_time), date_trunc('hour', sample_time)";

    /// <summary>The SQL Server rollup's refresh policy: <c>wait_stats_hourly</c>'s window, cadence and end offset, off the grid.</summary>
    public static string AddSqlServerRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            SqlServerView,
            TimescaleSupport.DailyRefreshStartOffset,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            phaseMinutes: null);

    /// <summary>The PostgreSQL rollup's refresh policy, the SQL Server one's.</summary>
    public static string AddPostgresRefreshPolicySql()
        => TimescaleSupport.AddContinuousAggregatePolicySql(
            PostgresView,
            TimescaleSupport.DailyRefreshStartOffset,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            TimescaleSupport.HourlyRefreshScheduleInterval,
            phaseMinutes: null);

    /// <summary>The raw table each rollup reads.</summary>
    public static readonly (string View, string Source, string CreateSql, string FallbackSql)[] Rollups =
    {
        (SqlServerView, "cpu_utilization_stats", CreateSqlServerSql, CreateSqlServerFallbackViewSql),
        (PostgresView, "pg_cpu_utilization", CreatePostgresSql, CreatePostgresFallbackViewSql),
    };

    /// <summary>
    /// The rung's text, V273's shape once per rollup: the continuous aggregate where the raw table is already a hypertable (catalog-only,
    /// <c>WITH NO DATA</c>), else the plain view when the name is free. The ensure sweep that follows gives the aggregate its refresh policy
    /// and retention, and replaces a plain view once the table is a hypertable. Idempotent.
    /// </summary>
    public static readonly string MigrationSql = BuildMigrationSql();

    private static string BuildMigrationSql()
    {
        var body = string.Empty;
        foreach (var (view, source, createSql, fallbackSql) in Rollups)
        {
            body += $@"
    v_hypertable := false;
    IF to_regclass('timescaledb_information.hypertables') IS NOT NULL THEN
        EXECUTE 'SELECT EXISTS (SELECT 1 FROM timescaledb_information.hypertables WHERE hypertable_schema = ''collect'' AND hypertable_name = ''{source}'')'
        INTO v_hypertable;
    END IF;

    IF v_hypertable THEN
        v_created := to_regclass('collect.{view}') IS NULL;
        EXECUTE '{createSql.Replace("'", "''", StringComparison.Ordinal)}';
        IF v_created AND EXISTS (SELECT 1 FROM collect.{source} LIMIT 1) THEN
            {RefillMarkerSql(view)}
        END IF;
    ELSIF to_regclass('collect.{view}') IS NULL THEN
        EXECUTE '{fallbackSql.Replace("'", "''", StringComparison.Ordinal)}';
    END IF;
";
        }

        return $@"
DO $$
DECLARE
    v_hypertable boolean := false;
    v_created boolean := false;
BEGIN{body}END $$;
{ServerPropertiesRetentionSql}";
    }

    /// <summary>
    /// The #10320 refill marker for <paramref name="view"/>, the row <c>TimescaleSupport.MarkRebuiltRollupAsync</c> writes. The rung
    /// writes it when it creates the aggregate <c>WITH NO DATA</c> over a raw table that holds rows: the ensure sweep that follows finds
    /// the aggregate already there and writes none, and the refresh policy fills only its four day window, so without the marker the
    /// raw history older than that is never rolled up and is lost once raw retention drops it. A marker already standing keeps its width.
    /// </summary>
    private static string RefillMarkerSql(string view) => $@"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
            VALUES (0, '{TimescaleSupport.RebuiltRollupRefillOwner}', '{view}', '{TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets}', now() AT TIME ZONE 'UTC')
            ON CONFLICT (server_id, collector_name, state_key) DO NOTHING;";

    /// <summary>The retention <c>server_properties</c> keeps by default, the rollups' horizon in days, so the hours a CPU lookback reads
    /// still hold the snapshot that gives their CPU count.</summary>
    public const int ServerPropertiesRetentionDays = 396;

    /// <summary>The old <c>server_properties</c> default the rung moves. A store whose <c>config_collector_schedules</c> row holds any
    /// other value set it on purpose and keeps it.</summary>
    public const int OldServerPropertiesRetentionDays = 365;

    /// <summary>The rung's retention step: every <c>server_properties</c> schedule row still at the old default moves to
    /// <see cref="ServerPropertiesRetentionDays"/>. A store with no row reads the shared default, which is 396 already. Idempotent.</summary>
    public static string ServerPropertiesRetentionSql => $@"
UPDATE config.config_collector_schedules
SET    retention_days = {ServerPropertiesRetentionDays}
WHERE  lower(collector_name) = 'server_properties'
AND    retention_days = {OldServerPropertiesRetentionDays};";

    /// <summary>The viewer probe's mark for V337: both rollups exist, as an aggregate or a plain view. Neither is ever dropped for good.</summary>
    public const string ProbeSentinelSql =
        "to_regclass('collect.cpu_utilization_hourly') IS NOT NULL AND to_regclass('collect.pg_cpu_utilization_hourly') IS NOT NULL";
}
