/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V334 (#10435): <c>collect.overview_baseline_entries</c>, the Overview baseline table. One row per server, metric and key day holds the
/// 30-day baseline the provider computes for that day (the 193 tier rows of the robust scaffold, as parallel arrays), the window start, and
/// the clock the tiers were keyed on (<c>utc_offset_minutes</c>, <c>time_zone_id</c>). The service writes the rows for the two daily
/// Overview lanes (CPU and the I/O latency chart) once a day; the Viewer reads the row for today's key before it computes, so a first open
/// of a server tab reads a primary key instead of a 30-day aggregate.
///
/// <para><c>compute_version</c> names the compute the row came from. A reader skips a row whose version it does not know and computes
/// instead, so a build that changes the compute bumps <see cref="ComputeVersion"/> and never reads an older build's answer as its own.</para>
///
/// <para><b>An older build ignores the table.</b> It neither writes nor reads it, and nothing it reads changes, so the rollback list needs
/// no line for this rung.</para>
/// </summary>
public static class OverviewBaselineEntries
{
    /// <summary>
    /// The store schema version that adds the table. The one place the number is written: the migration, the schema version constant and
    /// the Viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 334;

    /// <summary>The table.</summary>
    public const string Table = "collect.overview_baseline_entries";

    /// <summary>
    /// The compute a row holds: the arm text, the robust tier scaffold and the reader's column contract as this build has them. A change to
    /// any of them that can change a tier's numbers bumps this, so rows the older compute wrote are skipped until the writer replaces them.
    /// </summary>
    public const short ComputeVersion = 1;

    /// <summary>
    /// Key days kept. The Viewer reads only today's key, so yesterday's row is the most a reader can still want (a Viewer open across
    /// midnight); anything older is past every window a reader asks for.
    /// </summary>
    public const int RetentionDays = 2;

    /// <summary>The DDL of the rung: a plain table keyed (server_id, metric_name, key_day). Idempotent.</summary>
    public const string CreateSql = """
CREATE TABLE IF NOT EXISTS collect.overview_baseline_entries (
    server_id integer NOT NULL,
    metric_name text NOT NULL,
    key_day timestamp NOT NULL,
    compute_version smallint NOT NULL,
    window_start timestamp NOT NULL,
    utc_offset_minutes integer,
    time_zone_id text,
    hour_of_day integer[] NOT NULL,
    day_of_week integer[] NOT NULL,
    mean_value double precision[] NOT NULL,
    stddev_value double precision[] NOT NULL,
    sample_count bigint[] NOT NULL,
    distinct_days bigint[] NOT NULL,
    median_value double precision[] NOT NULL,
    mad_value double precision[] NOT NULL,
    written_at timestamp NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    CONSTRAINT overview_baseline_entries_pkey PRIMARY KEY (server_id, metric_name, key_day)
);
""";

    /// <summary>The writer's upsert: $1 server, $2 metric, $3 key day, $4 compute version, $5 window start, $6 offset, $7 zone id, $8..$15 the tier arrays.</summary>
    public const string UpsertSql = """
INSERT INTO collect.overview_baseline_entries
    (server_id, metric_name, key_day, compute_version, window_start, utc_offset_minutes, time_zone_id,
     hour_of_day, day_of_week, mean_value, stddev_value, sample_count, distinct_days, median_value, mad_value, written_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, now() AT TIME ZONE 'UTC')
ON CONFLICT (server_id, metric_name, key_day) DO UPDATE SET
    compute_version = EXCLUDED.compute_version,
    window_start = EXCLUDED.window_start,
    utc_offset_minutes = EXCLUDED.utc_offset_minutes,
    time_zone_id = EXCLUDED.time_zone_id,
    hour_of_day = EXCLUDED.hour_of_day,
    day_of_week = EXCLUDED.day_of_week,
    mean_value = EXCLUDED.mean_value,
    stddev_value = EXCLUDED.stddev_value,
    sample_count = EXCLUDED.sample_count,
    distinct_days = EXCLUDED.distinct_days,
    median_value = EXCLUDED.median_value,
    mad_value = EXCLUDED.mad_value,
    written_at = EXCLUDED.written_at;
""";

    /// <summary>The reader's primary-key read: $1 server, $2 metric, $3 key day.</summary>
    public const string ReadSql = """
SELECT compute_version, window_start, utc_offset_minutes, time_zone_id,
       hour_of_day, day_of_week, mean_value, stddev_value, sample_count, distinct_days, median_value, mad_value
FROM collect.overview_baseline_entries
WHERE server_id = $1 AND metric_name = $2 AND key_day = $3;
""";

    /// <summary>The writer's skip list: the servers that already hold a current entry for $1 metric and $2 key day.</summary>
    public const string WrittenServersSql = """
SELECT server_id
FROM collect.overview_baseline_entries
WHERE metric_name = $1 AND key_day = $2 AND compute_version = $3;
""";

    /// <summary>
    /// The servers with rows in <paramref name="relation"/> at or after $1 (the last day), one indexed probe per registered server on the
    /// relation's (server_id, collection_time) index, so a server with no rows in the last day gets no entry and its reader computes.
    /// </summary>
    public static string ServersWithRowsSql(string relation) => $"""
SELECT s.server_id
FROM collect.servers AS s
WHERE EXISTS (SELECT 1 FROM {relation} AS r WHERE r.server_id = s.server_id AND r.collection_time >= $1)
ORDER BY s.server_id;
""";

    /// <summary>The retention sweep's delete: every key day before $1.</summary>
    public const string PruneSql = """
DELETE FROM collect.overview_baseline_entries
WHERE key_day < $1::timestamp;
""";
}
