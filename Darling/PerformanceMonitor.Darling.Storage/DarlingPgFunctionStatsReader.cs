/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #12757: reads the stored <c>pg_function_stats</c> counters for <c>get_pg_top_functions</c> and differences them between a function's consecutive
/// stored captures in the window. A counter that fell is a new start and the new value counts whole. A function's first capture in the window is only the
/// baseline, so one left out of a capture by the collector's cap is measured from its last stored value and never from zero.
/// <c>stats_reset</c> does not decide a reset: single-function resets do not move it. A step over a change of <c>postmaster_start_time</c> counts
/// nothing and marks the row: a clean restart keeps the counters, and after a crash, a failover or a new target they are another count.
/// </summary>
public static class DarlingPgFunctionStatsReader
{
    public const string OrderBySelf = "self";
    public const string OrderByTotal = "total";

    /// <param name="CounterReset">A counter fell or the server's start time changed inside the window, so some activity around it is not counted.</param>
    /// <param name="StatsReset">The database's <c>pg_stat_database.stats_reset</c> at the function's last capture, UTC.</param>
    public sealed record PgFunctionRow(
        string DatabaseName, long FunctionOid, string SchemaName, string FunctionName, string IdentityArguments, string LanguageName,
        long Calls, double TotalTimeMs, double SelfTimeMs, bool CounterReset, DateTime LastSeen, DateTime? StatsReset);

    /// <param name="ActiveFunctions">Every function with activity in the window, before the row cap.</param>
    /// <param name="ActiveSelfTimeMs">The self time of all of them, so a share does not depend on the row cap.</param>
    public sealed record PgFunctionPage(IReadOnlyList<PgFunctionRow> Rows, int ActiveFunctions, double ActiveSelfTimeMs)
    {
        public double? SelfSharePct(PgFunctionRow row) => ActiveSelfTimeMs > 0 ? 100.0 * row.SelfTimeMs / ActiveSelfTimeMs : null;
    }

    /* $1 server_id, $2/$3 window (naive UTC), $4 database name or NULL, $5 true to order by total time, $6 row cap.
       The server changed at some point between the two pg_write_stats samples of a server_changes row. The extra day finds the sample before the window. */
    public const string TopSql = """
        WITH server_changes AS MATERIALIZED (
            SELECT previous_sample, collection_time AS changed_by
            FROM (
                SELECT collection_time, postmaster_start_time,
                       lag(collection_time) OVER series AS previous_sample,
                       lag(postmaster_start_time) OVER series AS previous_start
                FROM pg_write_stats
                WHERE server_id = $1
                AND   collection_time >= $2::timestamp - interval '1 day'
                AND   collection_time <= $3
                AND   postmaster_start_time IS NOT NULL
                WINDOW series AS (ORDER BY collection_time)
            ) AS samples
            WHERE postmaster_start_time <> previous_start
        ),
        steps AS (
            SELECT database_name, function_oid, schema_name, function_name, identity_arguments, language_name,
                   collection_time, stats_reset, calls, total_time_ms, self_time_ms,
                   lag(collection_time) OVER w AS p_time,
                   lag(calls) OVER w AS p_calls,
                   lag(total_time_ms) OVER w AS p_total,
                   lag(self_time_ms) OVER w AS p_self
            FROM pg_function_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            AND   ($4::text IS NULL OR database_name = $4)
            WINDOW w AS (PARTITION BY database_name, function_oid ORDER BY collection_time)
        ),
        marked AS (
            SELECT *, (calls < p_calls OR total_time_ms < p_total OR self_time_ms < p_self) AS restarted,
                   EXISTS (SELECT 1 FROM server_changes AS c WHERE steps.collection_time > c.previous_sample AND steps.p_time < c.changed_by) AS server_changed
            FROM steps
        ),
        per_function AS (
            SELECT
                database_name,
                function_oid,
                (array_agg(schema_name ORDER BY collection_time DESC))[1] AS schema_name,
                (array_agg(function_name ORDER BY collection_time DESC))[1] AS function_name,
                (array_agg(identity_arguments ORDER BY collection_time DESC))[1] AS identity_arguments,
                (array_agg(language_name ORDER BY collection_time DESC))[1] AS language_name,
                coalesce(sum(CASE WHEN p_calls IS NULL OR server_changed THEN 0 WHEN restarted THEN calls ELSE calls - p_calls END), 0)::bigint AS calls,
                coalesce(sum(CASE WHEN p_calls IS NULL OR server_changed THEN 0 WHEN restarted THEN total_time_ms ELSE total_time_ms - p_total END), 0) AS total_time_ms,
                coalesce(sum(CASE WHEN p_calls IS NULL OR server_changed THEN 0 WHEN restarted THEN self_time_ms ELSE self_time_ms - p_self END), 0) AS self_time_ms,
                coalesce(bool_or(restarted OR server_changed), false) AS counter_reset,
                max(collection_time) AS last_seen,
                (array_agg(stats_reset ORDER BY collection_time DESC))[1] AS stats_reset
            FROM marked
            GROUP BY database_name, function_oid
        )
        SELECT database_name, function_oid, schema_name, function_name, identity_arguments, language_name,
               calls, total_time_ms, self_time_ms, counter_reset, last_seen, stats_reset,
               count(*) OVER ()::int AS active_functions, sum(self_time_ms) OVER () AS active_self_time_ms
        FROM per_function
        WHERE calls > 0
        ORDER BY CASE WHEN $5 THEN total_time_ms ELSE self_time_ms END DESC, database_name, function_oid
        LIMIT $6
        """;

    /// <summary>The server-wide <c>track_functions</c> the config collector last stored at or before the window's end. $1 server_id, $2 window end.</summary>
    public const string TrackFunctionsSql = """
        SELECT setting
        FROM pg_server_config
        WHERE server_id = $1
        AND   name = 'track_functions'
        AND   collection_time <= $2
        AND   database_name IS NULL
        AND   role_name IS NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    public static async Task<PgFunctionPage> GetTopFunctionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? databaseName, bool orderByTotal, int limit,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TopSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)databaseName ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { Value = orderByTotal });
        command.Parameters.Add(new NpgsqlParameter { Value = limit });

        var rows = new List<PgFunctionRow>();
        var active = 0;
        var activeSelf = 0.0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            active = reader.GetInt32(12);
            activeSelf = reader.GetDouble(13);
            rows.Add(new PgFunctionRow(
                reader.GetString(0), reader.GetInt64(1), reader.GetString(2), reader.GetString(3), reader.IsDBNull(4) ? "" : reader.GetString(4), reader.GetString(5),
                reader.GetInt64(6), reader.GetDouble(7), reader.GetDouble(8), reader.GetBoolean(9),
                DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc),
                reader.IsDBNull(11) ? null : DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc)));
        }

        return new PgFunctionPage(rows, active, activeSelf);
    }

    /// <summary>The collected <c>track_functions</c> value, or null when the server configuration has not been collected.</summary>
    public static async Task<string?> GetTrackFunctionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TrackFunctionsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }
}
