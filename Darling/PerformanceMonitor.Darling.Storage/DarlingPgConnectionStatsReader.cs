/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>pg_connection_stats</c> (#12769). The rows of one capture share <c>collection_time</c>, which is the capture's key, and each
/// capture has one totals row (<c>is_total</c>).
/// </summary>
public static class DarlingPgConnectionStatsReader
{
    /// <summary>A gap longer than this between two captures gives the interval no new-session rate.</summary>
    public const int MaxRatedGapSeconds = 300;

    /// <summary>The group_by words <see cref="GetBreakdownAsync"/> takes.</summary>
    public static readonly IReadOnlyList<string> GroupByWords = ["state", "database", "user", "application", "client"];

    /// <param name="LatestTimeUtc">The newest capture in the window.</param>
    /// <param name="LatestTotal">Its connection count.</param>
    /// <param name="LatestGroups">The distinct state, database, user, application and client groups it saw, "others" included.</param>
    /// <param name="StateIsRedacted">True when it held a session the monitoring login may not see.</param>
    /// <param name="PeakTotal">The most connections any capture in the window saw, at <paramref name="PeakTimeUtc"/>.</param>
    public sealed record PgConnectionTotals(
        DateTime LatestTimeUtc, long LatestTotal, long LatestGroups, bool StateIsRedacted, long PeakTotal, DateTime PeakTimeUtc, long Captures);

    /// <param name="Name">The group_by value. "(others)" is the groups past the collector's cap, "(local socket)" a client with no address,
    /// "(hidden)" a client or state the login may not see.</param>
    /// <param name="Connections">In the newest capture, 0 when the group was only seen earlier.</param>
    /// <param name="MaxStateSeconds">In the newest capture, null when the group is not in it or the state age is hidden.</param>
    /// <param name="GroupsTotal">The groups the group_by has over the window, before the limit (#12834). The same on every row.</param>
    public sealed record PgConnectionGroup(
        string Name, long Connections, long NewConnections, long LongIdleConnections, long? MaxStateSeconds, long PeakConnections,
        DateTime PeakTimeUtc, long GroupsTotal = 0);

    /// <param name="CollectionTimeUtc">The bucket's start. Its counts are those of the capture in it with the most connections.</param>
    /// <param name="NewSessionsPerMinute">From the server's session counter over the bucket's rated intervals. Null when it has none.</param>
    public sealed record PgConnectionTrendPoint(
        DateTime CollectionTimeUtc, long Total, long Active, long Idle, long IdleInTransaction, long Hidden, long Other,
        double? NewSessionsPerMinute);

    /// <summary>A settings snapshot older than this at the window's end gives no ceiling: the limit may have changed since.</summary>
    public const int CeilingFreshDays = 3;

    /// <summary>The settings the usable ceiling comes from, and when they were collected. <c>Reserved</c> is null before PostgreSQL 16.</summary>
    public sealed record PgConnectionCeiling(long MaxConnections, long SuperuserReserved, long? Reserved, DateTime CollectedUtc)
    {
        public long Usable => MaxConnections - SuperuserReserved - (Reserved ?? 0);
    }

    private const string Window = "server_id = $1 AND collection_time > $2 AND collection_time <= $3";

    public static readonly string TotalsSql = $"""
        WITH captures AS (
            SELECT collection_time, total_connections, groups_total, state_is_redacted
            FROM pg_connection_stats
            WHERE {Window}
            AND   is_total
        )
        SELECT
            l.collection_time, l.total_connections, l.groups_total, l.state_is_redacted,
            p.total_connections, p.collection_time,
            (SELECT count(*) FROM captures)
        FROM (SELECT * FROM captures ORDER BY collection_time DESC LIMIT 1) AS l
        CROSS JOIN (SELECT * FROM captures ORDER BY total_connections DESC, collection_time DESC LIMIT 1) AS p
        """;

    private static string BreakdownSql(string key) => $"""
        WITH latest AS (
            SELECT max(collection_time) AS capture_time
            FROM pg_connection_stats
            WHERE {Window}
            AND   is_total
        ),
        per_capture AS (
            SELECT
                collection_time,
                {key} AS name,
                sum(connections)::bigint AS connections,
                sum(new_connections)::bigint AS new_connections,
                sum(long_idle_connections)::bigint AS long_idle_connections,
                max(max_state_seconds) AS max_state_seconds
            FROM pg_connection_stats
            WHERE {Window}
            AND   NOT is_total
            GROUP BY 1, 2
        )
        SELECT
            p.name,
            coalesce(sum(p.connections) FILTER (WHERE p.collection_time = l.capture_time), 0)::bigint,
            coalesce(sum(p.new_connections) FILTER (WHERE p.collection_time = l.capture_time), 0)::bigint,
            coalesce(sum(p.long_idle_connections) FILTER (WHERE p.collection_time = l.capture_time), 0)::bigint,
            max(p.max_state_seconds) FILTER (WHERE p.collection_time = l.capture_time),
            max(p.connections),
            (array_agg(p.collection_time ORDER BY p.connections DESC, p.collection_time DESC))[1],
            count(*) OVER ()
        FROM per_capture AS p
        CROSS JOIN latest AS l
        GROUP BY p.name
        ORDER BY 2 DESC, 6 DESC, 1
        LIMIT $4
        """;

    public static readonly string ByStateSql = BreakdownSql("coalesce(state, 'unknown')");

    public static readonly string ByDatabaseSql = BreakdownSql("CASE WHEN is_other THEN '(others)' ELSE coalesce(database_name, '(none)') END");

    public static readonly string ByUserSql = BreakdownSql("CASE WHEN is_other THEN '(others)' ELSE coalesce(username, '(none)') END");

    public static readonly string ByApplicationSql =
        BreakdownSql("CASE WHEN is_other THEN '(others)' ELSE coalesce(nullif(application_name, ''), '(not set)') END");

    /* A null address is a local socket on a session the login can see, and unknown on a hidden one. */
    public static readonly string ByClientSql = BreakdownSql(
        "CASE WHEN is_other THEN '(others)' WHEN client_addr IS NOT NULL THEN client_addr WHEN state = '(hidden)' THEN '(hidden)' ELSE '(local socket)' END");

    private static readonly string RatedInterval =
        $"gained >= 0 AND seconds > 0 AND seconds <= {MaxRatedGapSeconds.ToString(CultureInfo.InvariantCulture)} AND NOT server_changed";

    /* The server starts that changed, from the day before $2 to $3. */
    private static string ServerChangesCte => """
        server_changes AS MATERIALIZED (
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
        )
        """;

    /// <summary>
    /// The CTEs ending in <c>session_rates(collection_time, per_minute)</c>: each capture's new sessions per minute, null when the interval
    /// has no rate, by <see cref="TrendSql"/>'s rule. $1 server_id, $2 window start (inclusive), $3 window end under <paramref name="upTo"/>.
    /// </summary>
    public static string NewSessionRatesCtes(string upTo) => $"""
        WITH {ServerChangesCte},
        rate_captures AS (
            SELECT
                collection_time,
                sessions_established - lag(sessions_established) OVER (ORDER BY collection_time) AS gained,
                lag(collection_time) OVER (ORDER BY collection_time) AS previous_capture
            FROM pg_connection_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time {upTo} $3
            AND   is_total
        ),
        rate_intervals AS (
            SELECT
                collection_time,
                gained,
                extract(epoch FROM (collection_time - previous_capture))::double precision AS seconds,
                EXISTS (SELECT 1 FROM server_changes AS c WHERE r.collection_time > c.previous_sample AND r.previous_capture < c.changed_by) AS server_changed
            FROM rate_captures AS r
        ),
        session_rates AS (
            SELECT
                collection_time,
                CASE WHEN {RatedInterval} THEN gained * 60.0 / seconds END::double precision AS per_minute
            FROM rate_intervals
        )
        """;

    /* The counter is rated per interval: a fallen value (a reset or a dropped database), a gap over the limit, or a null (before
       PostgreSQL 14) gives that interval no rate. Neither does an interval over a changed server start time: after a failover the
       counter is another server's and can be higher. The start time comes from pg_write_stats, and the server changed at some point
       between the two samples of a server_changes row. The extra day finds the sample before the window.
       The state counts are those of the bucket's peak capture. They are summed in the one pass that reads the totals: joining the
       peaks back to the table ran for over 90 s on a store with no statistics yet. */
    public static readonly string TrendSql = $"""
        WITH {ServerChangesCte},
        per_capture AS (
            SELECT
                collection_time,
                max(total_connections) FILTER (WHERE is_total) AS total_connections,
                max(sessions_established) FILTER (WHERE is_total) AS sessions_established,
                sum(connections) FILTER (WHERE NOT is_total AND state = 'active') AS active,
                sum(connections) FILTER (WHERE NOT is_total AND state = 'idle') AS idle,
                sum(connections) FILTER (WHERE NOT is_total AND state LIKE 'idle in transaction%') AS idle_in_transaction,
                sum(connections) FILTER (WHERE NOT is_total AND state = '(hidden)') AS hidden
            FROM pg_connection_stats
            WHERE {Window}
            GROUP BY collection_time
            HAVING bool_or(is_total)
        ),
        captures AS (
            SELECT
                *,
                sessions_established - lag(sessions_established) OVER (ORDER BY collection_time) AS gained,
                lag(collection_time) OVER (ORDER BY collection_time) AS previous_capture
            FROM per_capture
        ),
        totals AS (
            SELECT
                *,
                extract(epoch FROM (collection_time - previous_capture))::double precision AS seconds,
                EXISTS (SELECT 1 FROM server_changes AS c WHERE captures.collection_time > c.previous_sample AND captures.previous_capture < c.changed_by) AS server_changed,
                GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {TrendBucketSql.OriginSql}), $2) AS bucket_start
            FROM captures
        )
        SELECT
            bucket_start,
            max(total_connections),
            coalesce((array_agg(active ORDER BY total_connections DESC, collection_time DESC))[1], 0)::bigint,
            coalesce((array_agg(idle ORDER BY total_connections DESC, collection_time DESC))[1], 0)::bigint,
            coalesce((array_agg(idle_in_transaction ORDER BY total_connections DESC, collection_time DESC))[1], 0)::bigint,
            coalesce((array_agg(hidden ORDER BY total_connections DESC, collection_time DESC))[1], 0)::bigint,
            (sum(gained) FILTER (WHERE {RatedInterval}) * 60.0
                / sum(seconds) FILTER (WHERE {RatedInterval}))::double precision
        FROM totals
        GROUP BY bucket_start
        ORDER BY bucket_start
        """;

    /* The newest snapshot from $2 up to the window's end, $3. Per-database and per-role overrides are not the server's setting. */
    public const string CeilingSql = """
        SELECT
            max(c.setting) FILTER (WHERE c.name = 'max_connections'),
            max(c.setting) FILTER (WHERE c.name = 'superuser_reserved_connections'),
            max(c.setting) FILTER (WHERE c.name = 'reserved_connections'),
            max(c.collection_time)
        FROM pg_server_config AS c
        WHERE c.server_id = $1
        AND   c.collection_time =
        (
            SELECT max(x.collection_time)
            FROM pg_server_config AS x
            WHERE x.server_id = $1
            AND   x.collection_time >= $2
            AND   x.collection_time <= $3
        )
        AND   c.collection_time >= $2
        AND   c.collection_time <= $3
        AND   c.database_name IS NULL
        AND   c.role_name IS NULL
        AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
        AND   c.name IN ('max_connections', 'superuser_reserved_connections', 'reserved_connections')
        """;

    /// <summary>The window's newest and peak captures. Null when it has no capture.</summary>
    public static async Task<PgConnectionTotals?> GetTotalsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = Command(postgres, TotalsSql, serverId, startUtc, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new PgConnectionTotals(
            Utc(reader.GetDateTime(0)), reader.GetInt64(1), reader.GetInt64(2), !reader.IsDBNull(3) && reader.GetBoolean(3),
            reader.GetInt64(4), Utc(reader.GetDateTime(5)), reader.GetInt64(6));
    }

    /// <summary>The window's connections by <paramref name="groupBy"/> (one of <see cref="GroupByWords"/>), newest count first.</summary>
    public static async Task<List<PgConnectionGroup>> GetBreakdownAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string groupBy, int limit,
        CancellationToken cancellationToken = default)
    {
        var sql = groupBy switch
        {
            "state" => ByStateSql,
            "database" => ByDatabaseSql,
            "user" => ByUserSql,
            "application" => ByApplicationSql,
            "client" => ByClientSql,
            _ => throw new ArgumentException($"Unknown group_by '{groupBy}'.", nameof(groupBy)),
        };

        var groups = new List<PgConnectionGroup>();
        await using var command = Command(postgres, sql, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            groups.Add(new PgConnectionGroup(
                reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3),
                reader.IsDBNull(4) ? null : reader.GetInt64(4), reader.GetInt64(5), Utc(reader.GetDateTime(6)),
                reader.GetInt64(7)));
        }

        return groups;
    }

    /// <summary>Connections and new sessions per minute, one point per bucket of <paramref name="bucketMinutes"/>.</summary>
    public static async Task<List<PgConnectionTrendPoint>> GetTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        var points = new List<PgConnectionTrendPoint>();
        await using var command = Command(postgres, TrendSql, serverId, startUtc, endUtc);
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            long total = reader.GetInt64(1), active = reader.GetInt64(2), idle = reader.GetInt64(3), inTransaction = reader.GetInt64(4),
                hidden = reader.GetInt64(5);
            points.Add(new PgConnectionTrendPoint(
                Utc(reader.GetDateTime(0)), total, active, idle, inTransaction, hidden,
                total - active - idle - inTransaction - hidden,
                reader.IsDBNull(6) ? null : reader.GetDouble(6)));
        }

        return points;
    }

    /// <summary>The newest connection settings collected by <paramref name="endUtc"/>. Null when none were.</summary>
    public static async Task<PgConnectionCeiling?> GetCeilingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        foreach (var lowerBound in DarlingPgServerConfigReader.ConfigSnapshotLowerBounds(endUtc))
        {
            await using var command = Command(postgres, CeilingSql, serverId, lowerBound, endUtc);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken)
                && !reader.IsDBNull(0) && !reader.IsDBNull(1)
                && long.TryParse(reader.GetString(0), NumberStyles.Integer, CultureInfo.InvariantCulture, out var max)
                && long.TryParse(reader.GetString(1), NumberStyles.Integer, CultureInfo.InvariantCulture, out var superuser))
            {
                long? reserved = !reader.IsDBNull(2)
                    && long.TryParse(reader.GetString(2), NumberStyles.Integer, CultureInfo.InvariantCulture, out var slots)
                        ? slots
                        : null;
                return new PgConnectionCeiling(max, superuser, reserved, Utc(reader.GetDateTime(3)));
            }
        }

        return null;
    }

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime startUtc, DateTime endUtc)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind: the columns are naive UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        return command;
    }

    private static DateTime Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);
}
