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
/// The PostgreSQL targets' instance readings for the fleet card (#12094, #12095): the backend count against <c>max_connections</c>, the
/// settings waiting for a restart, and the postmaster start time. One statement for a set of server ids, shared by the service's
/// <c>get_fleet_overview</c> and the Viewer's fleet view so the two cards read one number.
///
/// <para>Every probe is bounded on the table's own <c>collection_time</c> and takes one newest row per server (#3895). The backend count is the SUM of
/// <c>pg_database_stats.numbackends</c> at the newest instant, the numerator <c>PG_CONNECTION_SATURATION</c> divides by the ceiling, so the tile and the
/// analysis result use one count. It counts backends attached to a database, not the walsender or background workers. <c>max_connections</c> and the
/// pending-restart settings come from the newest server-wide <c>pg_server_config</c> snapshot, so they carry the blind spot the
/// <c>get_pg_server_config</c> guide states for a server whose monitoring role cannot read <c>pg_file_settings</c>. The pending FILE value is not stored,
/// only the running one. A reading with nothing inside its floor is null, never zero.</para>
/// </summary>
public static class DarlingPgInstanceReader
{
    /// <summary>How old the newest <c>pg_database_stats</c> instant may be and still be the card's backend count (the collector runs every minute).</summary>
    public static readonly TimeSpan ConnectionsFreshness = TimeSpan.FromMinutes(30);

    /// <summary>How old the newest <c>pg_server_config</c> snapshot may be and still state max_connections and the pending restarts (hourly collector).</summary>
    public static readonly TimeSpan ConfigFreshness = TimeSpan.FromHours(6);

    /// <summary>How old the newest <c>pg_write_stats</c> row may be and still state the postmaster start time.</summary>
    public static readonly TimeSpan UptimeFreshness = TimeSpan.FromHours(2);

    /// <summary>$1 the server ids, $2 the floor for the backend count, $3 the floor for the config snapshot, $4 the floor for the write stats (naive UTC).</summary>
    public const string Sql = @"
SELECT
    s.server_id,
    conn.connections,
    cfg.max_connections,
    snap.collection_time AS snapshot_time,
    cfg.pending_count,
    cfg.pending_names,
    w.postmaster_start_time
FROM unnest($1::int[]) AS s(server_id)
LEFT JOIN LATERAL
(
    SELECT SUM(d.numbackends) AS connections
    FROM pg_database_stats AS d
    WHERE d.server_id = s.server_id
    AND   d.collection_time =
    (
        SELECT n.collection_time
        FROM pg_database_stats AS n
        WHERE n.server_id = s.server_id
        AND   n.collection_time >= $2
        ORDER BY n.collection_time DESC
        LIMIT 1
    )
) AS conn ON true
LEFT JOIN LATERAL
(
    SELECT k.collection_time
    FROM pg_server_config AS k
    WHERE k.server_id = s.server_id
    AND   k.collection_time >= $3
    ORDER BY k.collection_time DESC
    LIMIT 1
) AS snap ON true
LEFT JOIN LATERAL
(
    SELECT
        MAX(c.setting) FILTER (WHERE c.name = 'max_connections') AS max_connections,
        COUNT(*) FILTER (WHERE coalesce(c.pending_restart, false)) AS pending_count,
        string_agg(c.name, ',' ORDER BY c.name) FILTER (WHERE coalesce(c.pending_restart, false)) AS pending_names
    FROM pg_server_config AS c
    WHERE c.server_id = s.server_id
    AND   c.collection_time = snap.collection_time
    AND   c.database_name IS NULL
    AND   c.role_name IS NULL
    AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
) AS cfg ON snap.collection_time IS NOT NULL
LEFT JOIN LATERAL
(
    SELECT x.postmaster_start_time
    FROM pg_write_stats AS x
    WHERE x.server_id = s.server_id
    AND   x.collection_time >= $4
    AND   x.postmaster_start_time IS NOT NULL
    ORDER BY x.collection_time DESC
    LIMIT 1
) AS w ON true";

    /// <summary>One server's readings. <see cref="PendingRestartCount"/> is null when no config snapshot was inside the floor (not measured), 0 when none are pending.</summary>
    public sealed record Row(
        long? Connections, long? MaxConnections, int? PendingRestartCount, IReadOnlyList<string> PendingRestartSettings, DateTime? PostmasterStartTime);

    public static async Task<Dictionary<int, Row>> ReadAsync(
        NpgsqlDataSource postgres, IReadOnlyCollection<int> serverIds, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(serverIds);

        var map = new Dictionary<int, Row>();
        if (serverIds.Count == 0)
        {
            return map;
        }

        var ids = new int[serverIds.Count];
        serverIds.CopyTo(ids, 0);
        await using var command = postgres.CreateCommand(Sql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = ids });
        /* Naive UTC at the bind: Kind=Utc is not rejected, Npgsql infers timestamptz and PostgreSQL zone-shifts it. */
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Naive(nowUtc - ConnectionsFreshness) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Naive(nowUtc - ConfigFreshness) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = Naive(nowUtc - UptimeFreshness) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var snapshotTaken = !reader.IsDBNull(3);
            long? maxConnections = !reader.IsDBNull(2)
                && long.TryParse(reader.GetString(2), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
                ? parsed
                : null;
            IReadOnlyList<string> pending = snapshotTaken && !reader.IsDBNull(5)
                ? reader.GetString(5).Split(',', StringSplitOptions.RemoveEmptyEntries)
                : [];
            map[reader.GetInt32(0)] = new Row(
                reader.IsDBNull(1) ? null : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                maxConnections,
                snapshotTaken && !reader.IsDBNull(4) ? Convert.ToInt32(reader.GetValue(4), CultureInfo.InvariantCulture) : null,
                pending,
                reader.IsDBNull(6) ? null : reader.GetDateTime(6));
        }

        return map;
    }

    /// <summary>Backend count as a percent of <c>max_connections</c>, one decimal. Null when either figure is missing or the ceiling is not positive.
    /// It divides by the setting itself, not the usable ceiling <c>PG_CONNECTION_SATURATION</c> takes after the reserved slots.</summary>
    public static double? ConnectionPercent(long? connections, long? maxConnections) =>
        connections is { } used && maxConnections is > 0
            ? Math.Round(used * 100.0 / maxConnections.Value, 1, MidpointRounding.AwayFromZero)
            : null;

    private const int AdvisoryNames = 5;

    /// <summary>The card's advisory line for settings waiting for a restart (#12094), or null when none are or none were measured. Lists at most five names, then a count of the rest.</summary>
    public static string? PendingRestartAdvisory(int? count, IReadOnlyList<string>? names)
    {
        if (count is not > 0)
        {
            return null;
        }

        var listed = new List<string>();
        if (names is not null)
        {
            foreach (var name in names)
            {
                if (listed.Count == AdvisoryNames) break;
                listed.Add(name);
            }
        }

        var more = count.Value - listed.Count;
        var tail = listed.Count == 0
            ? string.Empty
            : ": " + string.Join(", ", listed) + (more > 0 ? $" and {more} more" : string.Empty);
        return count.Value == 1
            ? "1 setting is waiting for a restart" + tail
            : $"{count.Value} settings are waiting for a restart" + tail;
    }

    /// <summary>Whole days and hours, then hours and minutes under a day, then minutes.</summary>
    public static string UptimeText(long seconds)
    {
        var minutes = seconds / 60;
        if (minutes < 60) return minutes.ToString(CultureInfo.InvariantCulture) + "m";
        var hours = minutes / 60;
        return hours < 24
            ? $"{hours}h {minutes % 60}m"
            : $"{hours / 24}d {hours % 24}h";
    }

    private static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);
}
