/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one copy of the database-state deviation read (#7647), shared by the Database State alert, the fleet roll-up and the Viewer's server
/// card so they carry the same two-sample rule, expected states and <c>(ignore)</c> setting.
/// </summary>
public static class DarlingDatabaseStateDeviations
{
    /// <summary>
    /// The databases whose state deviates from their expected state in BOTH of the two most recent collections (absorbing restart
    /// transients and a standby secondary's RESTORING flicker), plus databases with no baseline whose effective state is critical in both.
    /// Skips the "(ignore)" sentinel. Uses the effective state (STANDBY for a log-shipping secondary). $1 server_id.
    /// </summary>
    public const string Sql = $@"
WITH newest AS (
    SELECT MAX(collection_time) AS t FROM database_states WHERE server_id = $1
),
prev AS (
    SELECT MAX(collection_time) AS t FROM database_states
    WHERE server_id = $1 AND collection_time < (SELECT t FROM newest)
),
latest AS (
    SELECT ds.database_name, CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END AS eff
    FROM database_states ds
    WHERE ds.server_id = $1 AND ds.collection_time = (SELECT t FROM newest)
),
previous AS (
    SELECT ds.database_name, CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END AS eff
    FROM database_states ds
    WHERE ds.server_id = $1 AND ds.collection_time = (SELECT t FROM prev)
),{Tail}";

    /// <summary>
    /// #7017: <see cref="Sql"/> bounded below by <c>collection_time</c> $2. The floor is the PREVIOUS collection's time, never the newest:
    /// the two-sample rule needs both rows, and a floor at the newest would turn every deviation into "no deviation".
    /// </summary>
    public const string SinceSql = $@"
WITH newest AS (
    SELECT MAX(collection_time) AS t FROM database_states WHERE server_id = $1 AND collection_time >= $2
),
prev AS (
    SELECT MAX(collection_time) AS t FROM database_states
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time < (SELECT t FROM newest)
),
latest AS (
    SELECT ds.database_name, CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END AS eff
    FROM database_states ds
    WHERE ds.server_id = $1 AND ds.collection_time >= $2 AND ds.collection_time = (SELECT t FROM newest)
),
previous AS (
    SELECT ds.database_name, CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END AS eff
    FROM database_states ds
    WHERE ds.server_id = $1 AND ds.collection_time >= $2 AND ds.collection_time = (SELECT t FROM prev)
),{Tail}";

    /// <summary>
    /// The deviation rows and final select the two reads share. #7017: the read ALWAYS returns at least one row (a NULL
    /// <c>database_name</c> when nothing deviates) carrying the previous and newest collection times, which the next read's floor comes
    /// from. The reader skips a NULL name as "no deviation".
    /// </summary>
    private const string Tail = $@"
dev AS (
    SELECT l.database_name, l.eff,
           COALESCE(e.expected_state, '') AS expected_state,
           COALESCE(e.last_alerted_state, '') AS last_alerted_state
    FROM latest l
    JOIN previous p
      ON p.database_name = l.database_name
    LEFT JOIN config.database_state_expected e
      ON  e.server_id = $1
      AND e.database_name = l.database_name
    WHERE (e.expected_state IS NULL
            AND l.eff IN ({DatabaseStateTokens.CriticalSqlList})
            AND p.eff IN ({DatabaseStateTokens.CriticalSqlList}))
       OR (e.expected_state IS NOT NULL AND e.expected_state <> '(ignore)'
            AND l.eff IS DISTINCT FROM e.expected_state
            AND p.eff IS DISTINCT FROM e.expected_state)
)
SELECT d.database_name, d.eff, d.expected_state, d.last_alerted_state,
       (SELECT t FROM prev) AS previous_collection_time,
       (SELECT t FROM newest) AS newest_collection_time
FROM (SELECT 1) AS one
LEFT JOIN dev AS d ON true
ORDER BY d.database_name";

    /// <summary>
    /// How far back a snapshot of each server may be and still count for the fleet card and the Viewer's server card (#7647): the floor of
    /// <see cref="SinceSql"/>. It follows the interval each server's database_states collector is set to, so the two snapshots of the
    /// two-sample rule fit inside it (#13441).
    /// </summary>
    public static async Task<Dictionary<int, TimeSpan>> ReadFreshnessAsync(
        NpgsqlConnection connection, IReadOnlyCollection<int> serverIds, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var intervals = await CollectorWatchReader.EffectiveIntervalMinutesByServerAsync(
            connection, serverIds, "database_states", commandTimeoutSeconds, cancellationToken);
        return intervals.ToDictionary(p => p.Key, p => DatabaseStateCardRules.Freshness(p.Value));
    }

    /// <summary>
    /// Reads one server's deviations for the fleet card (#7647) through <see cref="SinceSql"/>, the Database State alert's statement.
    /// A server without two snapshots inside its limit (<see cref="ReadFreshnessAsync"/>) comes back <see cref="DatabaseStateRead.Collected"/> false: never healthy
    /// and never zero.
    /// </summary>
    public static async Task<DatabaseStateRead> ReadAsync(
        NpgsqlConnection connection, int serverId, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var freshness = await ReadFreshnessAsync(connection, [serverId], commandTimeoutSeconds, cancellationToken);
        return await ReadWithinAsync(connection, serverId, nowUtc, freshness[serverId], commandTimeoutSeconds, cancellationToken);
    }

    /// <summary>The same read with a limit the caller already holds, for a loop over many servers.</summary>
    public static async Task<DatabaseStateRead> ReadWithinAsync(
        NpgsqlConnection connection, int serverId, DateTime nowUtc, TimeSpan freshness, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var deviations = new List<DatabaseStateDeviation>();
        var collected = false;
        DateTime? newest = null;
        using var command = new NpgsqlCommand(SinceSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = DateTime.SpecifyKind(nowUtc - freshness, DateTimeKind.Unspecified)
        });
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* The read always returns a row carrying the times (database_name NULL when nothing deviates). The two-sample rule needs BOTH the newest and the
               previous snapshot inside the window: with one, the join drops every row, so "no deviations" would only mean "could not judge", and a
               RECOVERY_PENDING server would read healthy. A NULL in either time is therefore not collected. */
            if (!reader.IsDBNull(4) && !reader.IsDBNull(5))
            {
                collected = true;
                newest = DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc);
            }

            if (reader.IsDBNull(0))
            {
                continue;
            }

            deviations.Add(new DatabaseStateDeviation(
                reader.GetString(0),
                reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                reader.IsDBNull(2) ? string.Empty : reader.GetString(2)));
        }

        return new DatabaseStateRead(collected, deviations, collected ? newest : null);
    }

    /// <summary>
    /// #11968: <see cref="SinceSql"/> for every id in $1, one lateral probe per id, so each server's read is the statement and the index read it was and
    /// its rows are the same rows, each led by the server id. A server always has at least one row (the NULL-name row carrying the times). $2 the floor.
    /// </summary>
    public static readonly string FleetSinceSql =
        "SELECT s.server_id, x.database_name, x.eff, x.expected_state, x.last_alerted_state, x.previous_collection_time, x.newest_collection_time "
        + "FROM unnest($1::int[]) AS s(server_id) CROSS JOIN LATERAL (" + SinceSql.Replace("$1", "s.server_id") + ") AS x ORDER BY s.server_id, x.database_name";

    /// <summary>
    /// #11968: the read of one server for every id in <paramref name="serverIds"/>, one statement per distinct limit (<see cref="ReadFreshnessAsync"/>), an answer per id equal to the per-server one, so a server with
    /// no snapshot is <see cref="DatabaseStateRead.Collected"/> false here too.
    /// </summary>
    public static async Task<Dictionary<int, DatabaseStateRead>> ReadFleetAsync(
        NpgsqlConnection connection, IReadOnlyList<int> serverIds, DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        var ids = serverIds.Distinct().ToArray();
        var found = ids.ToDictionary(id => id, _ => (Deviations: new List<DatabaseStateDeviation>(), Collected: false, Newest: (DateTime?)null));
        if (ids.Length == 0)
        {
            return new Dictionary<int, DatabaseStateRead>();
        }

        var limits = await ReadFreshnessAsync(connection, ids, commandTimeoutSeconds, cancellationToken);
        foreach (var group in ids.GroupBy(id => limits[id]))
        {
            await ReadFleetGroupAsync(connection, group.ToArray(), nowUtc, group.Key, found, commandTimeoutSeconds, cancellationToken);
        }

        return found.ToDictionary(p => p.Key, p => new DatabaseStateRead(p.Value.Collected, p.Value.Deviations, p.Value.Collected ? p.Value.Newest : null));
    }

    private static async Task ReadFleetGroupAsync(
        NpgsqlConnection connection, int[] ids, DateTime nowUtc, TimeSpan freshness,
        Dictionary<int, (List<DatabaseStateDeviation> Deviations, bool Collected, DateTime? Newest)> found, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        using var command = new NpgsqlCommand(FleetSinceSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = ids });
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = DateTime.SpecifyKind(nowUtc - freshness, DateTimeKind.Unspecified)
        });
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverId = reader.GetInt32(0);
            var row = found[serverId];
            if (!reader.IsDBNull(5) && !reader.IsDBNull(6))
            {
                row.Collected = true;
                row.Newest = DateTime.SpecifyKind(reader.GetDateTime(6), DateTimeKind.Utc);
            }

            if (!reader.IsDBNull(1))
            {
                row.Deviations.Add(new DatabaseStateDeviation(
                    reader.GetString(1),
                    reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                    reader.IsDBNull(3) ? string.Empty : reader.GetString(3)));
            }

            found[serverId] = row;
        }
    }

    /// <summary>Which of the deviations the alert grades Critical (<see cref="DatabaseStateTokens.SeverityFor"/>), in the order the read returned them.</summary>
    public static IReadOnlyList<DatabaseStateDeviation> Critical(IReadOnlyList<DatabaseStateDeviation> deviations) =>
        DatabaseStateCardRules.Critical(deviations, d => d.State);

    /// <summary>The Needs attention reason clause, in <see cref="DatabaseStateCardRules.Reason"/>'s words.</summary>
    public static string Reason(IReadOnlyList<DatabaseStateDeviation> deviations) =>
        DatabaseStateCardRules.Reason(deviations, d => d.Database, d => d.State);

    /// <summary>How many database names the reason and the tile name before "and N more".</summary>
    public const int NamesShown = DatabaseStateCardRules.NamesShown;
}

/// <summary>One database whose state is not its expected state in both of the two newest snapshots (#7647). <see cref="State"/> is the effective state
/// (STANDBY for a log-shipping secondary), <see cref="Expected"/> is empty for a pending critical first observation.</summary>
public sealed record DatabaseStateDeviation(
    [property: JsonPropertyName("database")] string Database,
    [property: JsonPropertyName("state")] string State,
    [property: JsonPropertyName("expected")] string Expected);

/// <summary>What the deviation read found for one server. <see cref="Collected"/> false means no snapshot inside the freshness window: the state of its
/// databases is unknown, which is not the same as none deviating. <see cref="Collected"/> needs two snapshots inside the window (the two-sample rule), so
/// a window holding one reads as not collected. <see cref="NewestCollectionUtc"/> is the time of the newest snapshot (UTC), null when not collected.</summary>
public sealed record DatabaseStateRead(bool Collected, IReadOnlyList<DatabaseStateDeviation> Deviations, DateTime? NewestCollectionUtc = null);
