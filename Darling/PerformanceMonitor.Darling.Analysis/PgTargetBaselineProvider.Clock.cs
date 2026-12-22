/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// The PostgreSQL target's clock for the hour-of-week bucket key (#3691, #3749). A PostgreSQL target has no
/// <c>server_properties</c> row, so its clock is <c>TimeZone</c> (an IANA name) in <c>pg_server_config</c>. A zone id knows DST,
/// and <c>TimeZoneInfo.FindSystemTimeZoneById</c> resolves IANA on every OS (ICU on Windows). The override hands the resolver
/// <c>(null, setting)</c> and inherits the <c>$4..$6</c> bind, the cached <c>LocalClockWindow</c> and the source check that
/// forbids a bare <c>collection_time</c> key.
/// <para>The row is the latest snapshot at or before the window end (windows can be historical), session-scoped sources
/// (<c>DarlingPgServerConfigReader.SessionScopedSources</c>) excluded as <c>PgTargetFactCollector.PgTargetConfigSnapshotSql</c>
/// does: a client sets <c>TimeZone</c> for its own session (<c>PGTZ</c>), so that describes the collector's connection. Then no
/// row and buckets key on UTC, with no older snapshot substituted. The same with no snapshot at all.</para>
/// <para>It does not stamp the zone on anomaly facts, and never reads <c>server_properties</c> for a PostgreSQL target.</para>
/// </summary>
public sealed partial class PgTargetBaselineProvider
{
    /// <summary>
    /// The target's <c>TimeZone</c> setting from the latest <c>pg_server_config</c> snapshot at or before <c>$2</c>, session-scoped sources excluded.
    /// Spelled inline so the parse-analysis pin over the shipped reads can check it as SQL. <c>$1</c> server_id, <c>$2</c> window end (naive UTC),
    /// <c>$3</c> the lower bound <see cref="PgTargetFactCollector.ConfigSnapshotLowerBounds"/> hands the config reads (#3928). One row at most
    /// (the <c>LIMIT</c> says so to the planner), through <c>idx_pg_server_config_time</c>.
    /// </summary>
    internal const string PgTargetClockSql = @"
SELECT c.setting
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.name = 'TimeZone'
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
/* V138 (#3691): the SERVER's TimeZone, never a per-database or per-role override of it. pg_server_config
   now also holds pg_db_role_setting's rows, and TimeZone is squarely overridable there
   (ALTER DATABASE ... SET TimeZone is a common per-tenant habit) - so without this predicate the LIMIT 1
   could return one database's zone and re-clock EVERY local-time bucket for the whole server, which is the
   worst failure this read can have: every daily/hourly bucket key silently shifts and nothing reports an
   error. The inner MAX(collection_time) is per SERVER, not per name, so it needs no predicate; only the
   outer row select does. */
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.setting IS NOT NULL
LIMIT 1";

    /// <summary>
    /// The clock seam (<see cref="PgBaselineProvider.ReadServerClockAsync"/>) for a PostgreSQL target: the <c>TimeZone</c> name as the zone id, no fixed
    /// offset, and (null, null), meaning UTC keying, when the snapshot that applied has no server-scoped <c>TimeZone</c>.
    /// </summary>
    protected override async Task<(int? UtcOffsetMinutes, string? TimeZoneId)> ReadServerClockAsync(
        NpgsqlConnection connection, int serverId, DateTime windowEndUtc, CancellationToken cancellationToken)
    {
        /* #3928: the day first, and every retained snapshot only when that found nothing. */
        foreach (var lowerBound in PgTargetFactCollector.ConfigSnapshotLowerBounds(windowEndUtc))
        {
            using var cmd = new NpgsqlCommand(PgTargetClockSql, connection) { CommandTimeout = DarlingAnalysisService.AnalysisCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(serverId);
            cmd.Parameters.AddWithValue(windowEndUtc);
            cmd.Parameters.AddWithValue(lowerBound);
            if (await cmd.ExecuteScalarAsync(cancellationToken) is string setting)
            {
                return string.IsNullOrWhiteSpace(setting) ? (null, null) : (null, setting.Trim());
            }
        }

        return (null, null);
    }
}
