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
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The one place the MCP readers read a monitored server's clock (#4793). Several SQL Server columns hold server-local
/// time while other MCP timestamps are naive UTC, and one <c>utc_offset_minutes</c> is wrong across a DST change, so
/// readers return the raw local column and convert each row in C# through this <see cref="ServerClock"/>. SQL Server
/// 2022+ reports a time zone, which the clock follows across a change. Older servers keep a fixed offset.
/// <para>The clock is the newest <c>server_properties</c> row with an offset; <c>time_zone_id</c> (a Windows zone id)
/// and <c>utc_offset_minutes</c> come from that same row. <see cref="ServerClock.Resolve"/> picks the zone when reported
/// and resolvable here, else the fixed offset, else UTC. No offset collected yet reads as UTC.</para>
/// </summary>
internal static class DarlingServerClockReader
{
    /// <summary>The newest snapshot that has an offset, with its time zone id from the same row. $1 server_id.</summary>
    public const string ServerClockSql = """
        SELECT sp.utc_offset_minutes, sp.time_zone_id
        FROM server_properties AS sp
        WHERE sp.server_id = $1
        AND   sp.utc_offset_minutes IS NOT NULL
        ORDER BY sp.collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// The server's clock: its time zone where the newest snapshot carries a resolvable id, else that
    /// snapshot's fixed offset, else UTC (no offset collected yet).
    /// </summary>
    public static async Task<ServerClock> ReadAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default) =>
        await ReadOrNullAsync(postgres, serverId, cancellationToken) ?? ServerClock.Utc;

    /// <summary>
    /// The same clock, or null when the store has no snapshot with an offset for this server. A reader that only shows a time may treat that as UTC.
    /// A caller that writes a server-local time to the server (<c>kill_session</c>, #5632) must not guess, so it asks here.
    /// </summary>
    public static async Task<ServerClock?> ReadOrNullAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        return await ReadOrNullAsync(connection, serverId, McpCommandDeadlines.ReadSeconds, cancellationToken);
    }

    /// <summary>The same read on the caller's own connection and deadline.</summary>
    public static async Task<ServerClock?> ReadOrNullAsync(
        NpgsqlConnection connection, int serverId, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(ServerClockSql, connection) { CommandTimeout = timeoutSeconds };
        DarlingMcpReadParameters.AddInt(command, serverId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return ServerClock.Resolve(
            reader.IsDBNull(1) ? null : reader.GetString(1),
            reader.IsDBNull(0) ? null : reader.GetInt32(0));
    }

    /// <summary>
    /// A stored server-local time as naive UTC through <paramref name="clock"/>, or null when the column is NULL.
    /// The one conversion every reader shares.
    /// </summary>
    public static DateTime? ToUtc(ServerClock clock, System.Data.Common.DbDataReader reader, int ordinal) =>
        reader.IsDBNull(ordinal) ? null : clock.ToUtc(reader.GetDateTime(ordinal));
}
