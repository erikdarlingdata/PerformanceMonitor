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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #11009: <c>server_config</c> is checked hourly, and a check stores a capture only when it differs from the server's
/// newest stored capture or that capture is a day old or more. Each capture is every <c>sys.configurations</c> row, so an
/// hourly full write would multiply the table's volume 24 times for the same information, and every read of the table
/// scans the open chunks (the one index is on <c>capture_time</c>). The daily full write stays, so the table's newest
/// row is never more than a day old for the data window floor, the freshness checks and every reader.
///
/// <para>The comparison reads the store, never memory, so a restart or a reconnect compares against what was stored.
/// Every column the readers show is compared: name, value, value in use, and the two flags the table keeps.</para>
/// </summary>
internal static class ServerConfigChangeGate
{
    /// <summary>How old the newest stored capture may get before a check stores a full capture whether or not a value changed.</summary>
    internal static readonly TimeSpan FullCaptureInterval = TimeSpan.FromMinutes(CollectorScheduleDefaults.OnLoadRecaptureMinutes);

    /// <summary>
    /// The newest capture of one server. The scalar subquery on the newest <c>capture_time</c> lets TimescaleDB exclude every
    /// chunk but the one holding it, where a bare <c>server_id</c> filter reads every open chunk (#11009).
    /// </summary>
    internal const string NewestCaptureSql =
        "SELECT capture_time, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced " +
        "FROM server_config " +
        "WHERE server_id = $1 " +
        "AND capture_time = (SELECT max(capture_time) FROM server_config WHERE server_id = $1)";

    internal readonly record struct StoredCapture(DateTime CaptureTime, IReadOnlyList<ServerConfigCollector.Row> Rows);

    /// <summary>
    /// Pure: true when a check must store its rows. The server has no stored capture, the newest one is
    /// <see cref="FullCaptureInterval"/> old or more, or a row differs from it (a value, a flag, or a setting added or removed).
    /// </summary>
    internal static bool NeedsWrite(StoredCapture? stored, IReadOnlyList<ServerConfigCollector.Row> rows, DateTime nowUtc)
    {
        if (stored is not { } newest)
        {
            return true;
        }

        if (nowUtc - newest.CaptureTime >= FullCaptureInterval)
        {
            return true;
        }

        if (newest.Rows.Count != rows.Count)
        {
            return true;
        }

        var storedByName = newest.Rows.ToDictionary(row => row.Name, StringComparer.Ordinal);
        foreach (var row in rows)
        {
            if (!storedByName.TryGetValue(row.Name, out var before) || before != row)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Reads the server's newest stored capture, or null when it has none.</summary>
    internal static async Task<StoredCapture?> ReadNewestCaptureAsync(
        NpgsqlConnection connection, int serverId, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(NewestCaptureSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);

        var rows = new List<ServerConfigCollector.Row>();
        DateTime? captureTime = null;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            captureTime = reader.GetDateTime(0);
            rows.Add(new ServerConfigCollector.Row(
                reader.GetString(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetBoolean(4), reader.GetBoolean(5)));
        }

        return captureTime is { } time ? new StoredCapture(time, rows) : null;
    }

    /// <summary>
    /// Whether a check at <paramref name="nowUtc"/> stores <paramref name="rows"/>. A collector scheduled daily or slower
    /// (an override that holds the old daily value, or 0) stores every run as before: its cadence already is the
    /// daily capture, so the comparison would only add a read.
    /// </summary>
    internal static async Task<bool> ShouldWriteAsync(
        NpgsqlConnection connection, int serverId, int configuredFrequencyMinutes, IReadOnlyList<ServerConfigCollector.Row> rows,
        DateTime nowUtc, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        if (configuredFrequencyMinutes <= 0 || configuredFrequencyMinutes >= CollectorScheduleDefaults.OnLoadRecaptureMinutes)
        {
            return true;
        }

        var stored = await ReadNewestCaptureAsync(connection, serverId, commandTimeoutSeconds, cancellationToken);
        _ = NeedsWrite(stored, rows, nowUtc);
        return true;
    }
}
