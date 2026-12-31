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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public sealed partial class ViewerDataService
{
    /// <summary>
    /// #4530/#4597: the server's edition, MAXDOP, cost threshold and max memory for plan analysis, plus the database's name and
    /// compat level when <paramref name="databaseName"/> is known. The viewer has no live connection at plan-view time, so this reads
    /// the collected copy. A missing row or a read failure returns null, like <see cref="DarlingServerMetadataReader.ReadAsync"/>.
    /// </summary>
    public Task<PerformanceMonitor.PlanAnalysis.ServerMetadata?> GetPlanAnalysisServerMetadataAsync(
        int serverId, string? databaseName = null, CancellationToken cancellationToken = default) =>
        DarlingServerMetadataReader.ReadAsync(_dataSource, serverId, databaseName, cancellationToken);

    /// <summary>All registered servers, ordered as the server list displays them.</summary>
    public async Task<List<DarlingServer>> GetServersAsync(CancellationToken cancellationToken = default)
    {
        var servers = new List<DarlingServer>();

        await using var command = _dataSource.CreateCommand(ServersSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            var serverName = reader.GetString(1);
            servers.Add(new DarlingServer(
                reader.GetInt32(0),
                serverName,
                reader.IsDBNull(2) ? serverName : reader.GetString(2),
                !reader.IsDBNull(3) && reader.GetBoolean(3),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                reader.IsDBNull(5) ? 0m : Convert.ToDecimal(reader.GetValue(5)),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(7),
                reader.IsDBNull(8) ? null : reader.GetInt32(8),
                reader.IsDBNull(9) ? null : reader.GetDateTime(9)));
        }

        await reader.CloseAsync(); // #13139: the next read takes its own connection

        DarlingServer.NameApart(servers);
        await AttachSameMachineAsync(servers, cancellationToken);
        await AttachAwsRdsAsync(servers, cancellationToken);
        await AttachCloudSqlAsync(servers, cancellationToken);
        await AttachAzureResourceIdAsync(servers, cancellationToken);
        await AttachMasterFiguresAsync(servers, cancellationToken);
        await AttachGoogleResourceNameAsync(servers, cancellationToken);
        return servers;
    }

    /// <summary>
    /// The active server's UTC offset in minutes from its newest <c>server_properties</c> row (UTC + offset = server local, see
    /// <see cref="ViewerTimeHelper"/>). Null until the column is collected, and the caller keeps the viewer's machine-local offset.
    /// </summary>
    public const string ServerUtcOffsetSql = @"
SELECT utc_offset_minutes
FROM server_properties
WHERE server_id = $1
AND   utc_offset_minutes IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    public async Task<int?> GetServerUtcOffsetMinutesAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(ServerUtcOffsetSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var result = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return result is null or DBNull
            ? null
            : Convert.ToInt32(result, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>
    /// <see cref="ServerUtcOffsetSql"/> plus <c>time_zone_id</c> (V134, a Windows zone id on SQL Server 2022 and later, NULL before),
    /// both from the same row. The zone follows a daylight-saving change, and the offset is the fallback when the id is NULL
    /// or does not resolve on the viewer's machine (#4766).
    /// </summary>
    public const string ServerClockSql = @"
SELECT utc_offset_minutes, time_zone_id
FROM server_properties
WHERE server_id = $1
AND   utc_offset_minutes IS NOT NULL
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// The active server's clock (#4766): its time zone where the newest snapshot has a resolvable id, else the fixed offset.
    /// Null when no offset has been collected. A store below V134 has no <c>time_zone_id</c> (42703) and falls back to the offset-only read.
    /// </summary>
    public async Task<ServerClock?> GetServerClockAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = _dataSource.CreateCommand(ServerClockSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            return ServerClock.Resolve(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(0) ? null : reader.GetInt32(0));
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedColumn)
        {
            var offset = await GetServerUtcOffsetMinutesAsync(serverId, cancellationToken);
            return offset.HasValue ? ServerClock.FixedOffset(offset.Value) : null;
        }
    }

    /// <summary>
    /// Binds the per-server window parameters of the settable-window tab reads: $1 server_id, $2 window start, $3 window end.
    /// Both bounds are sent Kind=Unspecified because the store's columns are naive UTC (see the class remarks).
    /// </summary>
    internal static void AddWindowParameters(NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter<DateTime>
        {
            TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified),
        });
    }
}
