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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The blocking chains of a lock wait's drill-down (#13459), one read for the Viewer and the MCP server.</summary>
internal static class BlockingChainReader
{
    /// <summary><see cref="WaitDrillDownHelper.BlockingChainSql"/> with the waiters' filters: $5 databases (NULL = all), $6 include the monitor.</summary>
    internal static readonly string Sql = WaitDrillDownHelper.BlockingChainSql($"""
        {DatabaseFilter.All.Clause("w.database_name", 5)}
                /*TAG:hash:w.query_hash*/
                AND ($6::boolean OR {MonitorApplicationNames.StoreNotMonitorProgramPredicate("w.program_name")})
        """, SnapshotSessionScope.Of);

    internal static async Task<WaitDrillDownHelper.BlockingChainRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string waitType, DatabaseFilter databases,
        QueryTagFilter? tags, bool includeMonitor, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(QueryTagReadJoin.Apply(Sql, serverId, tags));
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = waitType });
        command.Parameters.Add(databases.Parameter());
        command.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = includeMonitor });

        var rows = new List<WaitDrillDownHelper.SnapshotInfo>();
        long snapshotCount = 0, waiterCount = 0;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new WaitDrillDownHelper.SnapshotInfo
            {
                CollectionTime = reader.GetDateTime(0),
                SessionId = reader.IsDBNull(1) ? 0 : reader.GetInt32(1),
                BlockingSessionId = reader.GetInt32(3),
                RowKey = reader.GetInt64(4),
                IsWaiter = reader.GetBoolean(5),
                SessionScope = reader.GetString(8),
            });
            snapshotCount = reader.GetInt64(6);
            waiterCount = reader.GetInt64(7);
        }

        return new WaitDrillDownHelper.BlockingChainRead(rows, snapshotCount, waiterCount);
    }
}
