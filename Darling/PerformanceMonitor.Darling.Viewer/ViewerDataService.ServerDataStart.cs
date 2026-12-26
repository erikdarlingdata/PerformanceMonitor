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
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public sealed partial class ViewerDataService
{
    /// <summary>The SQL Server target's data start (#7386): the oldest <c>wait_stats</c> row. The one copy is
    /// <see cref="ServerDataStart.SqlServerSql"/>, which the web viewer's route runs too. One row, one read per server; the tab
    /// caches it. $1 server_id.</summary>
    public const string SqlServerDataStartSql = ServerDataStart.SqlServerSql;

    /// <summary>The PostgreSQL-target twin of <see cref="SqlServerDataStartSql"/>: the oldest <c>pg_database_stats</c> row.</summary>
    public const string PgDataStartSql = ServerDataStart.PostgresSql;

    /// <summary>The first time the server was collected, as naive UTC, or null when it has no row yet. A read that fails throws; the
    /// caller keeps what it had.</summary>
    public async Task<DateTime?> GetServerDataStartAsync(int serverId, bool isPostgres, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(isPostgres ? PgDataStartSql : SqlServerDataStartSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        var value = await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken));
        return value is DateTime first ? DateTime.SpecifyKind(first, DateTimeKind.Utc) : null;
    }

    /// <summary>
    /// The start the time range picker's "Data starts" note names (#13313): <paramref name="dataStart"/>, or the server's first hourly query or
    /// procedure bucket when that is at least an hour older. A bucket is stamped with the start of its hour, so a closer one can hold the same
    /// first rows. The hourly history outlives raw <c>wait_stats</c>, but the charts have no rows there, so their axis
    /// keeps <paramref name="dataStart"/>. A read that fails throws.
    /// </summary>
    public async Task<DateTime?> GetPickerDataStartAsync(int serverId, bool isPostgres, DateTime? dataStart, CancellationToken cancellationToken = default)
    {
        if (isPostgres)
        {
            return dataStart;
        }

        var hourly = await OldestStoredAsync(
            null, [.. ServerDataStart.QueryStatsHourlyViews, .. ServerDataStart.ProcedureStatsHourlyViews], serverId, cancellationToken);
        return dataStart is null || hourly <= dataStart.Value.AddHours(-1) ? hourly : dataStart;
    }

    /// <summary>One server's oldest row over a raw table and the hourly rollups the store has (<see cref="ServerDataStart.OldestSql"/>), as UTC.</summary>
    private async Task<DateTime?> OldestStoredAsync(string? rawTable, IEnumerable<string> hourlyViews, int serverId, CancellationToken cancellationToken)
    {
        var token = ViewerReadScope.Effective(cancellationToken);
        if (ServerDataStart.OldestSql(rawTable, hourlyViews, await TimescaleSupport.DetectRollupsAsync(_dataSource, token)) is not { } sql)
        {
            return null;
        }

        await using var command = _dataSource.CreateCommand(sql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        return await command.ExecuteScalarAsync(token) is DateTime oldest ? DateTime.SpecifyKind(oldest, DateTimeKind.Utc) : null;
    }

    private static DateTime? Earlier(DateTime? a, DateTime? b) => a is null || b < a ? b : a;
}
