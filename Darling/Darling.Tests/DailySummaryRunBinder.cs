/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// Binds the parameters the Daily Summary statement takes after <c>$4</c> (#11247): <c>$5</c> (a typed NULL list unless the caller bound the
/// master-scope list), <c>$6</c> the hourly floor, <c>$7</c> the first stored day and <c>$8</c> the end of the stored run. The run is read on
/// the connection the command runs on, with no transaction, the way the product's executors read it.
/// </summary>
internal static class DailySummaryRunBinder
{
    /// <summary>The <c>PREPARE</c> type list of the Daily Summary statement: <c>$1</c> to <c>$8</c>.</summary>
    public const string PrepareTypes = "int, timestamp, timestamp, timestamp, text[], timestamp, timestamp, timestamp";

    /// <summary>The <c>EXECUTE</c> argument list for a statement prepared with <see cref="PrepareTypes"/>: the server, the window, the event
    /// window floor, a NULL list, then the hourly floor and the stored run read on <paramref name="connection"/>.</summary>
    public static async Task<string> ExecuteArgsAsync(NpgsqlConnection connection, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken = default)
    {
        var run = await CollectionLogDaily.ReadRunAsync(connection, null, serverId, start, end, DateTime.UtcNow, cancellationToken);
        return string.Create(CultureInfo.InvariantCulture,
            $"{serverId}, '{Ts(start)}', '{Ts(end)}', '{Ts(EventWindowFloor.For(start))}', NULL, '{Ts(run.HourlyFloor)}', '{Ts(run.Lo)}', '{Ts(run.Hi)}'");
    }

    /// <summary>A binder for harnesses that take the parameters as a callback (<c>StoreQueryDifferential</c>): <c>$1</c> to <c>$4</c> as the
    /// product binds them, then <c>$5</c> to <c>$8</c>. The stored run is read once here, so the callback binds the same values to every text it runs on.</summary>
    public static async Task<Action<NpgsqlCommand>> CommandBinderAsync(NpgsqlConnection connection, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken = default)
    {
        var run = await CollectionLogDaily.ReadRunAsync(connection, null, serverId, start, end, DateTime.UtcNow, cancellationToken);
        return command =>
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = EventWindowFloor.For(start) });
            CollectionLogDaily.BindRun(command.Parameters, run, false);
        };
    }

    /// <summary>The eight values for a harness that takes them as a plain list: <c>$5</c> is <paramref name="list"/> when the statement is the master-scoped
    /// one and an empty list (never read) otherwise, so the value still names its type.</summary>
    public static async Task<object?[]> ValuesAsync(NpgsqlConnection connection, int serverId, DateTime start, DateTime end, string[]? list = null, CancellationToken cancellationToken = default)
    {
        var run = await CollectionLogDaily.ReadRunAsync(connection, null, serverId, start, end, DateTime.UtcNow, cancellationToken);
        return new object?[]
        {
            serverId,
            DateTime.SpecifyKind(start, DateTimeKind.Unspecified),
            DateTime.SpecifyKind(end, DateTimeKind.Unspecified),
            DateTime.SpecifyKind(EventWindowFloor.For(start), DateTimeKind.Unspecified),
            list ?? Array.Empty<string>(),
            run.HourlyFloor,
            run.Lo,
            run.Hi,
        };
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    /// <summary>Reads the stored run of <paramref name="serverId"/> in <c>[start, end)</c> on <paramref name="connection"/> and appends <c>$5</c> (unless <paramref name="listBound"/>) and <c>$6</c> to <c>$8</c> to <paramref name="command"/>.</summary>
    public static async Task BindAsync(NpgsqlConnection connection, NpgsqlCommand command, int serverId, DateTime start, DateTime end, bool listBound = false, CancellationToken cancellationToken = default)
    {
        var run = await CollectionLogDaily.ReadRunAsync(connection, null, serverId, start, end, DateTime.UtcNow, cancellationToken);
        CollectionLogDaily.BindRun(command.Parameters, run, listBound);
    }
}
