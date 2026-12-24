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
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V401 (#12770): <c>collect.capacity_forecast</c>, the daily pass's stored result, one row per server and resource, replaced on each pass.
/// A plain table: it never grows past the servers times five, so it needs no retention.
/// </summary>
public static class PgCapacityForecastStore
{
    /// <summary>The store schema version that has this table.</summary>
    public const int Version = 401;

    /// <summary>A row older than this is read as absent.</summary>
    public const int FreshDays = 3;

    /// <summary>The rung's script.</summary>
    public const string MigrationSql = """
/* V401 (#12770): the daily capacity forecast, one row per server and resource. */
CREATE TABLE IF NOT EXISTS collect.capacity_forecast
(
    server_id integer NOT NULL,
    resource text NOT NULL,
    name text,
    reason text NOT NULL,
    sentence text NOT NULL,
    date_utc date,
    days_left double precision,
    used double precision,
    limit_value double precision,
    growth_per_day double precision,
    computed_at timestamp NOT NULL,
    PRIMARY KEY (server_id, resource)
);
""";

    /// <summary>One stored row. <c>Resource</c> is disk, transaction_ids, multixacts, sequences or connections.</summary>
    public sealed record Row(
        int ServerId, string Resource, string? Name, string Reason, string Sentence, DateTime? DateUtc,
        double? DaysLeft, double? Used, double? Limit, double? GrowthPerDay, DateTime ComputedAtUtc);

    /// <summary>A server's soonest stored date, for its fleet card. <c>Days</c> counts from the day of the read, never below 0.</summary>
    public sealed record Soon(string Resource, string? Name, DateTime DateUtc, int Days);

    /// <summary>Each server's soonest row that has a date. A row with no date is not one, whatever its days left.</summary>
    public static IReadOnlyDictionary<int, Soon> SoonestByServer(IReadOnlyList<Row> rows, DateTime nowUtc)
    {
        var soonest = new Dictionary<int, Soon>();
        foreach (var row in rows)
        {
            if (row.DateUtc is { } date && (!soonest.TryGetValue(row.ServerId, out var held) || date < held.DateUtc))
            {
                soonest[row.ServerId] = new Soon(row.Resource, row.Name, date, Math.Max(0, (date.Date - nowUtc.Date).Days));
            }
        }

        return soonest;
    }

    private const string Columns = "server_id, resource, name, reason, sentence, date_utc, days_left, used, limit_value, growth_per_day, computed_at";

    private const string ReadSql = "SELECT " + Columns + " FROM collect.capacity_forecast "
        + "WHERE ($1::integer IS NULL OR server_id = $1) AND computed_at >= $2 AND computed_at <= $3 ORDER BY server_id, date_utc NULLS LAST, resource";

    /// <summary>Replaces one server's rows in one transaction.</summary>
    public static async Task ReplaceAsync(NpgsqlDataSource postgres, int serverId, IReadOnlyList<Row> rows, CancellationToken cancellationToken)
    {
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var delete = new NpgsqlCommand("DELETE FROM collect.capacity_forecast WHERE server_id = $1", connection, transaction) { CommandTimeout = 30 })
        {
            delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }

        foreach (var row in rows)
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO collect.capacity_forecast (" + Columns + ") VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                connection, transaction) { CommandTimeout = 30 };
            insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            Add(insert, NpgsqlDbType.Text, row.Resource);
            Add(insert, NpgsqlDbType.Text, row.Name);
            Add(insert, NpgsqlDbType.Text, row.Reason);
            Add(insert, NpgsqlDbType.Text, row.Sentence);
            Add(insert, NpgsqlDbType.Date, row.DateUtc is { } d ? DateOnly.FromDateTime(d) : null);
            Add(insert, NpgsqlDbType.Double, row.DaysLeft);
            Add(insert, NpgsqlDbType.Double, row.Used);
            Add(insert, NpgsqlDbType.Double, row.Limit);
            Add(insert, NpgsqlDbType.Double, row.GrowthPerDay);
            Add(insert, NpgsqlDbType.Timestamp, DateTime.SpecifyKind(row.ComputedAtUtc, DateTimeKind.Unspecified));
            await insert.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
    }

    /// <summary>Drops the rows of a server that was removed or disabled, the way the hourly builders drop theirs.</summary>
    public static async Task PruneAsync(NpgsqlDataSource postgres, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(
            "DELETE FROM collect.capacity_forecast WHERE server_id NOT IN (SELECT server_id FROM collect.servers WHERE is_enabled)");
        command.CommandTimeout = 30;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>One server's rows computed in the <see cref="FreshDays"/> days up to <paramref name="asOfUtc"/>, soonest date first.</summary>
    public static Task<IReadOnlyList<Row>> ReadAsync(NpgsqlDataSource postgres, int serverId, DateTime asOfUtc, CancellationToken cancellationToken = default) =>
        QueryAsync(postgres, serverId, asOfUtc.AddDays(-FreshDays), asOfUtc, cancellationToken);

    /// <summary>Every server's rows computed in the <see cref="FreshDays"/> days up to <paramref name="asOfUtc"/>.</summary>
    public static Task<IReadOnlyList<Row>> ReadFleetAsync(NpgsqlDataSource postgres, DateTime asOfUtc, CancellationToken cancellationToken = default) =>
        QueryAsync(postgres, null, asOfUtc.AddDays(-FreshDays), asOfUtc, cancellationToken);

    private static async Task<IReadOnlyList<Row>> QueryAsync(NpgsqlDataSource postgres, int? serverId, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(ReadSql);
        command.CommandTimeout = 30;
        Add(command, NpgsqlDbType.Integer, serverId);
        Add(command, NpgsqlDbType.Timestamp, DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified));
        Add(command, NpgsqlDbType.Timestamp, DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified));
        var rows = new List<Row>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2), reader.GetString(3), reader.GetString(4),
                reader.IsDBNull(5) ? null : DateTime.SpecifyKind(reader.GetFieldValue<DateOnly>(5).ToDateTime(TimeOnly.MinValue), DateTimeKind.Utc),
                Number(reader, 6), Number(reader, 7), Number(reader, 8), Number(reader, 9),
                DateTime.SpecifyKind(reader.GetDateTime(10), DateTimeKind.Utc)));
        }

        return rows;
    }

    private static double? Number(NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetDouble(ordinal);

    private static void Add(NpgsqlCommand command, NpgsqlDbType type, object? value) =>
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });
}
