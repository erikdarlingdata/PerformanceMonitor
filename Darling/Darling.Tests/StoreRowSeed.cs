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

namespace Darling.Tests;

/// <summary>Seeds one row of a store table from the columns a test cares about.</summary>
internal static class StoreRowSeed
{
    /// <summary>Inserts one row into <c>collect.{table}</c>. Every timestamp column takes <paramref name="when"/> and every other
    /// required column a zero or an empty text, unless <paramref name="values"/> names it.</summary>
    public static async Task InsertAsync(
        NpgsqlConnection connection, string table, int serverId, string serverName, DateTime when, CancellationToken ct,
        params (string Column, object? Value)[] values)
    {
        var given = values.ToDictionary(v => v.Column, v => v.Value, StringComparer.Ordinal);
        given["server_id"] = serverId;

        var columns = new List<string>();
        var parameters = new List<NpgsqlParameter>();
        await using (var read = new NpgsqlCommand(
            "SELECT column_name, data_type, is_nullable = 'NO' AND column_default IS NULL FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1 AND is_generated = 'NEVER' AND is_identity = 'NO'",
            connection))
        {
            read.Parameters.AddWithValue(table);
            await using var reader = await read.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var (name, type, required) = (reader.GetString(0), reader.GetString(1), reader.GetBoolean(2));
                object? value;
                if (given.Remove(name, out var explicitValue))
                {
                    value = explicitValue;
                }
                else if (type.StartsWith("timestamp", StringComparison.Ordinal))
                {
                    value = type.EndsWith("with time zone", StringComparison.Ordinal)
                        ? DateTime.SpecifyKind(when, DateTimeKind.Utc)
                        : DateTime.SpecifyKind(when, DateTimeKind.Unspecified);
                }
                else if (name == "server_name")
                {
                    value = serverName;
                }
                else if (required)
                {
                    value = type == "text" ? "" : type == "boolean" ? false : 0;
                }
                else
                {
                    continue;
                }

                columns.Add(name);
                parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
            }
        }

        if (given.Count > 0)
        {
            throw new ArgumentException($"collect.{table} has no column {string.Join(", ", given.Keys)}", nameof(values));
        }

        await using var insert = new NpgsqlCommand(
            $"INSERT INTO collect.{table} ({string.Join(", ", columns)}) VALUES ({string.Join(", ", columns.Select((_, i) => "$" + (i + 1)))})", connection);
        insert.Parameters.AddRange(parameters.ToArray());
        await insert.ExecuteNonQueryAsync(ct);
    }
}
