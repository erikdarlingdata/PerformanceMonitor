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
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The #1074 Gemini-schema guard shared by the slice-3 tool tests: walks an advertised tools/list input
/// schema and flags any union <c>type</c> array or <c>default</c> keyword the Gemini/Antigravity transform
/// must have stripped, plus reads the required-param set. Identical to the walker slices 1+2 inline per
/// test file, lifted here so the four new test files share one copy.
/// </summary>
internal static class DarlingMcpSchemaAssert
{
    public static List<string> Violations(string toolName, JsonElement schema)
    {
        var violations = new List<string>();
        Walk(schema, toolName);
        return violations;

        void Walk(JsonElement element, string path)
        {
            switch (element.ValueKind)
            {
                case JsonValueKind.Object:
                    foreach (var property in element.EnumerateObject())
                    {
                        if (property.NameEquals("type") && property.Value.ValueKind == JsonValueKind.Array)
                            violations.Add($"{path}: union type {property.Value.GetRawText()}");
                        if (property.NameEquals("default"))
                            violations.Add($"{path}: default = {property.Value.GetRawText()}");
                        Walk(property.Value, $"{path}.{property.Name}");
                    }
                    break;
                case JsonValueKind.Array:
                    var i = 0;
                    foreach (var item in element.EnumerateArray())
                        Walk(item, $"{path}[{i++}]");
                    break;
            }
        }
    }

    public static string[] RequiredOf(JsonElement schema) =>
        schema.TryGetProperty("required", out var req) && req.ValueKind == JsonValueKind.Array
            ? req.EnumerateArray().Select(e => e.GetString()!).ToArray()
            : Array.Empty<string>();
}

/// <summary>
/// Shared plant / assert utilities for the gated (DARLING_TEST_PG) slice-3 live round-trips — the sentinel
/// server upsert, a positional-parameter INSERT runner, naive-UTC helpers, and the envelope/status asserts,
/// modeled on the slice-2 <c>DarlingMcpDataToolsLivePostgresTests</c> helpers.
/// </summary>
internal static class DarlingMcpTestData
{
    public static async Task RegisterServerAsync(NpgsqlConnection connection, int serverId, string serverName, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $3, TRUE, 15, $4, $4)
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE, sql_major_version = 15;", connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(Naive(DateTime.UtcNow));
        await command.ExecuteNonQueryAsync(ct);
    }

    public static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object?[] values)
    {
        using var command = new NpgsqlCommand(sql, connection);
        foreach (var v in values)
            command.Parameters.AddWithValue(v ?? DBNull.Value);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Dates the server before any range a test asks about, and logs one fresh run of another collector, so that it is not offline.</summary>
    public static async Task AddedLongAgoAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        await ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", serverId, Naive(new DateTime(2020, 1, 1)));
        await ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $2, server_id, server_name, 'server_config', $3, 10, 'SUCCESS', 1 FROM servers WHERE server_id = $1",
            serverId, CollectionIdGenerator.Next(), Naive(DateTime.UtcNow));
    }

    /// <summary>
    /// Moves the rows of a collector table (optionally only those matching <paramref name="where"/>) back in time by <paramref name="minutes"/>.
    /// </summary>
    public static Task AgeRowsAsync(NpgsqlConnection connection, CancellationToken ct, string table, int minutes, string where = "true") =>
        MoveRowsAsync(connection, ct, table, $"collection_time = collection_time - make_interval(mins => {minutes.ToString(CultureInfo.InvariantCulture)})", where);

    /// <summary>
    /// Applies <paramref name="set"/> to the rows matching <paramref name="where"/> (both SQL fragments of test constants), a new collection_time included.
    /// An UPDATE cannot move a hypertable row to another chunk (23514, #12356), so the rows leave by DELETE and return by INSERT.
    /// </summary>
    public static async Task MoveRowsAsync(NpgsqlConnection connection, CancellationToken ct, string table, string set, string where)
    {
        await ExecAsync(connection, ct, $"CREATE TEMP TABLE aged_rows AS SELECT * FROM {table} WHERE {where}");
        await ExecAsync(connection, ct, $"DELETE FROM {table} WHERE {where}");
        await ExecAsync(connection, ct, $"UPDATE aged_rows SET {set}");
        await ExecAsync(connection, ct, $"INSERT INTO {table} SELECT * FROM aged_rows");
        await ExecAsync(connection, ct, "DROP TABLE aged_rows");
    }

    /// <summary>The time as a SQL literal, for the fragments of <see cref="MoveRowsAsync"/>.</summary>
    public static string Literal(DateTime value) => $"TIMESTAMP '{value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture)}'";

    public static DateTime Naive(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    public static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    public static void AssertEnvelope(string json, string serverName, string expectedKey)
    {
        Assert.False(McpHelpers.IsErrorEnvelope(json), $"tool returned an error: {json}");
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(serverName, doc.RootElement.GetProperty("server").GetString());
        Assert.True(json.Contains(expectedKey, StringComparison.Ordinal), $"expected '{expectedKey}' in: {json}");
    }

    public static string StatusOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.GetProperty("status").GetString()!;
    }
}
