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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Rungs that add columns to a table which already holds rows, run on a store that stops just below them.</summary>
/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres. */
public sealed class OlderStoreRungsLiveTests
{
    /// <summary>V108, V109 and V110 each add exactly these columns. A stored residual (other) or chunk count is not one of them.</summary>
    private static readonly (int Version, string[] Columns)[] CollectionLogRungs =
    [
        (108, ["sql_open_ms integer", "sql_drain_ms integer", "watermark_ms integer"]),
        (109, ["drain_rows_read bigint", "drain_bytes_read bigint", "drain_last_read_ms integer", "target_session_id integer", "sweep_peer_max_ms integer"]),
        (110, ["plan_fetch_probe_ms integer", "plan_fetch_target_ms integer", "plan_fetch_write_ms integer", "plan_fetch_ids_attempted integer", "plan_fetch_probe_ids integer",
            "text_fetch_probe_ms integer", "text_fetch_target_ms integer", "text_fetch_write_ms integer", "text_fetch_ids_attempted integer", "text_fetch_probe_ids integer"]),
    ];

    [Fact]
    public async Task TheCollectionLogRungs_AddTheirColumnsToTheView_AndARowWithoutThemReadsNull()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await EmptyStoreAsync(ct);
        await using var connection = await BelowAsync(scratch, 108, ct);
        Task LogAsync(int id) => ExecAsync(connection, $"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ({id}, 1, 'rungs', 'wait_stats', '2026-09-01', 5, 'SUCCESS', 3)", ct);
        await LogAsync(1);

        foreach (var (version, columns) in CollectionLogRungs)
        {
            var before = await ViewColumnsAsync(connection, ct);
            await ClimbAndRepeatAsync(connection, version, ct);
            var added = (await ViewColumnsAsync(connection, ct)).Except(before).ToList();
            Assert.Equal(columns, added);

            /* A column default would leave the older row null and give this one a measurement nobody took. */
            await LogAsync(version);

            foreach (var name in columns.Select(c => c.Split(' ')[0]))
            {
                Assert.True(await ScalarAsync(connection, $"SELECT count({name}) = 0 AND count(*) = 2 FROM collect.v_collection_log WHERE log_id IN (1, {version})", ct) is true,
                    $"a row logged without {name}, before or after V{version}, claims a measured one");
            }
        }
    }

    [Fact]
    public async Task TheComposeTimeoutRung_GivesAStoredServiceRow15Seconds_AndASecondRunKeepsAChangedValue()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await EmptyStoreAsync(ct);
        await using var connection = await BelowAsync(scratch, 78, ct);
        await ExecAsync(connection, "INSERT INTO config.config_service (id) VALUES (1) ON CONFLICT (id) DO NOTHING", ct);

        await ClimbAndRepeatAsync(connection, 78, ct);
        Assert.Equal(15, await ScalarAsync(connection, "SELECT compose_statement_timeout_seconds FROM config.config_service", ct));

        await ExecAsync(connection, "UPDATE config.config_service SET compose_statement_timeout_seconds = 45", ct);
        await ExecAsync(connection, RungSql(78), ct);
        Assert.Equal(45, await ScalarAsync(connection, "SELECT compose_statement_timeout_seconds FROM config.config_service", ct));
    }

    private static string RungSql(int version) => PgMigrations.Scripts.Single(s => s.Version == version).Sql;

    private static async Task<ScratchPostgres> EmptyStoreAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live column rung tests.");
        return await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
    }

    private static async Task<NpgsqlConnection> BelowAsync(ScratchPostgres scratch, int version, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.ApplyLadderForTestsAsync(connection, null, [.. PgMigrations.Scripts.Where(s => s.Version < version)], 60, ct);
        return connection;
    }

    private static async Task ClimbAndRepeatAsync(NpgsqlConnection connection, int version, CancellationToken ct)
    {
        Assert.Equal(1, await PgMigrations.ApplyLadderForTestsAsync(connection, null, [.. PgMigrations.Scripts.Where(s => s.Version <= version)], 60, ct));
        await ExecAsync(connection, RungSql(version), ct);
    }

    private static async Task<List<string>> ViewColumnsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var columns = new List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT column_name || ' ' || data_type FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'v_collection_log' ORDER BY ordinal_position", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            columns.Add(reader.GetString(0));
        }

        return columns;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
