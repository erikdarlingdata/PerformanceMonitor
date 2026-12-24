/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// A store from before schema v62 gains the columns v62, v63, v64 and v66 added. The CREATE TABLE statements only skip a table
/// that exists, so an upgraded store gets a column from its migration step or not at all, and the collector's append then fails.
/// </summary>
public sealed class ColumnRungUpgradeTests : IDisposable
{
    private static readonly (string Table, string Column)[] Added =
    [
        ("perfmon_stats", "cntr_type"),
        ("cpu_utilization_stats", "sample_time_utc"),
        ("server_properties", "time_zone_id"),
        ("query_store_health", "query_capture_mode"),
        ("query_store_health", "wait_stats_capture_mode"),
        ("query_store_stats", "interval_end_time_utc"),
    ];

    private readonly string _dir = Directory.CreateTempSubdirectory("pmlite-rungs-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task AnUpgradeFromBeforeTheRungs_AddsEveryColumn()
    {
        var path = Path.Combine(_dir, "lite.duckdb");
        using (var fresh = new DuckDbInitializer(path))
        {
            await fresh.InitializeAsync();
        }

        using (var connection = new DuckDBConnection($"Data Source={path}"))
        {
            await connection.OpenAsync();
            foreach (var (table, column) in Added)
            {
                /* DuckDB refuses DROP COLUMN while a view or an index depends on the table. */
                foreach (var view in await NamesAsync(connection, $"SELECT view_name FROM duckdb_views() WHERE NOT internal AND sql ILIKE '%{table}%'"))
                {
                    await ExecAsync(connection, $"DROP VIEW IF EXISTS {view}");
                }
                foreach (var index in await NamesAsync(connection, $"SELECT index_name FROM duckdb_indexes() WHERE table_name = '{table}'"))
                {
                    await ExecAsync(connection, $"DROP INDEX IF EXISTS {index}");
                }
                await ExecAsync(connection, $"ALTER TABLE {table} DROP COLUMN {column}");
            }
            await ExecAsync(connection, "DELETE FROM schema_version");
            await ExecAsync(connection, "INSERT INTO schema_version (version) VALUES (61)");
        }

        using (var upgraded = new DuckDbInitializer(path))
        {
            await upgraded.InitializeAsync();
        }

        using var check = new DuckDBConnection($"Data Source={path}");
        await check.OpenAsync();
        foreach (var (table, column) in Added)
        {
            var found = await NamesAsync(check, $"SELECT column_name FROM information_schema.columns WHERE table_name = '{table}' AND column_name = '{column}'");
            Assert.True(found.Count == 1, $"{table}.{column} is missing after the upgrade");
        }
    }

    private static async Task ExecAsync(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<List<string>> NamesAsync(DuckDBConnection connection, string sql)
    {
        var names = new List<string>();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            names.Add(reader.GetString(0));
        }
        return names;
    }
}
