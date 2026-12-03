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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Lite.Tests.Helpers;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10354: pins <see cref="DatabaseStateCollector"/>'s <c>log_reuse_wait_desc</c> contract — query
/// text, Azure SQL DB gate, positional payload column, read/write round-trip, and DuckDB v91 -> v92
/// upgrade behavior (NULL on pre-v92 rows, populated on post-v92 rows).
/// </summary>
public sealed class DatabaseStateCollectorDefinitionTests
{
    private static readonly RecordingCollectorDeltaCalculator s_deltas = new();

    [Fact]
    public void BuildQuery_SelectsLogReuseWaitDesc_WithRecompile_AndNoExtraDmvScan()
    {
        var sql = DatabaseStateCollector.Instance.BuildQuery(CollectorTestContext.Make(s_deltas)).Text;

        Assert.Contains("log_reuse_wait_desc = d.log_reuse_wait_desc", sql, StringComparison.Ordinal);
        Assert.Contains("FROM sys.databases AS d", sql, StringComparison.Ordinal);
        Assert.Contains("OPTION(RECOMPILE)", sql, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false, false, true)]  // Box SQL Server
    [InlineData(false, true, true)]   // Azure SQL Managed Instance
    [InlineData(true, false, false)]  // Azure SQL Database (gated off)
    public void AppliesTo_KeepsAzureSqlDbGateIntact(bool isAzureSqlDb, bool isAzureManagedInstance, bool expected)
    {
        var target = new CollectorTargetInfo
        {
            IsAzureSqlDb = isAzureSqlDb,
            IsAzureManagedInstance = isAzureManagedInstance,
        };
        Assert.Equal(expected, DatabaseStateCollector.Instance.AppliesTo(target));
    }

    [Fact]
    public void PayloadColumns_DeclaresLogReuseWaitDescLast_AsVarchar()
    {
        var columns = DatabaseStateCollector.Instance.PayloadColumns;
        Assert.Equal(5, columns.Count);
        Assert.Equal(
            new[] { "database_name", "database_id", "state_desc", "is_in_standby", "log_reuse_wait_desc" },
            columns.Select(c => c.Name));
        Assert.Equal(CollectorColumnType.Varchar, columns[^1].Type);
    }

    [Fact]
    public async Task ReadAndWritePayload_PreservesNonNullAndNullLogReuseWaitDesc()
    {
        var context = CollectorTestContext.Make(s_deltas);
        using var reader = new FakeCollectorDataReader(
            new object[] { "Sales", 5, "ONLINE", false, "LOG_BACKUP" },
            new object[] { "Archive", 6, "OFFLINE", false, DBNull.Value });

        var rows = await DatabaseStateCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        Assert.Equal(2, rows.Count);

        var firstWriter = new RecordingCollectorRowWriter();
        DatabaseStateCollector.Instance.WritePayload(rows[0], firstWriter, context);
        Assert.Equal(new object?[] { "Sales", 5, "ONLINE", false, "LOG_BACKUP" }, firstWriter.Values);

        var secondWriter = new RecordingCollectorRowWriter();
        DatabaseStateCollector.Instance.WritePayload(rows[1], secondWriter, context);
        Assert.Equal(new object?[] { "Archive", 6, "OFFLINE", false, null }, secondWriter.Values);
    }

    [Fact]
    public async Task DuckDbMigration_V91ToV92_AddsLogReuseWaitDesc_ReadsNullForOldRowsAndValueForNewRows()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), "pm_v92_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(tempDir);
        var dbPath = Path.Combine(tempDir, "monitor.duckdb");
        try
        {
            /* Initialize a fresh database, then simulate a v91 store: drop log_reuse_wait_desc from
               database_states, insert a pre-v92 row, restore the index and v_database_states view,
               and rewind schema_version to 91. */
            using (var initial = new DuckDbInitializer(dbPath))
            {
                await initial.InitializeAsync();
            }

            using (var conn = new DuckDBConnection($"Data Source={dbPath}"))
            {
                await conn.OpenAsync();
                /* DuckDB refuses DROP COLUMN on a table that has a view or index depending on it. */
                foreach (var view in await ListStringsAsync(conn, "SELECT view_name FROM duckdb_views() WHERE NOT internal AND sql ILIKE '%database_states%'"))
                {
                    await ExecAsync(conn, $"DROP VIEW IF EXISTS {view}");
                }
                foreach (var index in await ListStringsAsync(conn, "SELECT index_name FROM duckdb_indexes() WHERE table_name = 'database_states'"))
                {
                    await ExecAsync(conn, $"DROP INDEX IF EXISTS {index}");
                }
                await ExecAsync(conn, "ALTER TABLE database_states DROP COLUMN log_reuse_wait_desc");
                await ExecAsync(conn, "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES (1, TIMESTAMP '2026-12-01 10:00:00', 42, 'S1', 'OldDb', 5, 'ONLINE', false)");
                foreach (var statement in Schema.GetAllIndexStatements().Where(s => s.Contains("database_states", StringComparison.OrdinalIgnoreCase)))
                {
                    await ExecAsync(conn, statement);
                }
                await ExecAsync(conn, "CREATE OR REPLACE VIEW v_database_states AS SELECT * FROM database_states");
                await ExecAsync(conn, "UPDATE schema_version SET version = 91");
            }

            /* Re-initializing upgrades v91 -> v92 with v_database_states and its index already standing,
               and adds log_reuse_wait_desc cleanly without hitting a DuckDB Dependency Error. */
            using var upgraded = new DuckDbInitializer(dbPath);
            await upgraded.InitializeAsync();

            var dataService = new LocalDataService(upgraded);
            var beforeNewRow = await dataService.GetDatabaseStateExpectationsAsync(42);
            var oldRow = Assert.Single(beforeNewRow);
            Assert.Equal("OldDb", oldRow.DatabaseName);
            Assert.Null(oldRow.LogReuseWaitDesc);

            /* A newer snapshot written after the upgrade carries log_reuse_wait_desc. */
            using (var conn = new DuckDBConnection($"Data Source={dbPath}"))
            {
                await conn.OpenAsync();
                await ExecAsync(conn, "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby, log_reuse_wait_desc) VALUES (2, TIMESTAMP '2026-12-01 10:01:00', 42, 'S1', 'OldDb', 5, 'ONLINE', false, 'ACTIVE_TRANSACTION')");
            }

            var afterNewRow = await dataService.GetDatabaseStateExpectationsAsync(42);
            var newRow = Assert.Single(afterNewRow);
            Assert.Equal("OldDb", newRow.DatabaseName);
            Assert.Equal("ACTIVE_TRANSACTION", newRow.LogReuseWaitDesc);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    private static async Task ExecAsync(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<List<string>> ListStringsAsync(DuckDBConnection connection, string sql)
    {
        var results = new List<string>();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            results.Add(reader.GetString(0));
        }
        return results;
    }
}
