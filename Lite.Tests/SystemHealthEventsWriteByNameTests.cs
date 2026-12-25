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
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11498: the collector's <c>system_health_events</c> write goes through <c>WriteBatch</c> by column name, so it does not depend on the table's
/// physical column order, and the gate that stores <c>plain_notification</c> is driven by the real write. A guard keeps the positional appenders of
/// every other collector table safe: a fresh store and an upgraded store hold the same column order.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class SystemHealthEventsWriteByNameTests : IDisposable
{
    private const string ServerName = "HealthServer";
    private const string BrokerEvent = "memory_broker_ring_buffer_recorded";
    private const string AddedPayload = "added_payload";

    private const string PlainXml = "<event name=\"memory_broker_ring_buffer_recorded\" package=\"sqlserver\" timestamp=\"2026-07-05T11:58:00.000Z\"><data name=\"notification\"><type name=\"memory_broker_notification\" package=\"sqlserver\"/><value>SHRINK</value></data></event>";
    private const string BareXml = "<event name=\"memory_broker_ring_buffer_recorded\" package=\"sqlserver\"><data name=\"broker\"><value>1</value></data></event>";

    private readonly string _tempDir;
    private readonly List<DuckDbInitializer> _stores = [];

    public SystemHealthEventsWriteByNameTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteHealthByName_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        foreach (var store in _stores)
        {
            store.Dispose();
        }

        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private async Task<DuckDbInitializer> NewStoreAsync(string name)
    {
        var store = new DuckDbInitializer(Path.Combine(_tempDir, name + ".duckdb"));
        _stores.Add(store);
        await store.InitializeFromTemplateAsync();
        return store;
    }

    private static async Task ExecAsync(DuckDbInitializer store, string sql)
    {
        using var connection = store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task<List<string>> StringsAsync(DuckDbInitializer store, string sql)
    {
        using var connection = store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        var result = new List<string>();
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            result.Add(reader.IsDBNull(0) ? "<null>" : Convert.ToString(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture)!);
        }

        return result;
    }

    private static Task<List<string>> ColumnsOfAsync(DuckDbInitializer store, string table) =>
        StringsAsync(store, $"SELECT column_name FROM information_schema.columns WHERE table_schema = 'main' AND table_name = '{table}' ORDER BY ordinal_position");

    /// <summary>The collector's real batch write on its own connection under the store's read lock, as a collector holds it.</summary>
    private static int Write(DuckDbInitializer store, List<SystemHealthEventsCollector.Row> rows)
    {
        var at = new DateTime(2026, 7, 5, 12, 0, 0, DateTimeKind.Utc);
        var context = new CollectorContext { ServerId = 7, ServerName = ServerName, CollectionTime = at, Deltas = new DeltaCalculator() };

        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        return RemoteCollectorService.WriteBatch(connection, SystemHealthEventsCollector.Instance, rows, 7, ServerName, at, context);
    }

    private static SystemHealthEventsCollector.Row Row(string xml, int minute) => new()
    {
        EventTime = new DateTime(2026, 7, 5, 11, minute, 0, DateTimeKind.Utc),
        EventType = BrokerEvent,
        EventXml = xml,
    };

    /// <summary>The table without its <c>plain_notification</c> column: DuckDB refuses DROP COLUMN on an indexed table, so the indexes and views over it go first.</summary>
    private static async Task DropPlainNotificationAsync(DuckDbInitializer store)
    {
        foreach (var index in await StringsAsync(store, "SELECT index_name FROM duckdb_indexes() WHERE table_name = 'system_health_events'"))
        {
            await ExecAsync(store, $"DROP INDEX IF EXISTS {index}");
        }

        await ExecAsync(store, "DROP VIEW IF EXISTS v_system_health_events");
        await ExecAsync(store, "DROP VIEW IF EXISTS vh_system_health_events");
        await ExecAsync(store, $"ALTER TABLE system_health_events DROP COLUMN {DuckDbInitializer.StoredPlainNotificationColumn}");
    }

    private static async Task AddColumnsAsync(DuckDbInitializer store, IEnumerable<(int Version, string Table, string Column, string Type)> columns)
    {
        using var connection = store.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await store.AddMissingColumnsAsync(connection, columns);
    }

    /// <summary>
    /// The collector's gate (<c>definition is SystemHealthEventsCollector</c> and the store has the column) is driven by the real write: a row whose
    /// payload carries a notification stores it, and a row without one stores the "shred this event" sentinel, never NULL. A gate that always said
    /// false would store NULL in both.
    /// </summary>
    [Fact]
    public async Task WriteBatch_OnAnInitializedStore_StoresThePlainNotification()
    {
        var store = await NewStoreAsync("gate");

        var written = Write(store, [Row(PlainXml, 58), Row(BareXml, 59)]);

        Assert.Equal(2, written);
        Assert.Equal(new[] { "SHRINK", SystemHealthSignificance.NoStoredPlainNotification },
            await StringsAsync(store, "SELECT plain_notification FROM system_health_events ORDER BY event_time"));
        Assert.Equal(new[] { PlainXml, BareXml }, await StringsAsync(store, "SELECT event_xml FROM system_health_events ORDER BY event_time"));
    }

    /// <summary>
    /// A store whose column add failed (the start retries it) takes the payload alone: the write succeeds, the payload is stored, and the column
    /// stays absent.
    /// </summary>
    [Fact]
    public async Task WriteBatch_OnAStoreWithoutThePlainNotificationColumn_StoresThePayload()
    {
        var store = await NewStoreAsync("nocolumn");
        await DropPlainNotificationAsync(store);

        var written = Write(store, [Row(PlainXml, 58)]);

        Assert.Equal(1, written);
        Assert.Equal(new[] { PlainXml }, await StringsAsync(store, "SELECT event_xml FROM system_health_events"));
        Assert.Equal(BrokerEvent, (await StringsAsync(store, "SELECT event_type FROM system_health_events")).Single());
        Assert.DoesNotContain(DuckDbInitializer.StoredPlainNotificationColumn, await ColumnsOfAsync(store, "system_health_events"));
    }

    /// <summary>
    /// A payload column a later version adds to <c>system_health_events</c> sits after <c>plain_notification</c> on an upgraded store and before it
    /// on a fresh one. The same batch stores the same row on both, because the write names its columns, and the column the collector does not
    /// write takes its default (NULL).
    /// </summary>
    [Fact]
    public async Task WriteBatch_StoresTheSameRow_WhetherAnAddedPayloadColumnSitsBeforeOrAfterPlainNotification_11498()
    {
        var added = new[] { (95, "system_health_events", AddedPayload, "VARCHAR") };

        /* The upgraded shape: the column is added by ALTER, after plain_notification. */
        var upgraded = await NewStoreAsync("upgraded");
        await AddColumnsAsync(upgraded, added);

        /* The fresh shape: the generated CREATE TABLE carries the column, and plain_notification is added after it. */
        var fresh = await NewStoreAsync("fresh");
        await DropPlainNotificationAsync(fresh);
        await AddColumnsAsync(fresh, added);
        await AddColumnsAsync(fresh, DuckDbInitializer.LiteOnlyColumns);

        var upgradedColumns = await ColumnsOfAsync(upgraded, "system_health_events");
        var freshColumns = await ColumnsOfAsync(fresh, "system_health_events");
        Assert.True(upgradedColumns.IndexOf(AddedPayload) > upgradedColumns.IndexOf(DuckDbInitializer.StoredPlainNotificationColumn));
        Assert.True(freshColumns.IndexOf(AddedPayload) < freshColumns.IndexOf(DuckDbInitializer.StoredPlainNotificationColumn));

        Assert.Equal(2, Write(upgraded, [Row(PlainXml, 58), Row(BareXml, 59)]));
        Assert.Equal(2, Write(fresh, [Row(PlainXml, 58), Row(BareXml, 59)]));

        const string stored = "SELECT event_time::VARCHAR || '|' || event_type || '|' || event_xml || '|' || plain_notification || '|' || COALESCE(" + AddedPayload + ", '<null>') "
            + "FROM system_health_events ORDER BY event_time";
        var upgradedRows = await StringsAsync(upgraded, stored);
        Assert.Equal(2, upgradedRows.Count);
        Assert.Equal(upgradedRows, await StringsAsync(fresh, stored));
        Assert.EndsWith("|SHRINK|<null>", upgradedRows[0], StringComparison.Ordinal);
    }

    /// <summary>
    /// The collectors that write a table through a positional appender fill its columns in the definition's order, so a fresh store and a store upgraded
    /// through <c>AddedColumns</c>, the digest columns and the Lite-only columns must hold every such table's columns in the same order. The upgraded
    /// store is a fresh one whose added columns are dropped and then restored by the next start. <c>system_health_events</c> is left out: it is written
    /// by name (#11498) and its order does not matter to the write.
    /// </summary>
    [Fact]
    public async Task EveryCollectorTable_HoldsTheSameColumnOrder_OnAnUpgradedStoreAndAFreshOne_11498()
    {
        var fresh = await NewStoreAsync("fresh");

        var tables = DuckDbSchemaGenerator.CollectorTableNames().Where(t => t != "system_health_events").ToHashSet(StringComparer.Ordinal);
        var added = DuckDbInitializer.AddedColumns
            .Concat(LiteTextDimensions.DigestColumns(85))
            .Concat(DuckDbInitializer.LiteOnlyColumns)
            .Where(c => tables.Contains(c.Table))
            .ToList();
        Assert.NotEmpty(added);

        var upgradedPath = Path.Combine(_tempDir, "upgraded.duckdb");
        var first = new DuckDbInitializer(upgradedPath);
        await first.InitializeAsync();

        foreach (var view in await StringsAsync(first, "SELECT view_name FROM duckdb_views() WHERE NOT internal"))
        {
            await ExecAsync(first, $"DROP VIEW IF EXISTS {view}");
        }

        foreach (var index in await StringsAsync(first, "SELECT index_name FROM duckdb_indexes()"))
        {
            await ExecAsync(first, $"DROP INDEX IF EXISTS {index}");
        }

        foreach (var (_, table, column, _) in added)
        {
            await ExecAsync(first, $"ALTER TABLE {table} DROP COLUMN {column}");
        }

        first.Dispose();

        /* The next start heals the stamped store: the added columns come back after the existing ones, as an upgrade adds them. */
        var upgraded = new DuckDbInitializer(upgradedPath);
        _stores.Add(upgraded);
        await upgraded.InitializeAsync();

        var differences = new List<string>();
        foreach (var table in tables.OrderBy(t => t, StringComparer.Ordinal))
        {
            var freshColumns = await ColumnsOfAsync(fresh, table);
            var upgradedColumns = await ColumnsOfAsync(upgraded, table);
            if (!freshColumns.SequenceEqual(upgradedColumns))
            {
                differences.Add($"{table}: fresh [{string.Join(", ", freshColumns)}] upgraded [{string.Join(", ", upgradedColumns)}]");
            }
        }

        Assert.Empty(differences);
    }
}
