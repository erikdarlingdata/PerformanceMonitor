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
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11244: <c>system_health_events.plain_notification</c>, the notification value the collector stores beside a broker event so a read counts it
/// without reading its XML. The column reaches a store at an upgrade (schema 94) and a fresh start, and it survives the archive's Parquet
/// compaction of files written before it and files written after it.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class StoredPlainNotificationColumnTests : IDisposable
{
    private const string BrokerEvent = "memory_broker_ring_buffer_recorded";

    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly string _tempDir;
    private readonly string _dbPath;

    public StoredPlainNotificationColumnTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LitePlainNotification_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        foreach (var initializer in _initializers)
        {
            initializer.Dispose();
        }

        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private async Task<DuckDbInitializer> InitAsync(string? path = null)
    {
        var initializer = new DuckDbInitializer(path ?? _dbPath);
        _initializers.Add(initializer);
        await initializer.InitializeAsync();
        return initializer;
    }

    private static async Task<DuckDBConnection> OpenAsync(string path)
    {
        var connection = new DuckDBConnection($"Data Source={path}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    private static async Task ExecAsync(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task<List<string>> StringsAsync(DuckDBConnection connection, string sql)
    {
        var result = new List<string>();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            result.Add(reader.IsDBNull(0) ? "<null>" : Convert.ToString(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture)!);
        }

        return result;
    }

    private static async Task<long> CountAsync(DuckDBConnection connection, string sql) =>
        Convert.ToInt64((await StringsAsync(connection, sql))[0], System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// A store written by the build before the column (schema 93, rows with no column) gets it at the next start, last in the table and in
    /// <c>v_system_health_events</c>, nothing is rewritten, and the upgraded store's columns are those of a fresh one, in the same order.
    /// </summary>
    [Fact]
    public async Task AV93Store_UpgradesToV94_GainsTheColumnLast_KeepsItsRows_AndMatchesAFreshStore()
    {
        var first = await InitAsync();
        using (var connection = await OpenAsync(_dbPath))
        {
            await ExecAsync(connection, $@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES (1, TIMESTAMP '2026-01-01 00:00:00', 1, 'S1', TIMESTAMP '2026-01-01 00:00:00', '{BrokerEvent}', '<event/>')");

            /* The schema 93 shape: no column, stamped 93. DuckDB refuses DROP COLUMN on an indexed table, so the indexes go and come straight back,
               and the views over the table are dropped for the start to build again. */
            var indexes = await StringsAsync(connection, "SELECT index_name FROM duckdb_indexes() WHERE table_name = 'system_health_events'");
            foreach (var index in indexes) await ExecAsync(connection, $"DROP INDEX IF EXISTS {index}");
            await ExecAsync(connection, "DROP VIEW IF EXISTS v_system_health_events");
            await ExecAsync(connection, "DROP VIEW IF EXISTS vh_system_health_events");
            await ExecAsync(connection, "ALTER TABLE system_health_events DROP COLUMN plain_notification");
            foreach (var statement in Schema.GetAllIndexStatements()) await ExecAsync(connection, statement);
            await ExecAsync(connection, "UPDATE schema_version SET version = 93");
        }

        first.Dispose();
        _initializers.Clear();

        await InitAsync();

        var freshPath = Path.Combine(_tempDir, "fresh", "fresh.duckdb");
        Directory.CreateDirectory(Path.GetDirectoryName(freshPath)!);
        await InitAsync(freshPath);

        using var upgraded = await OpenAsync(_dbPath);
        using var fresh = await OpenAsync(freshPath);

        Assert.True(DuckDbInitializer.CurrentSchemaVersion >= 94);
        Assert.Equal((long)DuckDbInitializer.CurrentSchemaVersion, await CountAsync(upgraded, "SELECT MAX(version) FROM schema_version"));

        const string columns = "SELECT column_name || ' ' || data_type FROM information_schema.columns WHERE table_name = '{0}' ORDER BY ordinal_position";
        var freshColumns = await StringsAsync(fresh, string.Format(columns, "system_health_events"));
        Assert.Equal("plain_notification VARCHAR", freshColumns[^1]);
        Assert.Equal(freshColumns, await StringsAsync(upgraded, string.Format(columns, "system_health_events")));
        Assert.Contains("plain_notification", await StringsAsync(upgraded, "SELECT column_name FROM (DESCRIBE SELECT * FROM v_system_health_events)"));

        /* Zero rewrite: the row kept its values and its column reads NULL, which the read counts by reading its XML. */
        Assert.Equal(1L, await CountAsync(upgraded, "SELECT COUNT(*) FROM v_system_health_events"));
        Assert.Equal(1L, await CountAsync(upgraded, "SELECT COUNT(*) FROM v_system_health_events WHERE plain_notification IS NULL AND event_xml = '<event/>'"));
    }

    /// <summary>
    /// The broker read names <c>plain_notification</c>, a column a store lacks until its start adds it: an add that failed is logged, the start goes on
    /// and the next start retries it. The read asks the catalog once, inside its snapshot, and answers such a store as it answers the same events with
    /// the column NULL: the same counts and the same XMLs, a stored copy of an event counted once and a store with no copy read the same way.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheBrokerRead_OfAStoreWithoutTheColumn_AnswersWhatItAnswersWithTheColumnNull_11244(bool withACopy)
    {
        const int serverId = 4242;
        var initializer = await InitAsync();
        var fixture = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "memory_broker.xml"));
        var oneLine = Regex.Replace(fixture.Trim(), @">\s+<", "><");
        string[] notifications = ["STABLE", "GROW", "SHRINK", "SHRINK", "STABLE", "SHRINK"];
        var now = DateTime.UtcNow;

        async Task InsertAsync(DuckDBConnection connection, long id, DateTime collectionTime, DateTime eventTime, string xml)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, 'TestSrv', $4, $5, $6)";
            cmd.Parameters.Add(new DuckDBParameter { Value = id });
            cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = eventTime });
            cmd.Parameters.Add(new DuckDBParameter { Value = BrokerEvent });
            cmd.Parameters.Add(new DuckDBParameter { Value = xml });
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        using (var connection = await OpenAsync(_dbPath))
        {
            for (var i = 0; i < notifications.Length; i++)
            {
                await InsertAsync(connection, i + 1, now, now.AddHours(-(i + 1)), oneLine.Replace(">STABLE<", $">{notifications[i]}<", StringComparison.Ordinal));
            }

            /* The copy of the newest event: the same server, event time and XML, collected a minute later. */
            if (withACopy)
            {
                await InsertAsync(connection, 100, now.AddMinutes(1), now.AddHours(-1), oneLine.Replace(">STABLE<", $">{notifications[0]}<", StringComparison.Ordinal));
            }
        }

        var service = new LocalDataService(initializer);

        async Task<(Dictionary<string, int> Counts, List<(string Xml, bool IsPlainShrink)> Xmls)> ReadAsync(int? limit)
        {
            var (counted, xmls) = await service.ReadBrokerEventsForCountingAsync(serverId, now.AddHours(-24), now.AddMinutes(5), limit);
            return (counted.ToDictionary(c => c.Notification, c => c.Events), xmls);
        }

        /* The column is NULL on every row here (no insert names it): the answer a store without the column has to give. */
        var columnNull = await ReadAsync(null);
        var columnNullCapped = await ReadAsync(2);

        /* The shape of a store whose column add failed: no column in the table, and the views built over the table without it. DuckDB refuses
           DROP COLUMN on an indexed table, so the indexes go and come straight back. */
        using (var connection = await OpenAsync(_dbPath))
        {
            var indexes = await StringsAsync(connection, "SELECT index_name FROM duckdb_indexes() WHERE table_name = 'system_health_events'");
            foreach (var index in indexes) await ExecAsync(connection, $"DROP INDEX IF EXISTS {index}");
            await ExecAsync(connection, "DROP VIEW IF EXISTS v_system_health_events");
            await ExecAsync(connection, "DROP VIEW IF EXISTS vh_system_health_events");
            await ExecAsync(connection, "ALTER TABLE system_health_events DROP COLUMN plain_notification");
            foreach (var statement in Schema.GetAllIndexStatements()) await ExecAsync(connection, statement);
        }

        await initializer.CreateArchiveViewsAsync();

        using (var connection = await OpenAsync(_dbPath))
        {
            Assert.DoesNotContain("plain_notification", await StringsAsync(connection, "SELECT column_name FROM (DESCRIBE SELECT * FROM v_system_health_events)"));
        }

        var noColumn = await ReadAsync(null);
        var noColumnCapped = await ReadAsync(2);

        /* Six events, a copy of one of them stored or not, each counted once, and the plain SHRINK XMLs capped at the newest two. */
        var expected = new Dictionary<string, int> { ["STABLE"] = 2, ["GROW"] = 1, ["SHRINK"] = 3 };
        Assert.Equal(expected, noColumn.Counts);
        Assert.Equal(expected, noColumnCapped.Counts);
        Assert.Equal(3, noColumn.Xmls.Count);
        Assert.Equal(2, noColumnCapped.Xmls.Count);
        Assert.All(noColumn.Xmls, x => Assert.True(x.IsPlainShrink));

        Assert.Equal(columnNull.Counts, noColumn.Counts);
        Assert.Equal(columnNull.Xmls, noColumn.Xmls);
        Assert.Equal(columnNullCapped.Counts, noColumnCapped.Counts);
        Assert.Equal(columnNullCapped.Xmls, noColumnCapped.Xmls);
    }

    /// <summary>
    /// Compaction merges archive files with <c>union_by_name</c>, so a file written before the column and one written after it merge into a file
    /// that keeps the column, in either order. The old file's rows read NULL, the new file's values (a notification and the sentinel) are kept, and
    /// the file reads back the same through the archive view's read of the two unmerged files.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CompactingAFileWithoutTheColumnAndOneWithIt_KeepsTheColumn_11244(bool newFileFirst)
    {
        var oldFile = Path.Combine(_tempDir, "old_system_health_events.parquet").Replace("\\", "/");
        var newFile = Path.Combine(_tempDir, "new_system_health_events.parquet").Replace("\\", "/");
        var merged = Path.Combine(_tempDir, "merged_system_health_events.parquet").Replace("\\", "/");
        var spill = Path.Combine(_tempDir, "spill").Replace("\\", "/");
        Directory.CreateDirectory(spill);

        const string common = "TIMESTAMP '2026-09-28 14:00:00' + INTERVAL (i) SECOND AS collection_time, 1 AS server_id, 'S1' AS server_name, "
            + "TIMESTAMP '2026-09-28 13:00:00' + INTERVAL (i) SECOND AS event_time, '" + BrokerEvent + "' AS event_type, '<event/>' AS event_xml";
        Exec($"COPY (SELECT i AS system_health_event_id, {common} FROM range(1, 4) t(i)) TO '{oldFile}' (FORMAT PARQUET)");
        Exec($"COPY (SELECT i AS system_health_event_id, {common}, "
            + $"CASE WHEN i = 4 THEN 'SHRINK' WHEN i = 5 THEN '{SystemHealthSignificance.NoStoredPlainNotification}' ELSE 'GROW' END AS plain_notification FROM range(4, 7) t(i)) TO '{newFile}' (FORMAT PARQUET)");

        var inputs = newFileFirst ? new List<string> { newFile, oldFile } : new List<string> { oldFile, newFile };
        ParquetCompaction.MergeBatchToFile("system_health_events", inputs, merged, spill, threads: 1);

        var both = $"read_parquet(['{oldFile}', '{newFile}'], union_by_name=true)";
        var one = $"read_parquet('{merged}')";
        Assert.Equal(1, Count($"SELECT COUNT(*) FROM (DESCRIBE SELECT * FROM {one}) WHERE column_name = 'plain_notification' AND column_type = 'VARCHAR'"));
        Assert.Equal(6, Count($"SELECT COUNT(*) FROM {one}"));
        Assert.Equal(3, Count($"SELECT COUNT(*) FROM {one} WHERE plain_notification IS NULL AND system_health_event_id <= 3"));
        Assert.Equal(1, Count($"SELECT COUNT(*) FROM {one} WHERE plain_notification = 'SHRINK' AND system_health_event_id = 4"));
        Assert.Equal(1, Count($"SELECT COUNT(*) FROM {one} WHERE plain_notification = '{SystemHealthSignificance.NoStoredPlainNotification}' AND system_health_event_id = 5"));
        Assert.Equal(1, Count($"SELECT COUNT(*) FROM {one} WHERE plain_notification = 'GROW' AND system_health_event_id = 6"));

        /* The unmerged files read the same through the archive view's union by name. */
        Assert.Equal(3, Count($"SELECT COUNT(*) FROM {both} WHERE plain_notification IS NULL"));
        Assert.Equal(3, Count($"SELECT COUNT(*) FROM {both} WHERE plain_notification IS NOT NULL"));
    }

    private static void Exec(string sql)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static long Count(string sql)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return Convert.ToInt64(cmd.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
    }
}
