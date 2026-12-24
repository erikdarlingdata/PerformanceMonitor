using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11709: nightlies 873 and later ran DuckDB 2.0.1 and wrote their stores under <c>storage_compatibility_version=v1.5.0</c>,
/// the storage format DuckDB 1.5 writes. Lite runs on DuckDB 1.5.6.1, so a store such a nightly left behind must open
/// read-write through the initializer, take a write and a checkpoint, and give every row back after a reopen. These tests
/// create the store with DuckDB 1.5.6.1 itself under that setting, which is the format the nightlies wrote.
/// </summary>
public sealed class V150StoreTests : IDisposable
{
    private const string V150Setting = "storage_compatibility_version=v1.5.0";

    private readonly string _dir;
    private readonly string _path;

    public V150StoreTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_dir);
        _path = Path.Combine(_dir, "monitor.duckdb");
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_dir))
                Directory.Delete(_dir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static void Execute(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    /// <summary>Creates the file with one row, the way a nightly's open did: under the v1.5.0 setting, then checkpointed.</summary>
    private void CreateStoreUnderTheV150Setting()
    {
        using var connection = new DuckDBConnection($"Data Source={_path};{V150Setting}");
        connection.Open();
        Execute(connection, "CREATE TABLE v150_marker (id INTEGER, note VARCHAR)");
        Execute(connection, "INSERT INTO v150_marker VALUES (1, 'written under the v1.5.0 setting')");
        Execute(connection, "CHECKPOINT");
    }

    private static void WriteAndCheckpoint(DuckDbInitializer initializer, int id, string note)
    {
        using var connection = initializer.CreateConnection();
        connection.Open();
        Execute(connection, $"INSERT INTO v150_marker VALUES ({id.ToString(CultureInfo.InvariantCulture)}, '{note}')");
        Execute(connection, "CHECKPOINT");
    }

    private static List<(int, string)> ReadMarkers(DuckDbInitializer initializer)
    {
        using var connection = initializer.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT id, note FROM v150_marker ORDER BY id";
        using var reader = command.ExecuteReader();
        var rows = new List<(int, string)>();
        while (reader.Read())
        {
            rows.Add((reader.GetInt32(0), reader.GetString(1)));
        }

        return rows;
    }

    private static string ReadStoreIdentity(DuckDbInitializer initializer)
    {
        using var connection = initializer.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT id FROM store_identity";
        return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture)!;
    }

    [Fact]
    public async Task AStoreWrittenUnderTheV150Setting_OpensThroughTheInitializer_TakesAWriteAndACheckpoint_AndKeepsEveryRowAfterAReopen()
    {
        CreateStoreUnderTheV150Setting();

        string identity;
        using (var initializer = new DuckDbInitializer(_path))
        {
            await initializer.InitializeAsync();
            Assert.Equal([(1, "written under the v1.5.0 setting")], ReadMarkers(initializer));
            WriteAndCheckpoint(initializer, 2, "written through the initializer");
            identity = ReadStoreIdentity(initializer);
        }

        /* A new initializer on the same file: it finds the store as the last one left it, not a fresh one. */
        using var reopened = new DuckDbInitializer(_path);
        await reopened.InitializeAsync();
        Assert.Equal(
            [(1, "written under the v1.5.0 setting"), (2, "written through the initializer")],
            ReadMarkers(reopened));
        Assert.Equal(identity, ReadStoreIdentity(reopened));
    }

    [Fact]
    public async Task TheV150SettingAndTheInitializersOwnOpen_TakeTurnsOnOneStore_WithoutLosingARow()
    {
        CreateStoreUnderTheV150Setting();

        using (var first = new DuckDbInitializer(_path))
        {
            await first.InitializeAsync();
            WriteAndCheckpoint(first, 2, "written through the initializer");
        }

        /* A nightly started on the store again, with the setting in its connection string. */
        using (var connection = new DuckDBConnection($"Data Source={_path};{V150Setting}"))
        {
            connection.Open();
            Execute(connection, "INSERT INTO v150_marker VALUES (3, 'written under the v1.5.0 setting again')");
            Execute(connection, "CHECKPOINT");
        }

        using var last = new DuckDbInitializer(_path);
        await last.InitializeAsync();
        Assert.Equal(
            [
                (1, "written under the v1.5.0 setting"),
                (2, "written through the initializer"),
                (3, "written under the v1.5.0 setting again"),
            ],
            ReadMarkers(last));
    }
}
