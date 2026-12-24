using System;
using System.IO;
using System.Linq;
using DuckDB.NET.Data;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// #11709: nightlies 873 and later ran DuckDB 2.0.1 and wrote the exporter's state files under
/// <c>storage_compatibility_version=v1.5.0</c>, the storage format DuckDB 1.5 writes. The exporter runs on DuckDB 1.5.6.1,
/// so a state file such a nightly left behind must open read-write through the exporter's own openers, take a write and a
/// checkpoint, and give every row back after a reopen. These tests create the file with DuckDB 1.5.6.1 itself under that
/// setting, which is the format the nightlies wrote.
/// </summary>
[Collection(StateStoreRunsAlone.Name)]
public class V150StateFileTests
{
    private const string V150Setting = "storage_compatibility_version=v1.5.0";

    private static string NewStateDir() =>
        Path.Combine(Path.GetTempPath(), $"darling-export-v150-test-{Guid.NewGuid():N}");

    private static void CreateFileUnderTheV150Setting(string path, params string[] statements)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        using var connection = new DuckDBConnection($"Data Source={path};{V150Setting}");
        connection.Open();
        foreach (var statement in statements.Append("CHECKPOINT"))
        {
            using var command = connection.CreateCommand();
            command.CommandText = statement;
            command.ExecuteNonQuery();
        }
    }

    private static void Checkpoint(string path)
    {
        using var connection = DuckDbSession.Open(path);
        using var command = connection.CreateCommand();
        command.CommandText = "CHECKPOINT";
        command.ExecuteNonQuery();
    }

    [Fact]
    public void StateStore_OpensAFileWrittenUnderTheV150Setting_TakesAWriteAndACheckpoint_AndKeepsEveryRowAfterAReopen()
    {
        var dir = NewStateDir();
        var path = Path.Combine(dir, "exported_keys.duckdb");
        try
        {
            CreateFileUnderTheV150Setting(path,
                "CREATE TABLE daily_snapshots (source_store VARCHAR, table_name VARCHAR, snapshot_day TIMESTAMP)",
                "INSERT INTO daily_snapshots VALUES ('Sales', 'orders', TIMESTAMP '2026-12-01 00:00:00')");

            using (var store = StateStore.Open(dir))
            {
                Assert.True(store.HasDailySnapshot("Sales", "orders", new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc)));

                store.RecordDailySnapshot("Sales", "orders", new DateTime(2026, 12, 2, 0, 0, 0, DateTimeKind.Utc));
                store.RecordPgTextKeys("Sales", [("app01", 42L)]);
                Checkpoint(path);
            }

            using var reopened = StateStore.Open(dir);
            Assert.True(reopened.HasDailySnapshot("Sales", "orders", new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc)));
            Assert.True(reopened.HasDailySnapshot("Sales", "orders", new DateTime(2026, 12, 2, 0, 0, 0, DateTimeKind.Utc)));
            Assert.Equal(
                new (string? ServerName, long QueryId)[] { ("app01", 43L) }.ToHashSet(),
                reopened.FilterUnknownPgTextKeys("Sales", [("app01", 42L), ("app01", 43L)]));

            /* A file the opener took for damaged would be moved aside and replaced by an empty one, which loses every row above. */
            Assert.Empty(Directory.GetFiles(dir, "*.corrupt-*"));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* Best-effort cleanup */ }
        }
    }

    [Fact]
    public void ChangeStateStore_OpensAFileWrittenUnderTheV150Setting_TakesAWriteAndACheckpoint_AndKeepsEveryRowAfterAReopen()
    {
        var dir = NewStateDir();
        var path = Path.Combine(dir, "change_state.duckdb");
        var window = new DateTime(2026, 12, 1, 1, 0, 0, DateTimeKind.Utc);
        try
        {
            CreateFileUnderTheV150Setting(path,
                "CREATE TABLE change_state (source_store VARCHAR, table_name VARCHAR, key_hash VARCHAR, value_hash VARCHAR, window_to TIMESTAMP)",
                "CREATE TABLE change_meta (source_store VARCHAR, table_name VARCHAR, tracked_set_hash VARCHAR, updated_at TIMESTAMP)",
                "INSERT INTO change_state VALUES ('Sales', 'server_config', 'key-a', 'hash-a1', TIMESTAMP '2026-12-01 01:00:00')",
                "INSERT INTO change_meta VALUES ('Sales', 'server_config', 'set-1', TIMESTAMP '2026-12-01 01:00:00')");

            using (var store = ChangeStateStore.Open(dir))
            {
                Assert.False(store.WasRecreated);
                Assert.Equal("set-1", store.GetTrackedSetHash("Sales", "server_config"));

                store.Record("Sales", "server_config", [("key-b", "hash-b1")], window.AddHours(1));
                store.SetTrackedSetHash("Sales", "server_config", "set-2");
                using var checkpoint = new DuckDBConnection($"Data Source={path}");
                checkpoint.Open();
                using var command = checkpoint.CreateCommand();
                command.CommandText = "CHECKPOINT";
                command.ExecuteNonQuery();
            }

            using var reopened = ChangeStateStore.Open(dir);
            Assert.False(reopened.WasRecreated);
            Assert.Equal("set-2", reopened.GetTrackedSetHash("Sales", "server_config"));
            Assert.Equal(window, reopened.MinWindowTo("Sales", "server_config"));

            using var target = new DuckDBConnection("Data Source=:memory:");
            target.Open();
            var prev = reopened.LoadPrevAsOf("Sales", "server_config", window.AddHours(2), target);
            using var read = target.CreateCommand();
            read.CommandText = $"SELECT key_hash, value_hash FROM {prev} ORDER BY key_hash";
            using var reader = read.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal(("key-a", "hash-a1"), (reader.GetString(0), reader.GetString(1)));
            Assert.True(reader.Read());
            Assert.Equal(("key-b", "hash-b1"), (reader.GetString(0), reader.GetString(1)));
            Assert.False(reader.Read());

            Assert.Empty(Directory.GetFiles(dir, "*.corrupt-*"));
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* Best-effort cleanup */ }
        }
    }
}
