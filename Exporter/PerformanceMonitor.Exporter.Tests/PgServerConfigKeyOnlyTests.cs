using System.Data.Common;
using DuckDB.NET.Data;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// pg_server_config keeps role_name in its change key but not in its output: one setting can have a row per role, and with
/// role_name out of the key those rows would share a key and flip its stored value hash every window.
/// </summary>
public class PgServerConfigKeyOnlyTests
{
    private static readonly OptionalTable Table = OptionalTables.TryGet("pg_server_config")!;

    private static readonly string[] ColumnNames = ["server_name", "collection_time", "name", "database_name", "role_name", "setting"];
    private static readonly string[] ColumnTypes = ["text", "timestamp", "text", "text", "text", "text"];

    private static List<DiscoveredColumn> Columns() => ColumnNames.Zip(ColumnTypes, (n, t) => new DiscoveredColumn(n, t, t)).ToList();

    private static FakeDbDataReader Reader(DateTime at, params (string Role, string Setting)[] rows) =>
        new(ColumnNames, ColumnTypes,
            rows.Select(r => new object[] { "srv", at, "work_mem", "appdb", r.Role, r.Setting }).ToList());

    private static string NewOutDir() => Directory.CreateTempSubdirectory("darling-export-pgcfg-").FullName;
    private static string NewStateDir() => Path.Combine(Path.GetTempPath(), $"darling-export-pgcfg-state-{Guid.NewGuid():N}");

    private static Task<ChangeOnlyExportResult> Run(
        OptionalTable table, FakeDbDataReader reader, string outDir, ChangeStateStore store, DateTime from, DateTime to) =>
        ChangeOnlyExporter.ExportAsync(
            table, Columns(), "store_a", outDir, _ => Task.FromResult<DbDataReader>(reader), from, to, to, store, false, CancellationToken.None);

    private static List<string> StateKeyHashes(string stateDir)
    {
        using var connection = new DuckDBConnection($"Data Source={Path.Combine(stateDir, "change_state.duckdb")}");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT key_hash FROM change_state ORDER BY key_hash";
        using var reader = command.ExecuteReader();
        var hashes = new List<string>();
        while (reader.Read())
        {
            hashes.Add(reader.GetString(0));
        }

        return hashes;
    }

    [Fact]
    public async Task Rows_that_differ_only_by_role_are_two_keys_and_are_emitted_once_not_every_window()
    {
        var outDir = NewOutDir();
        var stateDir = NewStateDir();
        try
        {
            var w1 = new DateTime(2026, 1, 1, 1, 0, 0, DateTimeKind.Utc);
            var w2 = w1.AddHours(1);
            var w3 = w2.AddHours(1);
            using (var store = ChangeStateStore.Open(stateDir))
            {
                var first = await Run(Table, Reader(w1, ("alice", "4MB"), ("bob", "8MB")), outDir, store, w1, w2);
                var second = await Run(Table, Reader(w2, ("alice", "4MB"), ("bob", "8MB")), outDir, store, w2, w3);

                Assert.Equal(2, first.RowCount);
                Assert.Equal(0, second.RowCount);
            }

            Assert.Equal(2, StateKeyHashes(stateDir).Distinct().Count());
        }
        finally
        {
            Directory.Delete(outDir, recursive: true);
            if (Directory.Exists(stateDir)) Directory.Delete(stateDir, recursive: true);
        }
    }

    [Fact]
    public async Task The_written_parquet_has_no_role_name_column_and_the_manifest_key_list_omits_it()
    {
        var outDir = NewOutDir();
        var stateDir = NewStateDir();
        try
        {
            var from = new DateTime(2026, 1, 1, 1, 0, 0, DateTimeKind.Utc);
            var to = from.AddHours(1);
            using var store = ChangeStateStore.Open(stateDir);
            var result = await Run(Table, Reader(from, ("alice", "4MB"), ("bob", "8MB")), outDir, store, from, to);

            Assert.DoesNotContain("role_name", result.ResolvedKeyColumns);
            var absolute = Path.Combine(outDir, "store_a", result.Parts[0].RelativePath.Replace('/', Path.DirectorySeparatorChar));
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT name FROM parquet_schema('{absolute.Replace("'", "''")}')";
            using var reader = command.ExecuteReader();
            var columns = new List<string>();
            while (reader.Read())
            {
                columns.Add(reader.GetString(0));
            }

            Assert.DoesNotContain("role_name", columns);
            Assert.Contains("setting", columns);
            Assert.Contains("change_kind", columns);
            Assert.DoesNotContain("_key_hash", columns);
        }
        finally
        {
            Directory.Delete(outDir, recursive: true);
            if (Directory.Exists(stateDir)) Directory.Delete(stateDir, recursive: true);
        }
    }

    [Fact]
    public async Task An_empty_window_writes_a_schema_only_part_without_role_name()
    {
        var outDir = NewOutDir();
        var stateDir = NewStateDir();
        try
        {
            var from = new DateTime(2026, 1, 1, 1, 0, 0, DateTimeKind.Utc);
            using var store = ChangeStateStore.Open(stateDir);
            var result = await Run(Table, Reader(from), outDir, store, from, from.AddHours(1));

            var absolute = Path.Combine(outDir, "store_a", result.Parts[0].RelativePath.Replace('/', Path.DirectorySeparatorChar));
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT count(*) FROM parquet_schema('{absolute.Replace("'", "''")}') WHERE name = 'role_name'";
            Assert.Equal(0L, Convert.ToInt64(command.ExecuteScalar()));
        }
        finally
        {
            Directory.Delete(outDir, recursive: true);
            if (Directory.Exists(stateDir)) Directory.Delete(stateDir, recursive: true);
        }
    }

    [Fact]
    public async Task The_key_hash_equals_the_one_made_before_role_name_became_key_only()
    {
        // Before this change the key was these four columns with no key-only list. The stored key hash must be identical, so
        // no stored state is invalidated.
        var oldTable = Table with
        {
            Change = new ChangeSpec(["server_name", "name", "database_name", "role_name"], ["short_desc"]),
        };
        Assert.Null(oldTable.Change!.KeyOnly);

        var from = new DateTime(2026, 1, 1, 1, 0, 0, DateTimeKind.Utc);
        var to = from.AddHours(1);
        var oldDir = NewStateDir();
        var newDir = NewStateDir();
        var outDir = NewOutDir();
        try
        {
            using (var oldStore = ChangeStateStore.Open(oldDir))
            {
                await Run(oldTable, Reader(from, ("alice", "4MB"), ("bob", "8MB")), outDir, oldStore, from, to);
            }

            using (var newStore = ChangeStateStore.Open(newDir))
            {
                await Run(Table, Reader(from, ("alice", "4MB"), ("bob", "8MB")), outDir, newStore, from, to);
            }

            var oldHashes = StateKeyHashes(oldDir);
            Assert.Equal(2, oldHashes.Count);
            Assert.Equal(oldHashes, StateKeyHashes(newDir));
        }
        finally
        {
            Directory.Delete(outDir, recursive: true);
            foreach (var dir in new[] { oldDir, newDir })
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, recursive: true);
            }
        }
    }

    [Fact]
    public void The_policy_still_drops_role_name_and_only_pg_server_config_has_a_key_only_list()
    {
        Assert.Contains("role_name", ColumnPolicies.DroppedColumns("pg_server_config"));
        Assert.Equal(["role_name"], Table.Change!.KeyOnly);
        Assert.Equal(["pg_server_config"], OptionalTables.All.Where(t => t.Change?.KeyOnly is { Count: > 0 }).Select(t => t.Name));
    }

    [Fact]
    public void The_store_read_still_selects_role_name_though_the_policy_drops_it()
    {
        var sql = SqlBuilder.BuildOptionalSelect(Table, Columns(), ColumnPolicies.For("pg_server_config"));

        Assert.Contains("\"role_name\"", sql);
    }
}
