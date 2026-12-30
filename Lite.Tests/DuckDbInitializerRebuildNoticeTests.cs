using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #7812: when the storage-version rebuild (<c>MigrateViaParquetAsync</c>) leaves the new database without the old data,
/// the initializer records where the old file went so the window can say so. A rebuild whose import worked records nothing.
/// </summary>
public sealed class DuckDbInitializerRebuildNoticeTests : IDisposable
{
    private readonly string _dir;
    private readonly string _archive;

    public DuckDbInitializerRebuildNoticeTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archive = Path.Combine(_dir, "archive");
        Directory.CreateDirectory(_archive);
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

    private string CreateRealDatabase()
    {
        var path = Path.Combine(_dir, "real.duckdb");
        using var conn = new DuckDBConnection($"Data Source={path}");
        conn.Open();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = "CREATE TABLE history (id INTEGER); INSERT INTO history VALUES (1), (2), (3);";
        cmd.ExecuteNonQuery();
        return path;
    }

    [Fact]
    public async Task UnreadableFile_RecordsTheBackupPath_AndNoExportFolder()
    {
        var path = Path.Combine(_dir, "test.duckdb");
        File.WriteAllText(path, "not a duckdb file");
        using var initializer = new DuckDbInitializer(path);

        await initializer.MigrateViaParquetAsync(_archive);

        var outcome = Assert.IsType<DatabaseRebuildOutcome>(initializer.RebuildOutcome);
        var backup = Assert.Single(Directory.GetFiles(_dir, "test.duckdb.backup_*"));
        Assert.Equal(backup, outcome.BackupPath);
        Assert.Null(outcome.ExportFolder);
    }

    [Fact]
    public async Task RebuildWhoseImportWorks_RecordsNothing()
    {
        var path = CreateRealDatabase();
        using var initializer = new DuckDbInitializer(path);

        await initializer.MigrateViaParquetAsync(_archive);

        Assert.NotEmpty(Directory.GetFiles(_dir, "real.duckdb.backup_*"));
        Assert.Null(initializer.RebuildOutcome);
    }

    [Fact]
    public async Task ImportFailing_RecordsTheBackupPath_AndTheExportFolder()
    {
        var path = CreateRealDatabase();
        /* After the old file moves aside, a file DuckDB cannot open takes its place, so the import into the new database fails. */
        using var initializer = new DuckDbInitializer(path)
        {
            MoveFileForTests = (source, destination) =>
            {
                File.Move(source, destination);
                if (string.Equals(source, path, StringComparison.Ordinal))
                    File.WriteAllText(path, "not a duckdb file");
            }
        };

        await initializer.MigrateViaParquetAsync(_archive);

        var outcome = Assert.IsType<DatabaseRebuildOutcome>(initializer.RebuildOutcome);
        var backup = Assert.Single(Directory.GetFiles(_dir, "real.duckdb.backup_*"));
        Assert.Equal(backup, outcome.BackupPath);
        var exportDir = Assert.Single(Directory.GetDirectories(_archive, "upgrade_*"));
        Assert.Equal(exportDir, outcome.ExportFolder);
    }

    /// <summary>The catalog vouches for the other day-sums tables, so an import that loses their texts leaves it empty (#14178).</summary>
    [Fact]
    public async Task ImportFailingAtTheUsageTexts_LeavesNoDayTheCatalogVouchesFor()
    {
        var path = Path.Combine(_dir, "sums.duckdb");
        using (var conn = new DuckDBConnection($"Data Source={path}"))
        {
            conn.Open();
            foreach (var sql in ObjectUsageDaySums.TableStatements().Concat(
            [
                "INSERT INTO object_usage_day_catalog VALUES (1, DATE '2026-11-10', 1, 1, 5, NULL, NULL, true)",
                "INSERT INTO object_usage_day_statements (server_id, day, database_name, query_id, executions, text_hash) VALUES (1, DATE '2026-11-10', 'Db', 1, 5, 7)",
                "INSERT INTO object_usage_day_modules (server_id, day, database_name, module_name, executions) VALUES (1, DATE '2026-11-10', 'Db', 'dbo.p', 5)",
                "INSERT INTO object_usage_day_texts VALUES (1, DATE '2026-11-10', 'Db', 1, 7)",
                "INSERT INTO object_usage_text_dim VALUES (7, 'SELECT a FROM dbo.v')",
            ]))
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
        }

        /* The import loads the tables in the order they were created, so an unreadable text file fails it after the catalog is loaded. */
        using var initializer = new DuckDbInitializer(path)
        {
            MoveFileForTests = (source, destination) =>
            {
                File.Move(source, destination);
                if (string.Equals(source, path, StringComparison.Ordinal))
                    File.WriteAllText(Assert.Single(Directory.GetFiles(_archive, "object_usage_text_dim*.parquet", SearchOption.AllDirectories)), "not a parquet file");
            }
        };

        await initializer.MigrateViaParquetAsync(_archive);

        Assert.NotNull(initializer.RebuildOutcome?.ExportFolder);
        using var after = new DuckDBConnection($"Data Source={path}");
        after.Open();
        Assert.Equal(1L, Count(after, "object_usage_day_statements"));
        Assert.Equal(0L, Count(after, "object_usage_text_dim"));
        Assert.Equal(0L, Count(after, "object_usage_day_catalog"));
    }

    private static long Count(DuckDBConnection connection, string table)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT count(*) FROM {table}";
        return (long)cmd.ExecuteScalar()!;
    }

    [Fact]
    public void NoticeText_NamesTheBackupPath_AndTheExportFolderOnlyWhenThereIsOne()
    {
        var withoutFolder = new DatabaseRebuildOutcome(@"C:\data\lite.duckdb.backup_1", null).Describe();
        Assert.Contains(@"C:\data\lite.duckdb.backup_1", withoutFolder);
        Assert.Contains("started without all of its old data", withoutFolder);
        Assert.DoesNotContain("empty", withoutFolder);
        Assert.DoesNotContain("Parquet", withoutFolder);

        var withFolder = new DatabaseRebuildOutcome(@"C:\data\lite.duckdb.backup_1", @"C:\data\archive\upgrade_1").Describe();
        Assert.Contains(@"C:\data\lite.duckdb.backup_1", withFolder);
        Assert.Contains(@"C:\data\archive\upgrade_1", withFolder);
    }

    [Fact]
    public void StartupFailureMessage_AddsTheBackupPath_OnlyWhenARebuildHappened()
    {
        var plain = DatabaseRebuildOutcome.StartupFailureMessage("the file is locked", @"C:\logs\lite.log", null);
        Assert.Contains("the file is locked", plain);
        Assert.Contains(@"C:\logs\lite.log", plain);
        Assert.DoesNotContain("backup_", plain);

        var rebuilt = DatabaseRebuildOutcome.StartupFailureMessage(
            "the file is locked", @"C:\logs\lite.log", new DatabaseRebuildOutcome(@"C:\data\lite.duckdb.backup_1", @"C:\data\archive\upgrade_1"));
        Assert.Contains("the file is locked", rebuilt);
        Assert.Contains(@"C:\data\lite.duckdb.backup_1", rebuilt);
        Assert.Contains(@"C:\data\archive\upgrade_1", rebuilt);
    }
}
