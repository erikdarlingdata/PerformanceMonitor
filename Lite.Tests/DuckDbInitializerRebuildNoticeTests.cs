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

    /// <summary>An import that fails at one table must leave none of the tables loaded before it (#14178).</summary>
    [Fact]
    public async Task ImportFailingAtOneTable_LeavesNoneOfTheOthers()
    {
        var path = Path.Combine(_dir, "sums.duckdb");
        using (var conn = new DuckDBConnection($"Data Source={path}"))
        {
            conn.Open();
            foreach (var sql in new[]
            {
                "CREATE TABLE object_usage_day_catalog (server_id INTEGER, day DATE)",
                "CREATE TABLE object_usage_text_dim (text_hash UBIGINT, query_text VARCHAR)",
                "INSERT INTO object_usage_day_catalog VALUES (1, DATE '2026-11-10')",
                "INSERT INTO object_usage_text_dim VALUES (7, 'SELECT a FROM dbo.v')",
            })
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }
        }

        /* The import loads the text table after the catalog, so an unreadable text file fails it partway. */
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
        using var present = after.CreateCommand();
        present.CommandText = "SELECT count(*) FROM duckdb_tables() WHERE table_name IN ('object_usage_day_catalog', 'object_usage_text_dim')";
        Assert.Equal(0L, (long)present.ExecuteScalar()!);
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
