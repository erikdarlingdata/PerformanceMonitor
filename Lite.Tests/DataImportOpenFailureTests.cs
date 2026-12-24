/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Import Data opens the previous install's <c>monitor.duckdb</c> to flush its hot tables. A file another process holds
/// is a lock, and closing the previous Lite and retrying fixes it, so the import asks. The two known failures no retry
/// can fix, a store written by a DuckDB storage version this build does not read and a corrupt file, must not get that
/// prompt: the import names the real cause, still imports the old archive folder, and says what it copied. A failure
/// no known shape matches gets the prompt, the one remedy a user can try.
/// </summary>
public sealed class DataImportOpenFailureTests : IDisposable
{
    private readonly string _tempRoot;

    public DataImportOpenFailureTests()
    {
        _tempRoot = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempRoot);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempRoot))
            {
                Directory.Delete(_tempRoot, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    [Fact]
    public async Task ACorruptOldStore_FailsTheImportNamingTheCause_AndNeverAsksToRetry()
    {
        var oldInstall = Path.Combine(_tempRoot, "old-install");
        Directory.CreateDirectory(oldInstall);
        /* Bytes that are not a DuckDB file where the previous install's database should be. */
        File.WriteAllBytes(Path.Combine(oldInstall, "monitor.duckdb"), Enumerable.Repeat((byte)0xAB, 8192).ToArray());
        using var current = new DuckDbInitializer(Path.Combine(_tempRoot, "current.duckdb"));
        var import = new DataImportService(current, Path.Combine(_tempRoot, "archive"));
        var retryPrompts = 0;

        var result = await import.RunImportAsync(oldInstall, _ =>
        {
            retryPrompts++;
            return Task.FromResult(false);
        });

        Assert.False(result.Success);
        Assert.Equal(0, retryPrompts);
        Assert.NotNull(result.ErrorMessage);
        /* The message names the file, and the temp folder's own name can hold one of these words ("blocking" holds "lock"). */
        var message = result.ErrorMessage.Replace(_tempRoot, "", StringComparison.OrdinalIgnoreCase);
        Assert.Contains("corrupt", message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("lock", message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("cancel", message, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData("IO Error: Could not set lock on file \"C:/old/monitor.duckdb\": Conflicting lock is held in C:/old/Lite.exe (PID 4242)", DataImportOpenFailure.Locked)]
    [InlineData("The process cannot access the file because it is being used by another process.", DataImportOpenFailure.Locked)]
    [InlineData("IO Error: Trying to read a database file with version number 65, but we can only read version 64.", DataImportOpenFailure.StorageVersion)]
    [InlineData("Serialization Error: Failed to deserialize: unknown field id 7", DataImportOpenFailure.StorageVersion)]
    [InlineData("IO Error: The database file was written with a newer storage version than this build reads.", DataImportOpenFailure.StorageVersion)]
    [InlineData("IO Error: The file \"C:/old/monitor.duckdb\" exists, but it is not a valid DuckDB database file!", DataImportOpenFailure.Corrupt)]
    [InlineData("IO Error: Corrupt database file: computed checksum 1a2b does not match stored checksum 3c4d in block at location 262144", DataImportOpenFailure.Corrupt)]
    [InlineData("IO Error: Cannot open file \"C:/old/monitor.duckdb\": Zugriff verweigert", DataImportOpenFailure.Unknown)]
    public void Classify_TellsALockApartFromTheFailuresNoRetryCanFix(string message, DataImportOpenFailure expected)
    {
        Assert.Equal(expected, DataImportOpenFailureClassifier.Classify(new InvalidOperationException(message)));
    }

    [Fact]
    public void Classify_ReadsAnInnerException()
    {
        var wrapped = new InvalidOperationException("open failed", new IOException("Could not set lock on file: Conflicting lock is held"));

        Assert.Equal(DataImportOpenFailure.Locked, DataImportOpenFailureClassifier.Classify(wrapped));
    }

    /// <summary>
    /// Lite runs on Windows, where DuckDB reports a sharing violation as "Cannot open file ...:" followed by the OS
    /// message in the user's language, with "File is already open in [exe] (PID n)" appended when it can name the holder.
    /// The Win32 sharing-violation (32) and lock-violation (33) codes also arrive as an <see cref="IOException"/>
    /// HResult or an inner <see cref="Win32Exception"/>. Each is a lock, whatever language the OS text is in.
    /// </summary>
    public static TheoryData<string, Exception> WindowsLockShapes() => new()
    {
        { "already open in, behind a localized OS message", new InvalidOperationException("IO Error: Cannot open file \"C:\\old\\monitor.duckdb\": Der Prozess kann nicht auf die Datei zugreifen, da sie von einem anderen Prozess verwendet wird.\r\n\nFile is already open in \nC:\\old\\Lite.exe (PID 4242)") },
        { "IOException with the sharing-violation HResult", new IOException("Cannot open file \"C:\\old\\monitor.duckdb\": Zugriff verweigert", unchecked((int)0x80070020)) },
        { "IOException with the lock-violation HResult", new IOException("Cannot open file \"C:\\old\\monitor.duckdb\": Zugriff verweigert", unchecked((int)0x80070021)) },
        { "inner Win32Exception 32", new InvalidOperationException("open failed", new Win32Exception(32, "Zugriff verweigert")) },
        { "inner Win32Exception 33", new InvalidOperationException("open failed", new Win32Exception(33, "Zugriff verweigert")) },
    };

    [Theory]
    [MemberData(nameof(WindowsLockShapes))]
    public void Classify_ReadsTheWindowsLockShapes(string label, Exception ex)
    {
        var kind = DataImportOpenFailureClassifier.Classify(ex);

        Assert.True(kind == DataImportOpenFailure.Locked, $"{label}: classified as {kind}");
    }

    /// <summary>
    /// When only the old hot database cannot be read, the parquet files already in the old install's archive folder are
    /// still worth importing: the import copies them, refreshes the views, and reports the failure next to the count.
    /// </summary>
    [Fact]
    public async Task AnOldStoreThatCannotBeRead_StillImportsItsArchiveFolder_AndReportsTheFailureWithTheCount()
    {
        var table = ArchiveService.ArchivableTables[0].Table;
        var oldInstall = Path.Combine(_tempRoot, "old-install");
        var oldArchive = Path.Combine(oldInstall, "archive");
        Directory.CreateDirectory(oldArchive);
        File.WriteAllBytes(Path.Combine(oldInstall, "monitor.duckdb"), Enumerable.Repeat((byte)0xAB, 8192).ToArray());
        var currentDir = Path.Combine(_tempRoot, "current");
        var currentArchive = Path.Combine(currentDir, "archive");
        Directory.CreateDirectory(currentArchive);
        using var current = new DuckDbInitializer(Path.Combine(currentDir, "monitor.duckdb"));
        await current.InitializeFromTemplateAsync();
        /* One parquet file in the old install's archive folder, exported from the same table so the refreshed views read it. */
        var oldParquet = Path.Combine(oldArchive, $"20260101_0000_{table}.parquet").Replace("\\", "/");
        using (current.AcquireReadLock())
        using (var connection = current.CreateConnection())
        {
            await connection.OpenAsync();
            using var export = connection.CreateCommand();
            export.CommandText = $"COPY (SELECT * FROM {table} LIMIT 0) TO '{DuckDbInitializer.EscapeSqlPath(oldParquet)}' (FORMAT PARQUET)";
            await export.ExecuteNonQueryAsync();
        }
        var import = new DataImportService(current, currentArchive);
        var retryPrompts = 0;

        var result = await import.RunImportAsync(oldInstall, _ =>
        {
            retryPrompts++;
            return Task.FromResult(false);
        });

        Assert.Equal(0, retryPrompts);
        Assert.Equal(1, result.FilesImported);
        Assert.True(File.Exists(Path.Combine(currentArchive, $"imported_20260101_0000_{table}.parquet")), "the old install's archive file was not copied");
        Assert.False(result.Success);
        Assert.NotNull(result.ErrorMessage);
        Assert.Contains("corrupt", result.ErrorMessage, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("1 parquet file", result.ErrorMessage, StringComparison.Ordinal);
        Assert.Contains("archive folder was imported", result.ErrorMessage, StringComparison.Ordinal);
        Assert.True(result.ViewsRefreshed, "the archive views were rebuilt over the copied file, so the window must re-read the store");
    }

    /// <summary>
    /// A lock and a failure no known shape matches both earn the retry prompt: the previous Lite may still hold the
    /// file, and closing it is the one remedy a user can try. Cancelling at the prompt ends the import before the
    /// archive copy, so nothing is copied and the views are not rebuilt. The open failure is driven through the flush
    /// seam, since a real lock needs a second process and an unknown failure has no file shape to stage.
    /// </summary>
    [Theory]
    [InlineData(DataImportOpenFailure.Locked)]
    [InlineData(DataImportOpenFailure.Unknown)]
    public async Task RunImportAsync_ALockedOrUnknownOpenFailure_AsksToRetry_AndCancelImportsNothing(DataImportOpenFailure failure)
    {
        var oldInstall = Path.Combine(_tempRoot, "old-install");
        var oldArchive = Path.Combine(oldInstall, "archive");
        Directory.CreateDirectory(oldArchive);
        File.WriteAllText(Path.Combine(oldInstall, "monitor.duckdb"), "stands in for the held file");
        File.WriteAllText(Path.Combine(oldArchive, "20260101_0000_wait_stats.parquet"), "must not be copied");
        var currentArchive = Path.Combine(_tempRoot, "archive");
        using var current = new DuckDbInitializer(Path.Combine(_tempRoot, "current.duckdb"));
        var import = new DataImportService(current, currentArchive)
        {
            FlushOldDatabaseForTests = _ => (failure, 0, new IOException("open failed")),
        };
        var retryPrompts = 0;

        var result = await import.RunImportAsync(oldInstall, _ =>
        {
            retryPrompts++;
            return Task.FromResult(false);
        });

        Assert.Equal(1, retryPrompts);
        Assert.False(result.Success);
        Assert.Equal("Import cancelled.", result.ErrorMessage);
        Assert.Equal(0, result.FilesImported);
        Assert.False(result.ViewsRefreshed);
        Assert.False(Directory.Exists(currentArchive), "the archive copy ran after the user cancelled");
    }

    [Theory]
    [InlineData(DataImportOpenFailure.Locked)]
    [InlineData(DataImportOpenFailure.Unknown)]
    public async Task RunImportAsync_ALockedOrUnknownOpenFailure_RetriesTheFlush_WhenTheUserClicksOk(DataImportOpenFailure failure)
    {
        var oldInstall = Path.Combine(_tempRoot, "old-install");
        Directory.CreateDirectory(oldInstall);
        File.WriteAllText(Path.Combine(oldInstall, "monitor.duckdb"), "stands in for the held file");
        using var current = new DuckDbInitializer(Path.Combine(_tempRoot, "current.duckdb"));
        var flushes = 0;
        var import = new DataImportService(current, Path.Combine(_tempRoot, "archive"))
        {
            /* Held on the first open, free on the second: the previous Lite was closed at the prompt. */
            FlushOldDatabaseForTests = _ => ++flushes == 1
                ? (failure, 0, new IOException("open failed"))
                : (DataImportOpenFailure.None, 2, (Exception?)null),
        };
        var retryPrompts = 0;

        var result = await import.RunImportAsync(oldInstall, _ =>
        {
            retryPrompts++;
            return Task.FromResult(true);
        });

        Assert.Equal(1, retryPrompts);
        Assert.Equal(2, flushes);
        Assert.True(result.Success, result.ErrorMessage);
        Assert.Equal(2, result.TablesFlushed);
        Assert.True(result.ViewsRefreshed);
    }

    /// <summary>
    /// The message for a failure no retry can fix is built after the archive copy, so it states what the import did and
    /// did not do: the archive folder was imported, with the count, and the data the old install had not yet archived
    /// was not. It names the cause, carries DuckDB's own text, and never blames a lock.
    /// </summary>
    [Theory]
    [InlineData(DataImportOpenFailure.StorageVersion, "storage version")]
    [InlineData(DataImportOpenFailure.Corrupt, "corrupt")]
    public void UserMessage_SaysTheArchiveWasImported_AndTheUnarchivedDataWasNot(DataImportOpenFailure failure, string cause)
    {
        var text = DataImportOpenFailureClassifier.UserMessage(failure, new InvalidOperationException("duckdb said so"), 3);

        Assert.Contains(cause, text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("archive folder was imported", text, StringComparison.Ordinal);
        Assert.Contains("3 parquet files", text, StringComparison.Ordinal);
        Assert.Contains("had not yet archived was not imported", text, StringComparison.Ordinal);
        Assert.Contains("duckdb said so", text, StringComparison.Ordinal);
        Assert.DoesNotContain("lock", text, StringComparison.OrdinalIgnoreCase);
    }

    [Theory]
    [InlineData(DataImportOpenFailure.StorageVersion)]
    [InlineData(DataImportOpenFailure.Corrupt)]
    public void UserMessage_SaysNothingWasImported_WhenTheArchiveFolderHeldNoFiles(DataImportOpenFailure failure)
    {
        var text = DataImportOpenFailureClassifier.UserMessage(failure, new InvalidOperationException("duckdb said so"), 0);

        Assert.Contains("no parquet files", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("nothing was imported", text, StringComparison.Ordinal);
        Assert.DoesNotContain("was imported:", text, StringComparison.Ordinal);
        Assert.Contains("duckdb said so", text, StringComparison.Ordinal);
        Assert.DoesNotContain("lock", text, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// #7824: DuckDB quotes the database file path in its messages, so a data folder named after a phrase the
    /// classifier looks for must not change the class. The quoted path is not evidence of anything.
    /// </summary>
    [Theory]
    [InlineData("IO Error: Cannot open file \"D:\\storage version backups\\monitor.duckdb\": Zugriff verweigert")]
    [InlineData("IO Error: Cannot open file \"D:\\already open in backups\\monitor.duckdb\": Zugriff verweigert")]
    [InlineData("IO Error: Cannot open file \"D:\\failed to deserialize\\monitor.duckdb\": Zugriff verweigert")]
    [InlineData("IO Error: Cannot open file \"D:\\corrupt database file\\monitor.duckdb\": Zugriff verweigert")]
    public void Classify_IgnoresAPhraseInAQuotedFolderPath(string message)
    {
        Assert.Equal(DataImportOpenFailure.Unknown, DataImportOpenFailureClassifier.Classify(new InvalidOperationException(message)));
    }

    [Fact]
    public void Classify_StillReadsARealStorageMessage_WhenThePathIsQuotedToo()
    {
        var message = "IO Error: Trying to read a database file with version number 65, but we can only read version 64. File \"D:\\backups\\monitor.duckdb\"";

        Assert.Equal(DataImportOpenFailure.StorageVersion, DataImportOpenFailureClassifier.Classify(new InvalidOperationException(message)));
    }

    [Fact]
    public void Classify_ReadsAPhraseOnlyAnInnerExceptionCarries_InAnAggregate()
    {
        var aggregate = new AggregateException("open failed", new InvalidOperationException("first"), new InvalidOperationException("wrapper", new IOException("Failed to deserialize: unknown field id 7")));

        Assert.Equal(DataImportOpenFailure.StorageVersion, DataImportOpenFailureClassifier.Classify(aggregate));
    }

    [Theory]
    [InlineData("IO Error: Cannot open file \"D:\\storage version backups\\monitor.duckdb\": Zugriff verweigert", false)]
    [InlineData("IO Error: Cannot open file \"D:\\failed to deserialize\\monitor.duckdb\": Zugriff verweigert", false)]
    [InlineData("IO Error: Trying to read a database file with version number 65, but we can only read version 64.", true)]
    [InlineData("Serialization Error: Failed to deserialize: unknown field id 7", true)]
    [InlineData("IO Error: The database file was written with a newer storage version than this build reads.", true)]
    public void IsStorageVersionError_ReadsTheMessage_NotTheQuotedPath(string message, bool expected)
    {
        Assert.Equal(expected, DuckDbInitializer.IsStorageVersionError(new InvalidOperationException(message)));
        Assert.Equal(expected, DuckDbInitializer.IsStorageVersionError(new InvalidOperationException("open failed", new IOException(message))));
    }

    [Fact]
    public void IsTransientLockError_IgnoresAPhraseInAQuotedFolderPath()
    {
        Assert.False(DuckDbInitializer.IsTransientLockError(new InvalidOperationException("IO Error: Cannot open file \"D:\\conflicting lock\\monitor.duckdb\": Zugriff verweigert")));
        Assert.True(DuckDbInitializer.IsTransientLockError(new InvalidOperationException("IO Error: Could not set lock on file \"D:\\old\\monitor.duckdb\": Conflicting lock is held")));
    }

    /// <summary>
    /// #12973: a table that cannot be exported and a file that cannot be copied are named in the result and the closing message,
    /// which then does not say the import completed successfully.
    /// </summary>
    [Fact]
    public async Task ATableAndAFileThatFail_AreNamed_AndTheImportDoesNotClaimSuccess()
    {
        var table = ArchiveService.ArchivableTables[0].Table;
        var oldInstall = Path.Combine(_tempRoot, "old-install");
        var oldArchive = Path.Combine(oldInstall, "archive");
        Directory.CreateDirectory(oldArchive);
        /* A view under the table's name whose rows cannot be read: the export of that one table fails. */
        using (var connection = new DuckDB.NET.Data.DuckDBConnection($"Data Source={Path.Combine(oldInstall, "monitor.duckdb")}"))
        {
            connection.Open();
            using var create = connection.CreateCommand();
            create.CommandText = $"CREATE VIEW {table} AS SELECT CAST(t.v AS INTEGER) AS id FROM (VALUES ('not a number')) t(v)";
            create.ExecuteNonQuery();
        }
        var heldName = "20260101_0000_held.parquet";
        File.WriteAllText(Path.Combine(oldArchive, heldName), "held by another process");
        using var current = new DuckDbInitializer(Path.Combine(_tempRoot, "current.duckdb"));
        var import = new DataImportService(current, Path.Combine(_tempRoot, "archive"));

        DataImportService.ImportResult result;
        using (new FileStream(Path.Combine(oldArchive, heldName), FileMode.Open, FileAccess.Read, FileShare.None))
        {
            result = await import.RunImportAsync(oldInstall, _ => Task.FromResult(false));
        }

        Assert.True(result.ViewsRefreshed, result.ErrorMessage);
        Assert.Equal(table, Assert.Single(result.FailedTables));
        Assert.Equal(heldName, Assert.Single(result.FailedFiles));
        var message = DataImportService.ClosingMessage(result);
        Assert.StartsWith("Import finished with problems.", message, StringComparison.Ordinal);
        Assert.Contains(table, message, StringComparison.Ordinal);
        Assert.Contains(heldName, message, StringComparison.Ordinal);
        Assert.StartsWith("Import completed successfully.", DataImportService.ClosingMessage(new DataImportService.ImportResult { Success = true }), StringComparison.Ordinal);
    }

    /// <summary>#12973: at most five names are listed, then how many more there are.</summary>
    [Fact]
    public void ClosingMessage_NamesAtMostFiveFiles_ThenCountsTheRest()
    {
        var files = Enumerable.Range(1, 7).Select(i => $"f{i}.parquet").ToArray();

        var message = DataImportService.ClosingMessage(new DataImportService.ImportResult { Success = true, FailedFiles = files });

        Assert.Contains("f5.parquet and 2 more", message, StringComparison.Ordinal);
        Assert.DoesNotContain("f6.parquet", message, StringComparison.Ordinal);
    }

    /// <summary>#12973: an old database that cannot be opened and an archive file that cannot be copied are both reported.</summary>
    [Fact]
    public async Task AnOldStoreThatCannotBeRead_AlsoNamesTheArchiveFileItCouldNotCopy()
    {
        var oldInstall = Path.Combine(_tempRoot, "old-install");
        var oldArchive = Path.Combine(oldInstall, "archive");
        Directory.CreateDirectory(oldArchive);
        File.WriteAllBytes(Path.Combine(oldInstall, "monitor.duckdb"), Enumerable.Repeat((byte)0xAB, 8192).ToArray());
        var heldName = "20260101_0000_held.parquet";
        File.WriteAllText(Path.Combine(oldArchive, heldName), "held by another process");
        using var current = new DuckDbInitializer(Path.Combine(_tempRoot, "current.duckdb"));
        var import = new DataImportService(current, Path.Combine(_tempRoot, "archive"));

        DataImportService.ImportResult result;
        using (new FileStream(Path.Combine(oldArchive, heldName), FileMode.Open, FileAccess.Read, FileShare.None))
        {
            result = await import.RunImportAsync(oldInstall, _ => Task.FromResult(false));
        }

        Assert.False(result.Success);
        Assert.Contains(heldName, result.ErrorMessage, StringComparison.Ordinal);
        Assert.DoesNotContain("held no parquet files", result.ErrorMessage, StringComparison.Ordinal);
    }
}
