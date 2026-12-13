/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: each per-day text statement of the Query Store reads names only the archive files whose collection_time range can hold the
/// day, in place of <c>v_query_store_stats</c>, which opens every archive file's footer for every statement. The rows must be the
/// view's rows, and a rewritten or deleted file must change the next read.
/// </summary>
public sealed class QueryStoreTextFilePruningTests : IDisposable
{
    private const int ServerId = 7;
    private const string View = "v_query_store_stats";
    private static readonly DateTime Day18 = new(2026, 11, 18, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day19 = new(2026, 11, 19, 23, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day20 = new(2026, 11, 20, 1, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day21 = new(2026, 11, 21, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day22 = new(2026, 11, 22, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day23 = new(2026, 11, 23, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day25 = new(2026, 11, 25, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Day26 = new(2026, 11, 26, 8, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsTextFiles_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        QueryStoreTextFiles.Recorder.Value = null;
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    private static string Row(long id, DateTime collected, string? text) => string.Create(CultureInfo.InvariantCulture,
        $"({id}, {Ts(collected)}, {ServerId}, 'S', 'Db1', {id}, {id}, 'Regular', {Ts(collected.AddHours(-1))}, {Ts(collected)}, {Ts(collected.AddHours(1))}, 1, " +
        $"{(text is null ? "NULL" : "'" + text + "'")}, '0xH{id}', 10, 1000, 2000, 10, '0xP{id}', false, 0)");

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
        "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES ";

    private void Exec(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private string FilePath(string name) => Path.Combine(_duckDb!.ArchivePath, name + "_query_store_stats.parquet").Replace('\\', '/');

    /// <summary>Writes one archive file holding the given rows (the hot table is left empty).</summary>
    private void WriteFile(string name, params string[] rows)
    {
        if (File.Exists(FilePath(name))) File.Delete(FilePath(name));
        Exec("DELETE FROM query_store_stats");
        Exec(InsertHead + string.Join(", ", rows));
        Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{FilePath(name)}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec("DELETE FROM query_store_stats");
    }

    /// <summary>
    /// Files: A (named for the 18th, holds the 18th), B (named for the 20th, holds the 19th at 23:00 and the 20th), C (the 21st), D (the 25th).
    /// Hot: row 5 (the 22nd, text), row 6 (the 21st, no text, and the same key archived in C with a text), row 7 (the 23rd, no text, nowhere else).
    /// </summary>
    private async Task SeedAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);

        WriteFile("20261118_2300", Row(1, Day18, "text one"));
        WriteFile("20261120_2300", Row(2, Day19, "text two, a day before its file's name"), Row(3, Day20, "text three"));
        WriteFile("20261121_2300", Row(4, Day21, "text four"), Row(6, Day21.AddHours(1), "text six, archived"));
        WriteFile("20261125_2300", Row(8, Day25, "text eight"));
        Exec(InsertHead + string.Join(", ", Row(5, Day22, "text five, hot"), Row(6, Day21.AddHours(1), null), Row(7, Day23, null)));
        await _duckDb.CreateArchiveViewsAsync();
    }

    private static readonly (long, DateTime)[] AllKeys =
    [
        (1, Day18), (2, Day19), (3, Day20), (4, Day21), (5, Day22), (6, Day21.AddHours(1)), (7, Day23), (8, Day25), (99, Day22),
    ];

    private static List<KeyValuePair<(long, DateTime), string?>> Sorted(Dictionary<(long CollectionId, DateTime CollectionTime), string?> texts) =>
        texts.OrderBy(kv => kv.Key.CollectionId).Select(kv => KeyValuePair.Create((kv.Key.CollectionId, kv.Key.CollectionTime), kv.Value)).ToList();

    [Fact]
    public async Task ByKeyAndWindowReads_ReturnTheViewsRows_PerFileList()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        var viaView = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, AllKeys, View);
        var viaFiles = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, AllKeys, View, _duckDb);

        Assert.Equal(8, viaView.Count);
        Assert.Equal("text six, archived", viaView[(6, Day21.AddHours(1))]);
        Assert.Null(viaView[(7, Day23)]);
        Assert.Equal(Sorted(viaView), Sorted(viaFiles));

        /* The window read: a text in the file named for the 20th that was collected on the 19th, one only the hot table has, a key with none. */
        foreach (var queryId in new long[] { 1, 2, 3, 4, 5, 6, 7, 8, 99 })
        {
            var start = new DateTime(2026, 11, 17, 0, 0, 0, DateTimeKind.Utc);
            var end = new DateTime(2026, 11, 26, 0, 0, 0, DateTimeKind.Utc);
            Assert.Equal(
                await LocalDataService.ReadQueryStoreWindowTextAsync(connection, ServerId, "Db1", queryId, start, end),
                await LocalDataService.ReadQueryStoreWindowTextAsync(connection, ServerId, "Db1", queryId, start, end, _duckDb));
        }

        /* A window that starts at the exact instant a row was collected leaves it out (the start is exclusive), in both. */
        Assert.Null(await LocalDataService.ReadQueryStoreWindowTextAsync(connection, ServerId, "Db1", 2, Day19, Day22, _duckDb));
        Assert.Null(await LocalDataService.ReadQueryStoreWindowTextAsync(connection, ServerId, "Db1", 2, Day19, Day22));
    }

    [Fact]
    public async Task ADaysStatement_NamesOnlyTheFilesThatCanHoldTheDay()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();
        var seen = new List<string>();
        QueryStoreTextFiles.Recorder.Value = seen;

        /* Row 2 was collected on the 19th and lives in the file named for the 20th. Only that file can hold it. */
        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, [(2L, Day19)], View, _duckDb);
        Assert.Equal("text two, a day before its file's name", Assert.Single(texts).Value);
        var archiveStatement = Assert.Single(seen, s => s.Contains("read_parquet", StringComparison.Ordinal));
        Assert.Contains("20261120_2300_query_store_stats.parquet", archiveStatement);
        Assert.DoesNotContain("20261118_2300", archiveStatement);
        Assert.DoesNotContain("20261121_2300", archiveStatement);
        Assert.DoesNotContain("20261125_2300", archiveStatement);
        /* The view's other half, the hot table, is part of every statement: it is the first one the hot-first read ran. */
        Assert.All(seen, s => Assert.DoesNotContain(View, s, StringComparison.Ordinal));

        /* A day with no archive file reads the hot table alone. */
        seen.Clear();
        var hotOnly = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, [(7L, Day23)], View, _duckDb);
        Assert.Null(Assert.Single(hotOnly).Value);
        Assert.DoesNotContain(seen, s => s.Contains("read_parquet", StringComparison.Ordinal));
        Assert.Contains(seen, s => s.Contains("vh_query_store_stats", StringComparison.Ordinal));

        /* The window read's day statements: the 21st names the file of the 21st and no other. */
        seen.Clear();
        var window = await LocalDataService.ReadQueryStoreWindowTextAsync(
            connection, ServerId, "Db1", 4, Day21.AddHours(-2), Day21.AddHours(2), _duckDb);
        Assert.Equal("text four", window);
        var windowStatement = Assert.Single(seen, s => s.Contains("read_parquet", StringComparison.Ordinal));
        Assert.Contains("20261121_2300_query_store_stats.parquet", windowStatement);
        Assert.DoesNotContain("20261120_2300", windowStatement);
        Assert.DoesNotContain("20261125_2300", windowStatement);
    }

    [Fact]
    public async Task ARewrittenFile_IsReadWithItsNewRange_AndADeletedFileIsNotRead()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        /* The file named for the 25th holds the 25th: the 26th has no file, so the row asked for there is not found. */
        var before = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, [(9L, Day26)], View, _duckDb);
        Assert.Empty(before);

        /* The same file, rewritten with a row of the 26th. The next read reads its range afresh, not the one it kept. */
        WriteFile("20261125_2300", Row(8, Day25, "text eight"), Row(9, Day26, "text nine, a new day"));
        File.SetLastWriteTimeUtc(FilePath("20261125_2300"), DateTime.UtcNow.AddMinutes(1));
        var seen = new List<string>();
        QueryStoreTextFiles.Recorder.Value = seen;
        var after = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, [(9L, Day26)], View, _duckDb);
        Assert.Equal("text nine, a new day", Assert.Single(after).Value);
        Assert.Contains(seen, s => s.Contains("20261125_2300_query_store_stats.parquet", StringComparison.Ordinal));

        /* A deleted file leaves the listing: the next read works, and finds what the view finds. */
        File.Delete(FilePath("20261121_2300"));
        var keys = AllKeys.Append((9, Day26)).ToArray();
        var viaView = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View);
        var viaFiles = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View, _duckDb);
        Assert.False(viaFiles.ContainsKey((4, Day21)));
        Assert.Equal(Sorted(viaView), Sorted(viaFiles));
    }
}
