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
/// #11245: each per-day text statement of the Query Store reads names only the archive files that hold the day's rows, in place of <c>v_query_store_stats</c>, which binds every archive file for every statement. The rows must be the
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
        WriteFile("20261120_2300", Row(2, Day19, "text two, a day before the file name"), Row(3, Day20, "text three"));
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

    private static bool IsLocate(string sql) => sql.Contains("SELECT DISTINCT filename", StringComparison.Ordinal);

    private static IEnumerable<string> TextStatements(IEnumerable<string> recorded) => recorded.Where(s => !IsLocate(s));

    [Fact]
    public async Task ByKeyReads_ReturnTheViewsRows_FromTheLocatedFiles()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        var viaView = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, AllKeys, View);
        var viaFiles = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, AllKeys, View, _duckDb);

        Assert.Equal(8, viaView.Count);
        Assert.Equal("text six, archived", viaView[(6, Day21.AddHours(1))]);
        Assert.Null(viaView[(7, Day23)]);
        Assert.Equal(Sorted(viaView), Sorted(viaFiles));
    }

    [Fact]
    public async Task ADaysStatement_NamesOnlyTheFilesThatHoldItsRows()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();
        var seen = new List<string>();
        QueryStoreTextFiles.Recorder.Value = seen;

        /* Row 2 was collected on the 19th and lives in the file named for the 20th. Only that file can hold it. Rows 6 and 7 are in the
           hot table with no text, so with row 2 they make the 3 slices the files path starts at. */
        var keys = new (long, DateTime)[] { (2L, Day19), (6L, Day21.AddHours(1)), (7L, Day23) };
        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View, _duckDb);
        Assert.Equal("text two, a day before the file name", texts[(2, Day19)]);
        Assert.Equal("text six, archived", texts[(6, Day21.AddHours(1))]);
        Assert.Equal(1, seen.Count(IsLocate));
        var archiveStatement = Assert.Single(TextStatements(seen), s => s.Contains("20261120_2300_query_store_stats.parquet", StringComparison.Ordinal));
        Assert.DoesNotContain("20261118_2300", archiveStatement);
        Assert.DoesNotContain("20261121_2300", archiveStatement);
        Assert.DoesNotContain("20261125_2300", archiveStatement);
        /* The view's other half, the hot table, is part of every statement: it is the first one the hot-first read ran. */
        Assert.All(seen, s => Assert.DoesNotContain(View, s, StringComparison.Ordinal));

        /* A day with no archive file reads the hot table alone. */
        var dayOfRow7 = TextStatements(seen).Where(s => s.Contains("IN (7)", StringComparison.Ordinal)).ToList();
        Assert.NotEmpty(dayOfRow7);
        Assert.All(dayOfRow7, s => Assert.DoesNotContain("read_parquet", s, StringComparison.Ordinal));
        Assert.All(dayOfRow7, s => Assert.Contains("vh_query_store_stats", s, StringComparison.Ordinal));
    }

    /// <summary>
    /// #13809: each slice gets the files that hold its own rows, and the locate's scan reads no row data of a file outside the slices' time range.
    /// </summary>
    [Fact]
    public async Task TheLocate_GivesEachSliceItsFiles_AndReadsNoRowsOutsideTheRange()
    {
        await SeedAsync();
        /* The data pages of the files of the 18th and the 25th are destroyed and their footers kept, so decoding a row of either throws. */
        DestroyDataPages(FilePath("20261118_2300"));
        DestroyDataPages(FilePath("20261125_2300"));
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        /* Row 4 is asked of the 20th's slice but was collected on the 21st, so no slice holds it. Row 5 is hot only. */
        var located = await QueryStoreTextFiles.LocateAsync(connection, _duckDb!, ServerId,
        [
            (Day19, Day19, new long[] { 2 }),
            (Day20, Day20, new long[] { 3, 4 }),
            (Day22, Day22, new long[] { 5 }),
        ]);

        var fileB = FilePath("20261120_2300");
        Assert.Equal(fileB, Assert.Single(located[0]), ignoreCase: true);
        Assert.Equal(fileB, Assert.Single(located[1]), ignoreCase: true);
        Assert.Empty(located[2]);
    }

    /// <summary>Overwrites everything between a Parquet file's leading magic and its footer.</summary>
    private static void DestroyDataPages(string path)
    {
        var bytes = File.ReadAllBytes(path);
        var footerStart = bytes.Length - 8 - BitConverter.ToInt32(bytes, bytes.Length - 8);
        Array.Fill(bytes, (byte)0xFF, 4, footerStart - 4);
        File.WriteAllBytes(path, bytes);
    }

    /// <summary>The locate is one more statement over the archive, so fewer than 3 slices read the view and never run it.</summary>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(2, 0)]
    [InlineData(3, 1)]
    public async Task TheLocate_RunsOnlyFromThreeSlices(int days, int locates)
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();
        var seen = new List<string>();
        QueryStoreTextFiles.Recorder.Value = seen;

        /* Rows 1 to 4 are archived only, one UTC day each. */
        var keys = new (long, DateTime)[] { (1L, Day18), (2L, Day19), (3L, Day20), (4L, Day21) }.Take(days).ToArray();
        var viaFiles = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View, _duckDb);
        var viaView = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View);

        Assert.Equal(days, viaFiles.Count);
        Assert.Equal(Sorted(viaView), Sorted(viaFiles));
        Assert.Equal(locates, seen.Count(IsLocate));
    }

    /// <summary>
    /// A read given a store and a relation that is not the view (the regressions read passes a cut file list from <c>plan.SourceFor</c>, #7256) reads that
    /// relation's rows only. The located files would add rows the window's relation does not hold.
    /// </summary>
    [Fact]
    public async Task ARelationThatIsNotTheView_IsReadAsItIs_NeverLocated()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();
        var seen = new List<string>();
        QueryStoreTextFiles.Recorder.Value = seen;

        /* The window's relation holds the hot source and the file named for the 20th only. Rows 2 and 3 live in that file, row 1 in the file
           named for the 18th. Three days make the 3 slices at which the locate would run for the view. */
        var cutRelation = QueryStoreTextFiles.SourceFor(LiteTextDimensions.HotSource("query_store_stats"), [FilePath("20261120_2300")]);
        var keys = new (long, DateTime)[] { (1L, Day18), (2L, Day19), (3L, Day20) };
        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, cutRelation, _duckDb);

        Assert.Equal("text two, a day before the file name", texts[(2, Day19)]);
        Assert.Equal("text three", texts[(3, Day20)]);
        Assert.False(texts.ContainsKey((1, Day18)));
        Assert.DoesNotContain(seen, IsLocate);
        Assert.DoesNotContain(TextStatements(seen), s => s.Contains("20261118_2300", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ARewrittenFile_IsSeenByTheNextRead_AndADeletedFileIsNotRead()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        /* The file named for the 25th holds the 25th: the 26th has no file, so the row asked for there is not found. */
        var keys = new (long, DateTime)[] { (9L, Day26), (1L, Day18), (3L, Day20) };
        var before = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View, _duckDb);
        Assert.False(before.ContainsKey((9, Day26)));

        /* The same file, rewritten with a row of the 26th: the next read locates the row in it. */
        WriteFile("20261125_2300", Row(8, Day25, "text eight"), Row(9, Day26, "text nine, a new day"));
        File.SetLastWriteTimeUtc(FilePath("20261125_2300"), DateTime.UtcNow.AddMinutes(1));
        var seen = new List<string>();
        QueryStoreTextFiles.Recorder.Value = seen;
        var after = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, keys, View, _duckDb);
        Assert.Equal("text nine, a new day", after[(9, Day26)]);
        Assert.Contains(TextStatements(seen), s => s.Contains("20261125_2300_query_store_stats.parquet", StringComparison.Ordinal));

        /* A deleted file leaves the listing: the next read works, and finds what the view finds. */
        File.Delete(FilePath("20261121_2300"));
        var allKeys = AllKeys.Append((9, Day26)).ToArray();
        var viaView = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, allKeys, View);
        var viaFiles = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, allKeys, View, _duckDb);
        Assert.False(viaFiles.ContainsKey((4, Day21)));
        Assert.Equal(Sorted(viaView), Sorted(viaFiles));
    }
}
