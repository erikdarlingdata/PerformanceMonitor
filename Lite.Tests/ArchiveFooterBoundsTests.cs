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
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245 part 2: the first Query Store read after a Lite start ran one statement per derived file for its bounds, each scanning the
/// file's <c>min_let</c> and <c>max_let</c> for NULLs, and one span statement over every archive file. Both now read the files' footers:
/// the bounds in one statement for every file not kept, the span in one statement. These tests hold that the answers are the scans'
/// answers, that a rewritten file reads fresh, and that a deleted file is gone.
/// </summary>
public sealed class ArchiveFooterBoundsTests : IDisposable
{
    private static readonly DateTime Base = new(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);

    public ArchiveFooterBoundsTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static string Ts(int minutes) => $"TIMESTAMP '{Base.AddMinutes(minutes):yyyy-MM-dd HH:mm:ss.ffffff}'";

    private static DuckDBConnection Open()
    {
        var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        return connection;
    }

    private static void Run(DuckDBConnection connection, string sql)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>A derived-shaped file: <paramref name="rows"/> rows whose bounds are offset by <paramref name="shift"/> minutes, a NULL
    /// <c>min_let</c> on every <paramref name="nullMinLetEvery"/>th row and a NULL <c>max_let</c> on every <paramref name="nullMaxLetEvery"/>th (0 for none).</summary>
    private string WriteDerived(string name, int rows, int shift, int nullMinLetEvery = 0, int nullMaxLetEvery = 0, int rowGroup = 122_880)
    {
        var path = Path.Combine(_dir, name).Replace('\\', '/');
        using var connection = Open();
        Run(connection, $@"COPY (SELECT {Ts(shift)} + to_minutes(r) AS first_ct, {Ts(shift)} + to_minutes(r + 5) AS collection_time,
    CASE WHEN {nullMinLetEvery} > 0 AND r % {nullMinLetEvery} = 0 THEN NULL ELSE {Ts(shift)} + to_minutes(r - 3) END AS min_let,
    CASE WHEN {nullMaxLetEvery} > 0 AND r % {nullMaxLetEvery} = 0 THEN NULL ELSE {Ts(shift)} + to_minutes(r + 4) END AS max_let
    FROM range(0, {rows}) AS t(r)) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET, ROW_GROUP_SIZE {rowGroup})");
        return path;
    }

    /// <summary>The bounds as the scan before this change read them, one file at a time.</summary>
    private static QueryStoreReducedSource.DerivedBounds Scanned(string path)
    {
        using var connection = Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"SELECT min(first_ct), max(collection_time), min(min_let), coalesce(bool_or(min_let IS NULL), false),
    max(max_let), coalesce(bool_or(max_let IS NULL), false) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path)}')";
        using var reader = cmd.ExecuteReader();
        reader.Read();
        DateTime? At(int i) => reader.IsDBNull(i) ? null : Convert.ToDateTime(reader.GetValue(i), CultureInfo.InvariantCulture);
        return new QueryStoreReducedSource.DerivedBounds(At(0), At(1), At(2), reader.GetBoolean(3), At(4), reader.GetBoolean(5));
    }

    private static async Task<Dictionary<string, QueryStoreReducedSource.DerivedBounds>> BoundsAsync(
        IReadOnlyList<string> paths, QueryStoreReducedSource.Kind kind = QueryStoreReducedSource.Kind.RecentPlans)
    {
        using var connection = Open();
        return await QueryStoreReducedSource.BoundsForAsync(connection, paths, kind, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task TheBoundsOfManyFiles_AreTheScansAnswers_InOneStatement_AndAreKeptForTheNextRead()
    {
        var files = new List<string>
        {
            WriteDerived("a_plain.parquet", 50, 0),
            WriteDerived("b_nullminlet.parquet", 50, 1000, nullMinLetEvery: 7),
            WriteDerived("c_nullmaxlet.parquet", 50, 2000, nullMaxLetEvery: 9),
            WriteDerived("d_bothnull.parquet", 40, 3000, nullMinLetEvery: 1, nullMaxLetEvery: 1),
            WriteDerived("e_manygroups.parquet", 300, 4000, nullMinLetEvery: 120, rowGroup: 100),
            WriteDerived("f_onerow.parquet", 1, 5000),
            WriteDerived("g_norows.parquet", 0, 6000),
        };

        var tally = QueryStoreReducedSource.TallyForTests();
        var first = await BoundsAsync(files);
        var statements = tally.BoundsStatements;
        Assert.Equal(files.Count, first.Count);
        foreach (var file in files) Assert.Equal(Scanned(file), first[file]);

        /* One statement for every file the footers answer. The file with no row has no statistic, so the scan reads it. */
        Assert.Equal(2, statements);
        Assert.True(first[files[1]].AnyNullMinLet);
        Assert.False(first[files[1]].AnyNullMaxLet);
        Assert.True(first[files[3]].AnyNullMinLet && first[files[3]].AnyNullMaxLet && first[files[3]].MinMinLet is null);

        /* The next read in this process reads nothing. */
        var again = await BoundsAsync(files);
        Assert.Equal(statements, tally.BoundsStatements);
        foreach (var file in files) Assert.Equal(first[file], again[file]);
    }

    [Fact]
    public async Task ARewrittenFile_ReadsItsNewBounds()
    {
        var file = WriteDerived("rewrite.parquet", 20, 0);
        var other = WriteDerived("rewrite_other.parquet", 20, 500);
        var before = (await BoundsAsync([file, other]))[file];
        Assert.Equal(Scanned(file), before);

        /* The same path, newer rows, and a write time that is certainly later. */
        File.Delete(file);
        WriteDerived("rewrite.parquet", 90, 20_000, nullMinLetEvery: 5);
        File.SetLastWriteTimeUtc(file, File.GetLastWriteTimeUtc(file).AddMinutes(2));

        var tally = QueryStoreReducedSource.TallyForTests();
        var after = await BoundsAsync([file, other]);
        Assert.NotEqual(before, after[file]);
        Assert.Equal(Scanned(file), after[file]);
        Assert.True(after[file].AnyNullMinLet);
        Assert.Equal(1, tally.BoundsStatements);
    }

    [Fact]
    public async Task ADeletedFile_IsGoneFromTheBounds_AndTheOthersAreStillKept()
    {
        var keep = WriteDerived("gone_keep.parquet", 20, 0);
        var drop = WriteDerived("gone_drop.parquet", 20, 500);
        Assert.Equal(2, (await BoundsAsync([keep, drop])).Count);

        File.Delete(drop);
        var tally = QueryStoreReducedSource.TallyForTests();
        var after = await BoundsAsync([keep]);
        Assert.Single(after);
        Assert.False(after.ContainsKey(drop));
        Assert.Equal(0, tally.BoundsStatements);
    }

    [Fact]
    public async Task NoFiles_HaveNoBounds_AndRunNoStatement()
    {
        var tally = QueryStoreReducedSource.TallyForTests();
        Assert.Empty(await BoundsAsync([]));
        Assert.Equal(0, tally.BoundsStatements);
    }

    [Fact]
    public async Task TheCostReadsBounds_StayOverRegularRows()
    {
        var path = Path.Combine(_dir, "cost.parquet").Replace('\\', '/');
        using (var connection = Open())
        {
            Run(connection, $@"COPY (SELECT {Ts(0)} AS first_ct, {Ts(10)} AS collection_time, {Ts(-5)} AS min_let, {Ts(9)} AS max_let, 'Regular' AS execution_type_desc
    UNION ALL SELECT {Ts(-100)}, {Ts(200)}, NULL, {Ts(150)}, 'Aborted') TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)");
        }

        var cost = (await BoundsAsync([path], QueryStoreReducedSource.Kind.PlanRegressionCost))[path];
        var all = (await BoundsAsync([path], QueryStoreReducedSource.Kind.RecentPlans))[path];
        Assert.Equal(Base, cost.MinFirstCt);
        Assert.False(cost.AnyNullMinLet);
        Assert.Equal(Base.AddMinutes(-100), all.MinFirstCt);
        Assert.True(all.AnyNullMinLet);
    }

    /// <summary>The span the archive statement read: every file's rows, scanned.</summary>
    private static ArchiveSpan ScannedSpan(string archive, string table, string column)
    {
        using var connection = Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT MIN({column}), MAX({column}) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(archive.Replace('\\', '/'))}/*_{table}.parquet', union_by_name=true)";
        using var reader = cmd.ExecuteReader();
        reader.Read();
        return new ArchiveSpan(reader.IsDBNull(0) ? null : reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1));
    }

    [Theory]
    [InlineData("none")]
    [InlineData("one file")]
    [InlineData("two files")]
    [InlineData("a file with NULL times")]
    [InlineData("a file whose times are all NULL")]
    [InlineData("a file with no rows")]
    public async Task TheArchiveSpan_FromTheFooters_IsTheScansAnswer(string shape)
    {
        var store = new DuckDbInitializer(Path.Combine(_dir, "span_" + Guid.NewGuid().ToString("N")[..6] + ".duckdb"));
        try
        {
            await store.InitializeFromTemplateAsync();
            var archive = store.ArchivePath;
            Directory.CreateDirectory(archive);
            void File1(string name, string select)
            {
                using var connection = Open();
                Run(connection, $"COPY ({select}) TO '{DuckDbInitializer.EscapeSqlPath(Path.Combine(archive, name).Replace('\\', '/'))}' (FORMAT PARQUET, ROW_GROUP_SIZE 100)");
            }

            switch (shape)
            {
                case "one file":
                    File1("20260101_query_store_stats.parquet", $"SELECT {Ts(0)} + to_minutes(r) AS collection_time FROM range(0, 30) AS t(r)");
                    break;
                case "two files":
                    File1("20260101_query_store_stats.parquet", $"SELECT {Ts(0)} + to_minutes(r) AS collection_time FROM range(0, 300) AS t(r)");
                    File1("20260102_query_store_stats.parquet", $"SELECT {Ts(5000)} + to_minutes(r) AS collection_time FROM range(0, 30) AS t(r)");
                    break;
                case "a file with NULL times":
                    File1("20260101_query_store_stats.parquet", $"SELECT CASE WHEN r % 3 = 0 THEN NULL ELSE {Ts(0)} + to_minutes(r) END AS collection_time FROM range(0, 250) AS t(r)");
                    break;
                case "a file whose times are all NULL":
                    File1("20260101_query_store_stats.parquet", "SELECT CAST(NULL AS TIMESTAMP) AS collection_time FROM range(0, 10) AS t(r)");
                    File1("20260102_query_store_stats.parquet", $"SELECT {Ts(10)} + to_minutes(r) AS collection_time FROM range(0, 5) AS t(r)");
                    break;
                case "a file with no rows":
                    File1("20260101_query_store_stats.parquet", $"SELECT {Ts(0)} AS collection_time WHERE false");
                    break;
            }

            await store.CreateArchiveViewsAsync();
            var span = await store.GetArchiveSpanAsync("query_store_stats", "collection_time", TestContext.Current.CancellationToken);
            Assert.NotNull(span);
            if (shape == "none")
            {
                Assert.Equal(new ArchiveSpan(null, null), span);
            }
            else
            {
                Assert.Equal(ScannedSpan(archive, "query_store_stats", "collection_time"), span);
            }
        }
        finally
        {
            store.Dispose();
        }
    }
}
