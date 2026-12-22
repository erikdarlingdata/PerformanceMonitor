using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// #11246: the one read of every day file's bounds gives each file the bounds its own read gives: a server with rows in a file, a server with none
    /// (Rows = 0, as the single read gives it), and a path with no file (null).
    /// </summary>
    [Fact]
    public async Task TheOneReadOfTheDayFilesBounds_GivesEachFileItsOwnBounds()
    {
        var store = await StoreForDayCasesAsync();
        var token = TestContext.Current.CancellationToken;
        var paths = QueryStoreDayFiles.CurrentDays(store.ArchivePath!).Select(d => d.Path).ToList();
        Assert.True(paths.Count >= 2, "the store made fewer than two day files");
        var withGone = paths.Append(Path.Combine(QueryStoreDayFiles.FolderFor(store.ArchivePath!), "20200101.gone.v1.parquet")).ToList();

        using var connection = new DuckDBConnection("DataSource=:memory:");
        await connection.OpenAsync(token);
        foreach (var server in new[] { ServerId, OtherServerId, 123456 })
        {
            var oneRead = await QueryStoreDayFiles.ReadBoundsAsync(connection, withGone, server, token);
            var perFile = await QueryStoreDayFiles.ReadBoundsAsync(connection, withGone, server, token, oneRead: false);
            Assert.Equal(perFile, oneRead);
            Assert.Null(oneRead[^1]);
            Assert.All(oneRead.Take(paths.Count), b => Assert.NotNull(b));
            if (server == 123456) Assert.All(oneRead.Take(paths.Count), b => Assert.Equal(new QueryStoreDayFiles.DayBounds(0, null, null, null), b));
        }
    }

    /// <summary>
    /// #11246: a corrupt day file fails the one read of the bounds and costs its own day only: the other files keep their bounds, and the whole read
    /// returns the keyed read's rows with that day read as intervals.
    /// </summary>
    [Fact]
    public async Task ACorruptDayFile_CostsItsOwnDayOnly_AndTheAnswerIsTheKeyedReads()
    {
        var store = await StoreForDayCasesAsync();
        var token = TestContext.Current.CancellationToken;
        var (all, _, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: true);
        var days = QueryStoreDayFiles.CurrentDays(store.ArchivePath!);
        var good = days.Skip(1).Select(d => d.Path).ToList();
        await File.WriteAllTextAsync(days[0].Path, "this is not a parquet file", token);

        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        {
            await connection.OpenAsync(token);
            var bounds = await QueryStoreDayFiles.ReadBoundsAsync(connection, days.Select(d => d.Path).ToList(), ServerId, token);
            Assert.Null(bounds[0]);
            Assert.Equal(await QueryStoreDayFiles.ReadBoundsAsync(connection, good, ServerId, token, oneRead: false), bounds.Skip(1).ToArray());
        }

        var (fromFiles, asIntervals, _) = await ReadByDaysAndByKeyAsync(store, twoWindows: true);
        Assert.Equal(all - 1, fromFiles);
        Assert.True(asIntervals > 0, "the corrupt file's day was not read as intervals");
    }
}
