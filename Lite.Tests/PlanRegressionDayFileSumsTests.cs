using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// Writes a day file of the shape <c>QueryStoreDayFiles.BuildCopySql</c> writes, for two servers, from synthetic rows: each plan key of <paramref name="keys"/>
    /// is in the file when its hash for the <paramref name="seed"/> is under <paramref name="percent"/>. The DOUBLE columns hold values no binary fraction
    /// holds exactly, so their sums depend on the order the rows are added in. A key's NULLs (query hash, plan id, role, and some sums) are the same in every
    /// file, as the key is the same.
    /// </summary>
    internal static void WriteSyntheticDayFile(DuckDBConnection connection, string path, int seed, int keys, int percent)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"COPY (
SELECT s.server_id,
       'Db' || (k % 5) AS database_name,
       (k // 5)::BIGINT AS query_id,
       CASE WHEN k % 17 = 0 THEN NULL ELSE '0xH' || (k % 7) END AS query_hash,
       CASE WHEN k % 23 = 0 THEN NULL ELSE (k % 4)::BIGINT END AS plan_id,
       CASE WHEN k % 11 = 0 THEN NULL WHEN k % 2 = 0 THEN 'PRIMARY' ELSE 'SECONDARY' END AS replica_role,
       '0xP' || (k % 3) AS query_plan_hash,
       CASE WHEN h % 50 = 0 THEN NULL ELSE (h % 1000)::BIGINT END AS execs,
       CASE WHEN h % 61 = 0 THEN NULL ELSE ((h % 1000003) / 7.0) * 1.0000003 END AS cpu_num,
       ((h % 999983) / 3.0) * 0.9999997 AS dur_num,
       TIMESTAMP '2026-01-01 00:00:00' + to_seconds((h % 1000000)::BIGINT) AS last_exec,
       CASE WHEN h % 13 = 0 THEN NULL ELSE h % 2 = 0 END AS forced,
       CASE WHEN h % 19 = 0 THEN NULL ELSE (h % 5)::BIGINT END AS fail,
       CASE WHEN h % 29 = 0 THEN NULL ELSE (h % 100000)::BIGINT END AS text_id,
       (h % 3)::BIGINT AS rc_count,
       (1 + h % 3)::BIGINT AS n,
       CASE WHEN h % 7 = 0 THEN NULL ELSE ((h % 777767) / 11.0) * 1.0000001 END AS rc_num,
       TIMESTAMP '2026-01-01 00:00:00' AS min_let,
       TIMESTAMP '2026-01-02 00:00:00' AS max_let,
       TIMESTAMP '2026-01-02 00:00:00' AS max_ct
FROM (SELECT k::BIGINT AS k FROM range({keys}) t(k)) a
CROSS JOIN (VALUES ({ServerId}), ({OtherServerId})) s(server_id)
CROSS JOIN LATERAL (SELECT hash(a.k, s.server_id, {seed}) AS h)
WHERE h % 100 < {percent}
) TO '{DuckDbInitializer.EscapeSqlPath(path.Replace("\\", "/"))}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)";
        cmd.ExecuteNonQuery();
    }

    /// <summary>
    /// #11246: the one read of the day files' rows gives each window exactly the rows the read of each file by itself, merged in day order, gives: the same
    /// keys with the same sums, the DOUBLE sums to the last bit, the NULLs of the key and of the sums, and the replica scope filter. The files are served
    /// to the first window only, the second only and both, and a server with no row in a file has none.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheOneReadOfTheDayFilesRows_EqualsTheMergeOfEachFilesRows(bool replicaScope)
    {
        var token = TestContext.Current.CancellationToken;
        var folder = Path.Combine(_tempDir, "synthetic_days");
        Directory.CreateDirectory(folder);
        using var connection = new DuckDBConnection("DataSource=:memory:");
        await connection.OpenAsync(token);
        var served = new[] { new[] { true, true }, new[] { true, true }, new[] { true, false }, new[] { false, true }, new[] { true, true }, new[] { true, true }, new[] { true, false } };
        var files = new List<(string Path, bool[] Served)>();
        for (var i = 0; i < served.Length; i++)
        {
            /* The file names sort in day order, as the day files' names do. */
            var path = Path.Combine(folder, $"2026010{i + 1}.hash{i}.v1.parquet");
            WriteSyntheticDayFile(connection, path, seed: i, keys: 30000, percent: i == 3 ? 5 : 60);
            files.Add((path, served[i]));
        }

        var context = Context(Now);
        if (replicaScope) context.SecondaryReplicaDatabases = new HashSet<string> { "Db2" };
        var store = await NewStoreAsync();
        var strings = DuckDbFactCollector.PlanRegressionStore.State(store);

        var expected = new[]
        {
            new Dictionary<(string, long, string?, long?, string?, string?), DuckDbFactCollector.BucketPartial>(),
            new Dictionary<(string, long, string?, long?, string?, string?), DuckDbFactCollector.BucketPartial>(),
        };
        foreach (var (path, windows) in files)
        {
            var rows = await DuckDbFactCollector.ReadDayFileRowsAsync(connection, path, context, strings, token);
            Assert.NotNull(rows);
            for (var win = 0; win < 2; win++)
            {
                if (windows[win]) DuckDbFactCollector.MergeInto(expected[win], rows);
            }
        }

        var actual = await DuckDbFactCollector.ReadDayFileSumsAsync(connection, files, context, strings, token);

        Assert.NotEmpty(expected[0]);
        Assert.NotEmpty(expected[1]);
        Assert.Contains(expected[0].Values, p => p.QueryHash is null);
        Assert.Contains(expected[0].Values, p => p.Execs is null || p.CpuNum is null || p.RcNum is null);
        Assert.Equal(expected[0], actual[0]);
        Assert.Equal(expected[1], actual[1]);
    }

    /// <summary>
    /// #11246: the pair's and each single window's rows are the same from the one read of the day files and from the read of each file, and are the keyed
    /// read's: a day served to one window and read as intervals for the other, two servers, a NULL in the key, a replica scope filter, and a day file
    /// deleted after the listing.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task TheReadByDay_ReturnsTheSameRows_FromTheOneReadAndFromEachFile(bool replicaScope, bool deleteAFile)
    {
        var store = await StoreForDayCasesAsync();
        var first = Now.AddDays(-15);
        var beforeSecondStart = Now.AddDays(-14).AddHours(-5);
        var afterSecondStart = Now.AddDays(-14).AddHours(-3);
        Publish(store,
        [
            new Row(_nextId++, beforeSecondStart.AddMinutes(1), 10, 60, 601, "0xDAYCHEAP60", 8_000, 70, beforeSecondStart, First: first),
            new Row(_nextId++, afterSecondStart.AddMinutes(1), 10, 60, 601, "0xDAYCHEAP60", 8_000, 71, afterSecondStart, First: first),
            new Row(_nextId++, afterSecondStart.AddMinutes(1), 30, 60, 602, "0xDAYMID60", 20_000, 72, afterSecondStart, First: first),
            new Row(_nextId++, Now.AddHours(-3).AddMinutes(1), 80, 60, 603, "0xCOSTLY60", 200_000, 80, Now.AddHours(-3), First: Now.AddDays(-6)),
        ]);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260104_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        Assert.Contains(QueryStoreDayFiles.CurrentDays(store.ArchivePath!), d => d.Day == DateOnly.FromDateTime(first));

        var token = TestContext.Current.CancellationToken;
        var contexts = new[] { Context(Now.AddHours(-2)), Context(Now) };
        if (replicaScope) foreach (var context in contexts) context.SecondaryReplicaDatabases = new HashSet<string> { "Db2" };
        var results = new List<List<DuckDbFactCollector.PlanRegressionCandidate>[]>();
        var counts = new List<(int FromFiles, int AsIntervals)>();
        foreach (var mode in new[] { "one read", "each file", "keyed" })
        {
            var collector = new DuckDbFactCollector(store)
            {
                CostKeep = new PlanRegressionCostKeep(),
                PlanRegressionDayFilesOneReadOffForTests = mode == "each file",
                PlanRegressionByDaysOffForTests = mode == "keyed",
            };
            if (deleteAFile && mode != "keyed")
            {
                var deleted = false;
                collector.AfterDayFilesListedForTests = listed =>
                {
                    if (deleted) return;
                    deleted = true;
                    File.Copy(listed[0].Path, listed[0].Path + ".kept");
                    File.Delete(listed[0].Path);
                };
            }

            Assert.True(await collector.ReadPlanRegressionCostForBothAsync(contexts[0], contexts[1]));
            if (mode != "keyed") counts.Add(collector.PlanRegressionDaysForTests);
            var perWindow = new List<DuckDbFactCollector.PlanRegressionCandidate>[2];
            for (var w = 0; w < 2; w++)
            {
                var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", contexts[w].TimeRangeStart.AddDays(-15), token);
                var (rows, _) = await collector.ReadPlanRegressionCostAsync(contexts[w], plan);
                perWindow[w] = rows;
            }

            results.Add(perWindow);
            if (deleteAFile && mode != "keyed")
            {
                /* Put the file back for the next mode: its read deletes it again after its own listing. */
                foreach (var kept in Directory.GetFiles(QueryStoreDayFiles.FolderFor(store.ArchivePath!), "*.kept"))
                {
                    File.Move(kept, kept[..^".kept".Length], overwrite: true);
                }
            }
        }

        Assert.NotEmpty(results[2][0]);
        Assert.Equal(results[2][0], results[0][0]);
        Assert.Equal(results[2][1], results[0][1]);
        Assert.Equal(results[1][0], results[0][0]);
        Assert.Equal(results[1][1], results[0][1]);
        Assert.Equal(counts[1], counts[0]);
        Assert.True(counts[0].FromFiles >= (deleteAFile ? 1 : 2), "the store has too few days from files for the case to prove anything");
    }

    /// <summary>
    /// #11246: an interval day older than both windows' scans is left out of the read when no row of it passes a window (its rows end before the earlier
    /// scan start, in every derived file and the hot table), and read when one row of it does: the read's rows are the keyed read's either way. The day
    /// has no day file, so it is an interval day. The late row is a better plan of a query on that old day (its first_execution_time), collected an hour ago.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOldIntervalDay_IsLeftOutWhenNoRowOfItPassesAWindow_AndReadWhenOneDoes(bool lateRow)
    {
        var store = await StoreForDayCasesAsync();
        var oldDay = Now.AddDays(-30);
        var rows = Query(70);
        rows.Add(new Row(_nextId++, oldDay.AddMinutes(1), 40, 70, 701, "0xCHEAP70", 20_000, 90, oldDay, First: oldDay));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260104_000000_query_store_stats.parquet");
        if (lateRow)
        {
            Publish(store, [new Row(_nextId++, Recent.AddMinutes(1), 400, 70, 703, "0xBETTER70", 5_000, 91, Recent, First: oldDay)]);
            await RefreshAsync(store);
            ArchiveInterval(store, 91, "20260105_000000_query_store_stats.parquet");
        }

        await store.CreateArchiveViewsAsync();
        await ReconcileAsync(store);
        var oldDayFile = QueryStoreDayFiles.CurrentDays(store.ArchivePath!).Where(d => d.Day == DateOnly.FromDateTime(oldDay)).ToList();
        Assert.NotEmpty(oldDayFile);
        File.Delete(oldDayFile[0].Path);

        DuckDbFactCollector? byDays = null;
        var (_, _, result) = await ReadByDaysAndByKeyAsync(store, twoWindows: true, configure: c => byDays = c);

        var candidates = Assert.IsType<List<DuckDbFactCollector.PlanRegressionCandidate>>(result);
        Assert.Equal(lateRow ? 5_000 : 20_000, Assert.Single(candidates, c => c.QueryId == 70).BestCpu);
        Assert.Equal(lateRow ? 0 : 1, byDays!.PlanRegressionOldDaysLeftOutForTests);
    }
}
