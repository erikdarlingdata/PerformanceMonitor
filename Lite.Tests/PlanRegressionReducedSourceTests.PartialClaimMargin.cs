using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a partial does not claim a slot within a margin of the first or last collection of its database in the file, so an interval
/// open at the cut, whose closing collection lands in the next file or in the hot table, is read raw on both sides (the statement keeps the
/// later copy of a key) and its database stands, while a slot claimed in two files under different keys still drops the database. Every
/// test compares the read that takes partials with the full read of every raw row on the same store.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// The three databases of <see cref="SeedClaimEdges"/> in the first archive file, with Db1's last collection of the file (its interval 3) at
    /// <paramref name="db1Closes"/> after the file's start. Db1's keys of intervals 1 and 2 were each collected over a minute, so its margin is
    /// sixteen minutes: its interval 2, collected a minute after the hour, sits inside the margin of a last collection ten minutes later and
    /// far outside the margin of one three hours in. The other databases close three hours in. With <paramref name="heldInHot"/> the hot table
    /// holds a later row of Db1's interval 2, the closing collection of an interval the file saw closed.
    /// </summary>
    private void SeedMarginFile(List<Row> rows, TimeSpan db1Closes, bool heldInHot)
    {
        rows.AddRange(Query(1));
        rows.AddRange(Query(2, costly: 300_000));
        rows.AddRange(Query(3, "Db2", 250_000));
        rows.AddRange(Query(4, "Db2", role: "PRIMARY"));
        rows.AddRange(Query(5, "Db3", 180_000));
        for (var k = 0; k < ClaimDatabases.Length; k++)
        {
            var opens = Old.AddMinutes(-30 - 10 * k);
            var closes = k == 0 ? Old.Add(db1Closes) : Old.AddHours(3).AddMinutes(-10 * k);
            rows.Add(Snapshot(80, 0, opens, opens.AddMinutes(-1), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(81, 3, closes, closes.AddMinutes(-1), 20_000, database: ClaimDatabases[k]));
        }

        if (heldInHot) rows.Add(Snapshot(96, 2, Recent.AddMinutes(25), Recent.AddMinutes(24), 20_000, database: "Db1"));
    }

    /// <summary>The slots the partial of the store's one derived file claims, as database:interval.</summary>
    private static List<string> ClaimedSlotsOf(DuckDbInitializer store)
    {
        var derived = Assert.Single(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet"));
        var partial = Assert.IsType<string>(QueryStoreDerivedFiles.PartialPathFor(store.ArchivePath, derived)).Replace('\\', '/');
        var claimed = new List<string>();
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"SELECT database_name || ':' || runtime_stats_interval_id::VARCHAR FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(partial)}')
WHERE kind = {QueryStoreDerivedFiles.SlotKind} AND claimed ORDER BY 1";
        using var reader = cmd.ExecuteReader();
        while (reader.Read()) claimed.Add(reader.GetString(0));
        return claimed;
    }

    /// <summary>
    /// An interval Db1 closed ten minutes before its last collection of the file is collected again in the hot table: it is inside the margin
    /// of that last collection, so the partial does not claim it, nothing it claims is held elsewhere, and Db1 stands on the partial with the
    /// rows the full read gives. With the edge at the instant itself the interval is claimed, the hot table holds it, and Db1 is dropped.
    /// </summary>
    [Fact]
    public async Task ADatabaseWhoseClosedIntervalIsCollectedAgainLater_StandsOnItsPartial()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedMarginFile(rows, TimeSpan.FromHours(1).Add(TimeSpan.FromMinutes(10)), heldInHot: true);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        string[] expectedClaimed = ["Db1:1", "Db2:1", "Db2:2", "Db3:1", "Db3:2"];
        Assert.Equal(expectedClaimed, ClaimedSlotsOf(store).ToArray());

        var partialPlan = await PlanThePartialsAsync(store);
        Assert.NotNull(partialPlan);
        Assert.Empty(Assert.Single(partialPlan.Survivors).Dropped);

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
        Assert.Equal(0, tally.DatabasesDropped);
        Assert.Equal(0, tally.PartialConflicts);
    }

    /// <summary>
    /// A slot of Db1 that two archive files both hold under different keys, far from Db1's edges in each, is claimed by both partials: the
    /// margin does not reach it, each file's Db1 is dropped and read whole, and the files' other databases stand. The rows are the full read's.
    /// </summary>
    [Fact]
    public async Task ADatabaseWhoseSlotIsClaimedInTwoFilesUnderDifferentKeys_IsDroppedFromBoth()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedMarginFile(rows, TimeSpan.FromHours(3), heldInHot: false);
        /* A second archive file: every database holds an interval between its own first and last collection, collected once, so the margin there
           is 0. Db1's is interval 2, the slot the first file claims too; the other databases' are their own. */
        var at = Now.AddMinutes(-300);
        for (var k = 0; k < ClaimDatabases.Length; k++)
        {
            rows.Add(Snapshot(82, 20, at.AddMinutes(-10 * k), at.AddMinutes(-10 * k - 1), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(83, k == 0 ? 2 : 21 + k, at.AddMinutes(20), at.AddMinutes(19), 20_000, database: ClaimDatabases[k]));
            rows.Add(Snapshot(84, 30, at.AddMinutes(60 - 10 * k), at.AddMinutes(59 - 10 * k), 20_000, database: ClaimDatabases[k]));
        }

        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddMinutes(-200), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var partialPlan = await PlanThePartialsAsync(store);
        Assert.NotNull(partialPlan);
        Assert.Equal(2, partialPlan.Survivors.Count);
        string[] expectedDropped = ["Db1"];
        Assert.All(partialPlan.Survivors, survivor => Assert.Equal(expectedDropped, survivor.Dropped.ToArray()));

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);
        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partials");
        Assert.Equal(2 * tally.Builds, tally.DatabasesDropped);
        Assert.Equal(0, tally.PartialConflicts);
    }
}
