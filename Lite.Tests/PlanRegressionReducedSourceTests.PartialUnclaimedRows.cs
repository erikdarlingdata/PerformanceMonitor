using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10263: a partial holds the derived rows of its unclaimed slots (pa3), so a file whose databases all stand is read from its partial
/// alone, a mixed file opens its derived file for the databases it drops and no other, and a partial of the generation before it is read as
/// before. Every test compares the read that takes partials with the full read of every raw row on the same store, and the counts are the
/// read's own tallies: no timing.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private static long CountOf(string sql)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        return System.Convert.ToInt64(cmd.ExecuteScalar());
    }

    /// <summary>Every database of the file stands: the unclaimed rows of each come from the partial, and the derived file is opened by no statement.</summary>
    [Fact]
    public async Task AFileWhoseDatabasesAllStand_IsReadFromItsPartialAlone()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var partial = ThePartialOf(store).Replace('\\', '/');
        Assert.True(CountOf($"SELECT count(*) FROM read_parquet('{partial}') WHERE kind = {QueryStoreDerivedFiles.UnclaimedKind}") > 0, "the partial holds no unclaimed row");

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the partial");
        Assert.True(tally.PartialUnclaimedReads > 0, "no statement read the unclaimed rows from the partial");
        Assert.Equal(0, tally.DatabasesDropped);
        Assert.Equal(0, tally.UnclaimedDerivedFileReads);
    }

    /// <summary>One database of the file is dropped (a claimed interval of it is held elsewhere): the derived file is opened for that database, and the file's other databases are read from the partial alone.</summary>
    [Fact]
    public async Task AMixedFile_OpensItsDerivedFileOnlyForTheDroppedDatabases()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: ["Db1"]);

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.Equal(tally.Builds, tally.DatabasesDropped);
        Assert.True(tally.UnclaimedDerivedFileReads > 0, "no statement read the dropped database from the derived file");
        Assert.Equal(tally.PartialUnclaimedReads, tally.UnclaimedDerivedFileReads);

        /* The rows of a standing database come out the same when the derived file is read for it too (the statement keeps one newest row per
           key), so the predicate handed to the read is what pins the file being opened for the dropped database alone. */
        var statements = tally.DroppedDatabaseStatements.ToList();
        Assert.NotEmpty(statements);
        Assert.All(statements, statement =>
        {
            Assert.Contains("AND database_name IN ('Db1')", statement);
            Assert.DoesNotContain("'Db2'", statement);
            Assert.DoesNotContain("'Db3'", statement);
        });
    }

    /// <summary>
    /// A partial of the generation before this one, which holds no unclaimed row, is still read: the statement opens its derived file for
    /// the unclaimed rows, as it did, and the rows are the full read's.
    /// </summary>
    [Fact]
    public async Task AnOlderFormatPartial_IsReadAsBefore()
    {
        var store = await ClaimEdgesStoreAsync(openIntervalTwins: ["Db1", "Db2", "Db3"], claimedIntervalTwins: []);
        var derived = Assert.Single(Directory.GetFiles(QueryStoreDerivedFiles.FolderFor(store.ArchivePath), "*.parquet"));
        var current = ThePartialOf(store);
        var previous = Assert.IsType<string>(QueryStoreDerivedFiles.PreviousPartialPathFor(store.ArchivePath, derived));
        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"COPY (SELECT * EXCLUDE (first_execution_time, execution_type_desc, collection_time, execution_count, collection_id,
        query_plan_hash, avg_cpu_time_us, avg_duration_us, avg_rowcount, last_execution_time, is_forced_plan, force_failure_count)
    FROM read_parquet('{current.Replace('\\', '/')}') WHERE kind <> {QueryStoreDerivedFiles.UnclaimedKind}) TO '{previous.Replace('\\', '/')}' (FORMAT PARQUET)";
            cmd.ExecuteNonQuery();
        }

        File.Delete(current);

        var (full, reduced, tally) = await ReadThePairFromPartialsAsync(store);

        Assert.NotEmpty(full);
        Assert.Equal(full, reduced);
        Assert.True(tally.PartialFileReads > 0, "no statement read the older partial");
        Assert.True(tally.UnclaimedDerivedFileReads > 0, "no statement opened the derived file for the unclaimed rows");
        Assert.Equal(0, tally.PartialUnclaimedReads);
        Assert.Equal(0, tally.DatabasesDropped);
    }
}
