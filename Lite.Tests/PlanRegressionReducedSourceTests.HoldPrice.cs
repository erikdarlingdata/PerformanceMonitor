using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: a compare's first hold learns from an overrun, and what it logs is written once its read lock is let go. The reads here
/// say how much of its target the first hold has spent when its statement starts
/// (<see cref="DuckDbFactCollector.SetFirstHoldSpentForTests"/>), so what the first hold takes is decided by the rows the list returns
/// and the price factor, and no clock decides it. The price factor itself is judged in <see cref="PlanRegressionHoldPriceTests"/>.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>A target the three databases of the store fit whole at the row price (about 250 ms) and not at three times it.</summary>
    private static readonly TimeSpan SmallHoldTarget = TimeSpan.FromMilliseconds(300);

    private async Task<DuckDbInitializer> NewStoreOfThreeDatabasesAsync()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        return store;
    }

    /// <summary>
    /// At the largest factor, with the first hold's statement starting a second into the compare's 1.3 s target, the read fits one
    /// hold at the price of its rows and leaves no room for a row at four times it. The first hold is then the smallest database alone
    /// (Db3 holds one query, the other two hold two each), the largest is left for the holds after it, and the read returns the rows,
    /// in the order, of one statement over every raw row.
    /// </summary>
    [Fact]
    public async Task AtTheLargestFactor_AFirstHoldWithNoRoomForARow_ReadsTheSmallestDatabaseAlone_AndReturnsTheOneStatementRows()
    {
        var store = await NewStoreOfThreeDatabasesAsync();
        var spent = TimeSpan.FromSeconds(1);
        DuckDbFactCollector.SetFirstHoldSpentForTests(spent);
        try
        {
            var price = PlanRegressionHoldPrice.ReplaceForTests(store, new PlanRegressionHoldPriceTests.ManualTime());
            Assert.Equal(1.0, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(4), overran: true, firstHold: true));
            Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(4), overran: true, firstHold: true));

            var batches = new List<IReadOnlyList<string>?>();
            /* Every hold of the read counts as having run no time, so no hold of it is an overrun whatever a loaded host makes it take. */
            DuckDbFactCollector.SetHoldActualForTests(TimeSpan.Zero);
            var read = await ReadPairInTheListHoldAsync(store, HoldTarget, batches);

            var pricing = Assert.NotNull(read.Time.FirstBatch);
            Assert.Equal(PlanRegressionHoldPrice.MaxFactor, pricing.PriceFactor);
            Assert.True(DuckDbFactCollector.FitsOneHold(pricing.ListedRows, spent, HoldTarget));
            Assert.Equal(0, DuckDbFactCollector.FirstBatchRows(pricing.ListedRows, spent, HoldTarget, pricing.PriceFactor));
            var firstBatch = batches[0];
            Assert.NotNull(firstBatch);
            Assert.Equal(["Db3"], firstBatch);
            Assert.True(read.Statements > 1);
            /* Not vacuous: the one statement finds the regressed queries of all three databases. */
            Assert.Equal(["Db1", "Db2", "Db3"], read.Full.Select(r => r.Row.Candidate.DatabaseName).Distinct().Order());
            Assert.Equal(read.Full, read.Rows);
            /* The first hold fit (every hold counts as having run no time), but it had no room for any database, so it is not noted as a
               fit: the factor is still the largest, where a first hold noted as a fit would move it back toward 1. */
            Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Factor);
        }
        finally
        {
            DuckDbFactCollector.SetHoldActualForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
        }
    }

    /// <summary>How many recent snapshots of Db1's costly plan <see cref="NewStoreOfThreeDatabasesWithALargeDb1Async"/> adds, each its own interval.</summary>
    private const long LargeDb1Rows = 200_000;

    /// <summary>
    /// The store of three databases with <see cref="LargeDb1Rows"/> more recent snapshots of query 1's costly plan in Db1, staged in one
    /// statement and published as the collector publishes. A first hold then has rows enough that it can be split with a row budget
    /// above zero: that needs the listed rows past the budget to be more than half the target at the row price.
    /// </summary>
    private async Task<DuckDbInitializer> NewStoreOfThreeDatabasesWithALargeDb1Async()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        rows.AddRange(Query(5, "Db3", 350_000));
        Publish(store, rows);
        using (var readLock = store.AcquireReadLock())
        using (var connection = store.CreateConnection())
        {
            connection.Open();
            var plan = TextDimensionWriter.PlanFor(connection, Table);
            TextDimensionWriter.CreateStage(connection, Table);
            try
            {
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $@"
INSERT INTO {TextDimensionWriter.StageName(Table)}
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_duration_us, min_duration_us,
     max_duration_us, avg_cpu_time_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, replica_role, avg_rowcount)
SELECT 10000000 + i, $1, {ServerId}, 'SRV', 'Db1', 1, 12, 'Regular', $2, $3, 'SELECT 1', '0xH', 60, 220000, 1, 20, 200000,
       '0xCOSTLY1', false, 0, 1000 + i, NULL, 10
FROM range({LargeDb1Rows}) t(i)";
                cmd.Parameters.Add(new DuckDBParameter { Value = Recent.AddMinutes(1) });
                cmd.Parameters.Add(new DuckDBParameter { Value = Now.AddDays(-20) });
                cmd.Parameters.Add(new DuckDBParameter { Value = Recent });
                cmd.ExecuteNonQuery();
                TextDimensionWriter.Publish(connection, Table, plan);
            }
            finally
            {
                TextDimensionWriter.DropStage(connection, Table);
            }
        }

        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        return store;
    }

    /// <summary>
    /// At the largest factor, a first hold whose statement starts with room for one row of the compare's 1.3 s target, over a store
    /// whose listed rows are past what one hold can read, has a row budget above zero that the smallest database (Db3) is still past.
    /// It has no room for any database: it reads Db3 alone, leaves Db1 and Db2 for the holds after it, and is not noted as a fit, so
    /// the factor is still the largest. The read returns the rows, in the order, of one statement over every raw row.
    /// </summary>
    [Fact]
    public async Task AtTheLargestFactor_AFirstHoldWithRoomForARowButNotForTheSmallestDatabase_ReadsItAlone_AndLeavesTheFactorAsItWas()
    {
        var store = await NewStoreOfThreeDatabasesWithALargeDb1Async();
        /* At factor 4 the hold has 2 microseconds left for rows after the fixed cost: room for one row at 1.25 each. */
        var spent = HoldTarget - PlanRegressionHoldPrice.MaxFactor * DuckDbFactCollector.PlanRegressionStatementFixedCost - TimeSpan.FromMicroseconds(8);
        DuckDbFactCollector.SetFirstHoldSpentForTests(spent);
        try
        {
            var price = PlanRegressionHoldPrice.ReplaceForTests(store, new PlanRegressionHoldPriceTests.ManualTime());
            Assert.Equal(1.0, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(4), overran: true, firstHold: true));
            Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(4), overran: true, firstHold: true));

            var batches = new List<IReadOnlyList<string>?>();
            /* Every hold of the read counts as having run no time, so no hold of it is an overrun whatever a loaded host makes it take. */
            DuckDbFactCollector.SetHoldActualForTests(TimeSpan.Zero);
            var read = await ReadPairInTheListHoldAsync(store, HoldTarget, batches);

            var pricing = Assert.NotNull(read.Time.FirstBatch);
            Assert.Equal(PlanRegressionHoldPrice.MaxFactor, pricing.PriceFactor);
            Assert.True(pricing.ListedRows > LargeDb1Rows, $"the list returned {pricing.ListedRows} rows");
            Assert.False(DuckDbFactCollector.FitsOneHold(pricing.ListedRows, spent, HoldTarget, pricing.PriceFactor));
            /* Room for one row: above zero, and below Db3's rows (one query, two recent intervals). */
            Assert.Equal(1, DuckDbFactCollector.FirstBatchRows(pricing.ListedRows, spent, HoldTarget, pricing.PriceFactor));
            var firstBatch = batches[0];
            Assert.NotNull(firstBatch);
            Assert.Equal(["Db3"], firstBatch);
            Assert.True(read.Statements > 1);
            /* Not vacuous: the one statement finds the regressed queries of all three databases. */
            Assert.Equal(["Db1", "Db2", "Db3"], read.Full.Select(r => r.Row.Candidate.DatabaseName).Distinct().Order());
            Assert.Equal(read.Full, read.Rows);
            /* The first hold fit, but it had no room for any database, so it is not noted as a fit: the factor is still the largest. */
            Assert.Equal(PlanRegressionHoldPrice.MaxFactor, price.Factor);
        }
        finally
        {
            DuckDbFactCollector.SetHoldActualForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
        }
    }

    /// <summary>
    /// Two holds in a row that overran (each ended past its target times the tolerance, with its statement slower than its price) make
    /// the next call's first hold take fewer rows, and holds that fit move the factor back. The first call is priced at 1 and takes
    /// every database in one statement. After two overruns recorded at 3.5 times the price, the same read's first hold has no room for
    /// a row and takes the smallest database alone, with the same rows in the end. A read whose holds all fit takes the factor one step back toward 1 for
    /// its one hold, and never below it. The store's price reads a clock the test holds still, so the factor is read to the digit.
    /// </summary>
    [Fact]
    public async Task AnOverrunAboveTwo_MakesTheNextCallsFirstHoldTakeFewerRows_AndAFittingHoldMovesItBack()
    {
        var store = await NewStoreOfThreeDatabasesAsync();
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);
        try
        {
            var price = PlanRegressionHoldPrice.ReplaceForTests(store, new PlanRegressionHoldPriceTests.ManualTime());

            var plainBatches = new List<IReadOnlyList<string>?>();
            /* The plain read's hold counts as having run no time, whatever a loaded host makes it take: a real hold past 1.5 times the
               target would be a remembered overrun, and the first note below would then raise the factor. */
            DuckDbFactCollector.SetHoldActualForTests(TimeSpan.Zero);
            var plain = await ReadPairInTheListHoldAsync(store, SmallHoldTarget, plainBatches);
            DuckDbFactCollector.SetHoldActualForTests(null);
            var plainPricing = Assert.NotNull(plain.Time.FirstBatch);
            Assert.Equal(1.0, plainPricing.PriceFactor);
            Assert.True(DuckDbFactCollector.FitsOneHold(plainPricing.ListedRows, TimeSpan.Zero, SmallHoldTarget));
            Assert.Equal(1, plain.Statements);
            /* Not vacuous: every database in the one statement, which the read lists as null, and the regressed queries of all three. */
            Assert.Null(Assert.Single(plainBatches));
            Assert.Equal(["Db1", "Db2", "Db3"], plain.Full.Select(r => r.Row.Candidate.DatabaseName).Distinct().Order());

            /* Two holds in a row that ran past their target and its tolerance at 3.5 times their price: the first only starts the run. */
            Assert.Equal(1.0, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3.5), overran: true, firstHold: true));
            Assert.Equal(3.5, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3.5), overran: true, firstHold: true));
            var scaledBatches = new List<IReadOnlyList<string>?>();
            var scaled = await ReadPairInTheListHoldAsync(store, SmallHoldTarget, scaledBatches);
            var scaledPricing = Assert.NotNull(scaled.Time.FirstBatch);
            Assert.Equal(3.5, scaledPricing.PriceFactor);
            Assert.Equal(plainPricing.ListedRows, scaledPricing.ListedRows);
            Assert.False(DuckDbFactCollector.FitsOneHold(scaledPricing.ListedRows, TimeSpan.Zero, SmallHoldTarget, scaledPricing.PriceFactor));
            Assert.True(scaled.Statements > 1);
            var firstBatch = scaledBatches[0];
            Assert.NotNull(firstBatch);
            Assert.Equal(["Db3"], firstBatch);
            Assert.Equal(plain.Rows, scaled.Rows);

            /* A target no hold passes: the one hold fits, and the factor moves one step back toward 1. */
            var before = price.Factor;
            var fits = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));
            Assert.Equal(1, fits.Statements);
            var oneStepBack = 1.0 + (before - 1.0) * PlanRegressionHoldPrice.FitDecay;
            Assert.Equal(oneStepBack, price.Factor, 9);
            Assert.True(price.Factor < before);
            Assert.True(price.Factor >= 1.0);
        }
        finally
        {
            DuckDbFactCollector.SetHoldActualForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
        }
    }

    /// <summary>
    /// The price learns from a call's first hold only, and only from one that had room for a database. With one overrun already noted,
    /// two calls whose every hold counts as having run past its target leave the factor at 1: each first hold had no room for any
    /// database at a target of zero and read the smallest alone, and the later holds, sized from the first hold's measured rate, are not
    /// a second overrun in a row. The overrun noted before them is still the hold before the next first hold, so that hold raises the
    /// factor. The store's price reads a clock the test holds still.
    /// </summary>
    [Fact]
    public async Task ACallWhoseFirstHoldHadNoRoom_AndItsLaterHolds_TeachThePriceNothing_WhenEveryHoldOverruns()
    {
        var store = await NewStoreOfThreeDatabasesAsync();
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);
        DuckDbFactCollector.SetHoldActualForTests(TimeSpan.FromSeconds(30));
        try
        {
            var price = PlanRegressionHoldPrice.ReplaceForTests(store, new PlanRegressionHoldPriceTests.ManualTime());
            Assert.Equal(1.0, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3), overran: true, firstHold: true));

            var one = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);
            Assert.True(one.Statements > 1, "the read has one hold, so it has no later hold to leave out of the price");
            Assert.Equal(1.0, price.Factor);

            var other = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);
            Assert.True(other.Statements > 1);
            Assert.Equal(1.0, price.Factor);

            Assert.Equal(3.0, price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3), overran: true, firstHold: true), 9);
        }
        finally
        {
            DuckDbFactCollector.SetHoldActualForTests(null);
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
        }
    }

    /// <summary>
    /// The lines a read's holds log past their target are written once each hold's read lock is let go: the log sink never runs under
    /// the store's read lock. The first hold's line says the price factor it was priced at, and a hold priced at 1 says none. A target of
    /// zero puts every hold past it.
    /// </summary>
    [Fact]
    public async Task TheLinesOfHoldsPastTheirTarget_AreWrittenAfterEachHoldsReadLockIsLetGo_AndNameThePriceFactor()
    {
        var store = await NewStoreOfThreeDatabasesAsync();
        DuckDbFactCollector.SetFirstHoldSpentForTests(TimeSpan.Zero);
        try
        {
            var price = PlanRegressionHoldPrice.ReplaceForTests(store, new PlanRegressionHoldPriceTests.ManualTime());
            price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3), overran: true, firstHold: true);
            price.Note(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(3), overran: true, firstHold: true);
            var underReadLock = new List<bool>();
            var lines = DuckDbFactCollector.CaptureHoldLinesForTests(underReadLock);

            var read = await ReadPairInTheListHoldAsync(store, TimeSpan.Zero);

            Assert.True(read.Statements > 1);
            /* Each hold's line, and the remainder's line after the first hold. */
            Assert.Equal(read.Statements, lines.Count(l => l.Contains(" ran past its target ", StringComparison.Ordinal)));
            Assert.Equal(read.Statements + 1, lines.Count);
            Assert.Equal(lines.Count, underReadLock.Count);
            Assert.All(underReadLock, held => Assert.False(held, "a hold's line was written while the writing thread held the store's read lock"));
            /* The factor is 3 when the two overruns are noted, and the clock the price reads has not moved by the first hold. */
            Assert.EndsWith(", price factor 3.00", lines[0], StringComparison.Ordinal);
            Assert.All(lines.Skip(1), line => Assert.DoesNotContain("price factor", line, StringComparison.Ordinal));
        }
        finally
        {
            DuckDbFactCollector.SetFirstHoldSpentForTests(null);
        }
    }

    /// <summary>
    /// A window with no database to read runs no statement: the list names none, so no row of the window is one the statement could
    /// return, and the hold ends after the list. No first hold is priced.
    /// </summary>
    [Fact]
    public async Task AWindowWithNoRegularRun_RunsNoStatement_AndPricesNoHold()
    {
        var store = await NewStoreAsync();

        var read = await ReadPairInTheListHoldAsync(store, TimeSpan.FromHours(1));

        Assert.Equal(0, read.Statements);
        Assert.Empty(read.Rows);
        Assert.Empty(read.Full);
        Assert.Null(read.Time.FirstBatch);
        Assert.Equal(0, read.LockReleases);
    }
}
