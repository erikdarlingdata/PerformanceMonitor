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

/// <summary>
/// #9994: the rows the database list returns are the rows the cost statement reads, and they price the first hold. A derived file the
/// statement reads from its partial is read as the partial's plan aggregate rows plus the derived rows no claimed slot holds, so its
/// databases are listed at that count and not at every row of the file.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private sealed record ListedFromSource(Dictionary<string, long> Rows, bool UsesPartials, IReadOnlyList<QueryStoreReducedSource.PartialFile> Survivors);

    /// <summary>The database list of the compare's two windows over a source built with or without partials, as the read's first hold lists it.</summary>
    private static async Task<ListedFromSource> ListTheDatabasesAsync(DuckDbInitializer store, bool partials)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Context(Now);
        var first = Scan(Now.AddHours(-2));
        var second = Scan(Now);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(first.ScanStart, second.ScanEnd);
        var plan = await store.PlanArchiveReadAsync(Table, "last_execution_time", both.ScanStart, token);
        using var readLock = store.AcquireReadLock(token);
        using var connection = store.CreateConnection();
        await connection.OpenAsync(token);
        return await QueryStoreReducedSource.RunAsync(
            connection, store, plan, ServerId,
            [new QueryStoreReducedSource.Window(first.ScanStart, first.ScanEnd), new QueryStoreReducedSource.Window(second.ScanStart, second.ScanEnd)],
            partials,
            async source =>
            {
                var listed = await DuckDbFactCollector.ReadPlanRegressionDatabasesAsync(connection, context, plan, both, source);
                return new ListedFromSource(
                    listed.ToDictionary(d => d.Name, d => d.Rows, StringComparer.Ordinal), source.UsesPartials,
                    source.PartialPlanForTests?.Survivors ?? []);
            },
            token);
    }

    private static void CountByDatabase(DuckDbInitializer store, string sql, Dictionary<string, long> into)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        using var reader = cmd.ExecuteReader();
        while (reader.Read())
        {
            var database = reader.GetString(0);
            into[database] = into.GetValueOrDefault(database) + Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        }
    }

    /// <summary>
    /// A derived file holds four intervals of one query in one database and three of another, in slots the file's first and last collection
    /// times do not touch, so its partial claims them: one plan aggregate row for each query in place of four and three derived rows. The
    /// list over a source whose partials cover those rows lists each database at its raw rows less the derived rows of its claimed slots
    /// plus the partial's aggregate rows. The list over a source built without partials lists every row, as the whole source reads them.
    /// </summary>
    [Fact]
    public async Task ADatabaseListOverASourceWhosePartialsCoverIt_PricesWhatTheCostStatementReads_NotEveryRowOfTheFiles()
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        /* The second archive file holds only these rows, all inside both windows (the four hours before Now and before Now less two hours): one
           interval of a third query opens it (its key has the file's lowest first collection) and one closes it (its key has the file's highest
           collection), so the slots between them are claimed. */
        var at = Now.AddMinutes(-200);
        rows.Add(Snapshot(9, 30, at, at.AddMinutes(-1), 150_000));
        for (var interval = 31; interval < 35; interval++) rows.Add(Snapshot(7, interval, at.AddMinutes(interval - 21), at.AddMinutes(interval - 22), 150_000));
        for (var interval = 31; interval < 34; interval++) rows.Add(Snapshot(8, interval, at.AddMinutes(interval - 21), at.AddMinutes(interval - 22), 160_000, database: "Db2"));
        rows.Add(Snapshot(9, 35, at.AddMinutes(50), at.AddMinutes(49), 150_000));
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddMinutes(-120), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var whole = await ListTheDatabasesAsync(store, partials: false);
        var priced = await ListTheDatabasesAsync(store, partials: true);

        Assert.False(whole.UsesPartials);
        Assert.True(priced.UsesPartials, "no partial survived the exclusivity check, so nothing is priced from a partial");
        Assert.Equal(whole.Rows.Keys.Order(), priced.Rows.Keys.Order());

        var aggregateRows = new Dictionary<string, long>(StringComparer.Ordinal);
        var claimedRows = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var survivor in priced.Survivors)
        {
            var derived = DuckDbInitializer.EscapeSqlPath(survivor.Derived);
            var partial = DuckDbInitializer.EscapeSqlPath(survivor.Partial);
            CountByDatabase(store,
                $"SELECT database_name, count(*) FROM read_parquet('{partial}') WHERE kind = {QueryStoreDerivedFiles.AggregateKind} AND server_id = {ServerId} GROUP BY database_name",
                aggregateRows);
            CountByDatabase(store, $@"SELECT q.database_name, count(*) FROM read_parquet('{derived}') AS q
SEMI JOIN (SELECT server_id, database_name, runtime_stats_interval_id FROM read_parquet('{partial}') WHERE kind = {QueryStoreDerivedFiles.SlotKind} AND claimed) AS k
    ON q.server_id = k.server_id AND q.database_name = k.database_name AND q.runtime_stats_interval_id = k.runtime_stats_interval_id
WHERE q.server_id = {ServerId} AND q.execution_type_desc = 'Regular' GROUP BY q.database_name", claimedRows);
        }

        /* Not vacuous: the partials replace more derived rows than the aggregate rows they add. */
        Assert.True(aggregateRows.Values.Sum() > 0, "no plan aggregate row to read");
        Assert.True(claimedRows.Values.Sum() > aggregateRows.Values.Sum(), "the partials do not replace more rows than they add");
        foreach (var (database, wholeRows) in whole.Rows)
        {
            Assert.Equal(wholeRows - claimedRows.GetValueOrDefault(database) + aggregateRows.GetValueOrDefault(database), priced.Rows[database]);
        }

        Assert.True(priced.Rows.Values.Sum() < whole.Rows.Values.Sum(), "the list over the partials is not smaller than the list over the whole source");
    }
}
