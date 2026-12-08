using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11061: the Query Store grid's keys statement ranks the closed-day rollup's rows by one weighted sum and the six group columns, and
/// <see cref="QueryStoreBackgroundIndexes.GridDailyRanking"/> holds exactly those columns, so the statement reads the index and not the wide
/// heap rows. The planner's choice at a field's size is measured in the PR's lab, not here: a test store of a few thousand rows plans a
/// sequential scan whatever the indexes, so the plan test turns the other scans off to ask the one question the index answers, which is
/// whether it covers the statement. The read itself must answer the same rows with the index, without it, and after it is dropped again.
/// </summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreGridDailyRankingIndexLiveTests
{
    private const int ServerId = QueryStoreClosedDayRollupLiveTests.ServerId;
    private const string IndexShortName = "ix_query_store_grid_daily_ranking";

    private static string? BaseConnectionString => QueryStoreClosedDayRollupLiveTests.BaseConnectionString;

    /// <summary>The grid windows the comparison reads: label, start, database filter. The end is open, as the Viewer's presets pass it.</summary>
    private static readonly (string Label, DateTime Start, string[]? Databases)[] Windows =
    [
        ("past 30 days", QueryStoreClosedDayRollupLiveTests.DataEnd.AddDays(-30), null),
        ("past 30 days, one database", QueryStoreClosedDayRollupLiveTests.DataEnd.AddDays(-30), new[] { "rollA" }),
        ("past week", QueryStoreClosedDayRollupLiveTests.DataEnd.AddDays(-7), null),
    ];

    /// <summary>
    /// Four daily rows on one built day that the seed's own plans never make: three keys whose weighted sums are equal (a tie that only the key
    /// columns break), the first of them with a NULL replica role and the second with 'Secondary', and one key whose database, query, plan and
    /// query hash are all NULL. Their sums are above every seeded plan's, so the grid's page holds them.
    /// </summary>
    private static async Task AddTiesAndNullKeysAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var day = DateOnly.FromDateTime(QueryStoreClosedDayRollupLiveTests.DataEnd.AddDays(-12));
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(connection, @"
INSERT INTO collect.query_store_grid_daily
    (server_id, day_utc, database_name, query_id, plan_id, query_hash, execution_type_desc, replica_role, execution_count, avg_duration_us_wsum, avg_cpu_time_us_wsum)
VALUES
    (@server_id, @day, 'rollA', 7001, 8001, '0xT1', 'Regular', NULL, 5, 90000000000, 10),
    (@server_id, @day, 'rollA', 7001, 8001, '0xT1', 'Regular', 'Secondary', 5, 90000000000, 10),
    (@server_id, @day, 'rollB', 7002, 8002, '0xT2', 'Regular', NULL, 5, 90000000000, 10),
    (@server_id, @day, NULL, NULL, NULL, NULL, 'Regular', NULL, 5, 95000000000, 10)", ct,
            ("server_id", ServerId), ("day", day));
    }

    private static async Task<QueryStoreClosedDayRollupLiveTests.Store> BuiltStoreAsync(CancellationToken ct)
    {
        var store = await QueryStoreClosedDayRollupLiveTests.SeedAsync(ct);
        try
        {
            var tick = await QueryStoreClosedDayRollupLiveTests.TickAsync(store, QueryStoreClosedDayRollupLiveTests.KeepEverything, ct);
            Assert.True(tick.Built >= 38, $"the tick built {tick.Built} day(s); all 38 seeded days are closed");
            await AddTiesAndNullKeysAsync(store.Connection, ct);
            return store;
        }
        catch
        {
            /* #11061: the caller's `await using` starts only once this returns, so a throw after the seed would leave the scratch store behind. */
            await store.DisposeAsync();
            throw;
        }
    }

    private static Task VacuumAnalyzeAsync(NpgsqlConnection connection, CancellationToken ct) =>
        QueryStoreClosedDayRollupLiveTests.ExecuteAsync(connection, "VACUUM (ANALYZE) collect.query_store_grid_daily", ct);

    /// <summary>
    /// The keys statement's plan with the scans that would hide the question turned off, as text, one line per node. <paramref name="splitBuilt"/>
    /// picks the statement the read picks once the NULL-start partial index is built (the split shape) or before it (the unsplit one).
    /// </summary>
    private static async Task<string> KeysPlanAsync(QueryStoreClosedDayRollupLiveTests.Store store, bool splitBuilt, CancellationToken ct)
    {
        var start = QueryStoreClosedDayRollupLiveTests.DataEnd.AddDays(-30);
        var served = await QueryStoreClosedDayRollup.ResolveServedDaysAsync(store.Connection, null, ServerId, start, QueryStoreClosedDayRollupLiveTests.DataEnd, 30, ct)
            ?? throw new InvalidOperationException("the built days of the window were not served from the rollup");
        var (keysSql, _) = ViewerDataService.QueryStoreTopRollupStatements(splitBuilt, TimeSpan.FromHours(24));

        await using var transaction = await store.Connection.BeginTransactionAsync(ct);
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off", ct);
        await using var command = new NpgsqlCommand("EXPLAIN " + keysSql, store.Connection, transaction);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 50 });
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 250 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = served.Start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = served.End });
        var lines = new List<string>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        await transaction.RollbackAsync(ct);
        return string.Join("\n", lines);
    }

    [Fact]
    public async Task TheKeysStatement_ReadsTheDailyTableThroughTheRankingIndexAlone_OnlyOnceItIsBuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await BuiltStoreAsync(ct);
        await VacuumAnalyzeAsync(store.Connection, ct);

        /* Without the index no plan can name it, so the check below can fail. */
        foreach (var splitBuilt in new[] { false, true })
        {
            var before = await KeysPlanAsync(store, splitBuilt, ct);
            Assert.DoesNotContain(IndexShortName, before, StringComparison.Ordinal);
        }

        await QueryStoreBackgroundIndexes.EnsureAsync(store.Connection, QueryStoreBackgroundIndexes.GridDailyRanking, NullLogger.Instance, ct);
        await VacuumAnalyzeAsync(store.Connection, ct);

        /* The statement's reads on the daily table are all in the index: an Index Only Scan, not an Index Scan that goes to the heap for the sum.
           The read takes the split shape once the NULL-start index is built and the unsplit one before it, so both are asked. */
        foreach (var splitBuilt in new[] { false, true })
        {
            var after = await KeysPlanAsync(store, splitBuilt, ct);
            Assert.True(after.Contains("Index Only Scan using " + IndexShortName, StringComparison.Ordinal), $"splitBuilt={splitBuilt}: the keys statement does not read the ranking index alone: {after}");
        }
    }

    private static async Task<Dictionary<string, List<string>>> ReadGridsAsync(ViewerDataService viewer, CancellationToken ct)
    {
        var all = new Dictionary<string, List<string>>();
        foreach (var (label, start, databases) in Windows)
        {
            var grid = await viewer.GetQueryStoreTopQueriesWithReachAsync(ServerId, start, QueryStoreClosedDayRollupLiveTests.DataEnd, 50, databases, literalEndUtc: null, tags: null, ct);
            Assert.True(grid.Plan is { UseTable: true }, $"{label}: the grid read did not take the interval-table route, so the comparison would prove nothing");
            Assert.True(grid.Rows.Count > 0, $"{label}: the grid returned no rows");
            all[label] = grid.Rows.Select(QueryStoreClosedDayRollupLiveTests.GridLine).ToList();
        }

        return all;
    }

    private static async Task<long> RankingIndexScansAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await QueryStoreClosedDayRollupLiveTests.ScalarAsync<long>(connection,
            $"SELECT COALESCE(SUM(idx_scan), 0)::bigint FROM pg_stat_user_indexes WHERE indexrelname = '{IndexShortName}'", ct);

    [Fact]
    public async Task TheGridsRows_AreTheSame_WithTheRankingIndex_WithoutIt_AndAfterItIsDropped_IncludingTiesAndNullKeys()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var store = await BuiltStoreAsync(ct);
        await VacuumAnalyzeAsync(store.Connection, ct);

        /* The Viewer's connections plan with these two scans off, so the grid's keys read can reach the index on a store this small. */
        var settings = new NpgsqlConnectionStringBuilder(store.Scratch.ConnectionString) { Options = "-c enable_seqscan=off -c enable_bitmapscan=off" };
        await using var viewer = new ViewerDataService(settings.ConnectionString);

        /* No index: the answer every later read must give. The seeded ties and NULL keys are on its page. */
        var without = await ReadGridsAsync(viewer, ct);
        /* The grid shows a NULL database as "" and a NULL query and plan id as 0, so the all-NULL key is the row that starts so. */
        Assert.Contains(without["past 30 days"], line => line.Contains("\"0xT1\"", StringComparison.Ordinal));
        Assert.Contains(without["past 30 days"], line => line.StartsWith("[\"\",0,0,", StringComparison.Ordinal));

        await QueryStoreBackgroundIndexes.EnsureAsync(store.Connection, QueryStoreBackgroundIndexes.GridDailyRanking, NullLogger.Instance, ct);
        await VacuumAnalyzeAsync(store.Connection, ct);
        var scansBefore = await RankingIndexScansAsync(store.Connection, ct);
        var with = await ReadGridsAsync(viewer, ct);
        foreach (var (label, lines) in without)
        {
            Assert.True(lines.SequenceEqual(with[label]), $"{label}: the grid's rows differ with the ranking index built");
        }

        /* The index answered the read, so the comparison above is between two real plans. */
        await TestWait.UntilAsync(async () => await RankingIndexScansAsync(store.Connection, ct) > scansBefore,
            "the grid's keys read to be counted as a scan of the ranking index", TimeSpan.FromSeconds(30), ct);

        /* The fallback: the index is dropped, as it is on a store that has not built it, and the read answers the same. */
        await QueryStoreClosedDayRollupLiveTests.ExecuteAsync(store.Connection, QueryStoreBackgroundIndexes.GridDailyRanking.PlainDropSql, ct);
        var dropped = await ReadGridsAsync(viewer, ct);
        foreach (var (label, lines) in without)
        {
            Assert.True(lines.SequenceEqual(dropped[label]), $"{label}: the grid's rows differ after the ranking index is dropped");
        }
    }
}
