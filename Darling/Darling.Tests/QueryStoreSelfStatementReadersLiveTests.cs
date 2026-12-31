/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #6665: the monitor's own Query Store statement is hidden from every reader that ranks Query Store queries. On Darling the
/// collector's drop of it never fires (the statement text arrives separately, so the row it tests is empty), so the statement is a
/// stored fact row and its marker is only in <c>collect.query_store_text</c>. Seeded the way a live store is: the stats rows carry
/// NO inline text, both queries' text is in <c>query_store_text</c>, and one of them carries the marker. Each ranked reader lists
/// the normal query (20) and not the monitor's own (23): the MCP Query Store top, the Viewer's Query Store grid, the aborted and
/// failed queries read, and the Viewer's current-vs-baseline comparison.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres (the rig of QueryStoreRegressionsFailureGroupsLiveTests) and works entirely inside it. It
   shares the gap-cache collection with the other regressions table tests, because the gate's cadence check reads a process-wide
   cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreSelfStatementReadersLiveTests
{
    private const int ServerId = QueryStoreRegressionsFailureGroupsLiveTests.ServerId;
    private const string Db = QueryStoreRegressionsFailureGroupsLiveTests.Db;
    private const long Normal = 20;
    private const long Own = 23;

    /// <summary>
    /// #7730: a statement the monitor sent before #7463 carries no marker. With the key backfill not yet run, the aborts read and the
    /// Viewer's comparison still list it (the marker-only text test, not vacuous); once the backfill has stamped the key table, both
    /// leave it out and keep the ordinary query.
    /// </summary>
    [Fact]
    public async Task AnOldUnmarkedStatement_IsListedUntilTheBackfill_ThenLeftOutOfTheAbortsReadAndTheComparison()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to a Postgres connection string to run the #7730 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = LiveClock.Now();
        await using var rig = await QueryStoreRegressionsFailureGroupsLiveTests.OpenAsync(async (runner, server, context, today, start) =>
        {
            long id = 9700;
            foreach (var query in new[] { Normal, Own })
            {
                foreach (var type in new[] { "Regular", "Aborted" })
                {
                    id++;
                    await QueryStoreRegressionsFailureGroupsLiveTests.WriteAsync(runner, server, context, type, id, now.AddHours(-3), query, 100, 2_000, 4_000, ct);
                }
            }
        }, ct);

        await using (var blank = new NpgsqlCommand("UPDATE query_store_stats SET query_text = NULL WHERE server_id = $1", rig.Connection))
        {
            blank.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            await blank.ExecuteNonQueryAsync(ct);
        }

        await using (var production = new NpgsqlCommand(
            "INSERT INTO query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, 'SELECT normal', $5), ($1, $2, $4, $6, $5)",
            rig.Connection))
        {
            production.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            production.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Db });
            production.Parameters.Add(new NpgsqlParameter<long> { TypedValue = Normal });
            production.Parameters.Add(new NpgsqlParameter<long> { TypedValue = Own });
            production.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(now, DateTimeKind.Unspecified) });
            production.Parameters.Add(new NpgsqlParameter<string> { TypedValue = SqlServerOwnStatement.OldTexts[1] });
            await production.ExecuteNonQueryAsync(ct);
        }

        var start = now.AddHours(-24);
        var end = now.AddMinutes(1);
        var hashes = new[] { Normal, Own }.Select(q => "0x" + q.ToString("X8", System.Globalization.CultureInfo.InvariantCulture)).Order().ToList();
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);

        Assert.False(await QueryStoreSelfKeys.ReadyAsync(rig.Connection, null, 30, ct));
        var abortsBefore = await DarlingQueryStoreAbortsReader.ReadAsync(rig.Postgres, ServerId, start, end, 10, DatabaseFilter.All, ct);
        Assert.Equal([Normal, Own], abortsBefore.Rows.Select(r => r.QueryId).Order().ToList());
        var comparisonBefore = await viewer.GetQueryStoreComparisonAsync(ServerId, start, end, start.AddHours(-24), start, null, ct);
        Assert.Equal(hashes, comparisonBefore.Select(r => r.QueryHash).Order().ToList());

        Assert.NotNull(await QueryStoreSelfKeys.BackfillAsync(rig.Connection, ct));
        Assert.True(await QueryStoreSelfKeys.ReadyAsync(rig.Connection, null, 30, ct));

        var abortsAfter = await DarlingQueryStoreAbortsReader.ReadAsync(rig.Postgres, ServerId, start, end, 10, DatabaseFilter.All, ct);
        Assert.Equal([Normal], abortsAfter.Rows.Select(r => r.QueryId).ToList());
        var comparisonAfter = await viewer.GetQueryStoreComparisonAsync(ServerId, start, end, start.AddHours(-24), start, null, ct);
        Assert.Equal([hashes.Single(h => h.EndsWith(Normal.ToString("X8", System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal))], comparisonAfter.Select(r => r.QueryHash).ToList());
    }

    /// <summary>
    /// #13856: before the key backfill the comparison learns only from the text which statements are the monitor's own. They and the WAITFOR
    /// shells together are more than the first read's extra candidates, and the list still holds its 100 queries.
    /// </summary>
    [Fact]
    public async Task OwnStatementsAndShellsAtTheTop_GiveTheirPlacesInTheComparisonToTheNextQueries()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to a Postgres connection string to run the #13856 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = LiveClock.Now();
        const int FirstId = 1000;
        const int LeftOut = 7;
        await using var rig = await QueryStoreRegressionsFailureGroupsLiveTests.OpenAsync(async (runner, server, context, today, start) =>
        {
            for (var i = 0; i < LeftOut + 105; i++)
            {
                await QueryStoreRegressionsFailureGroupsLiveTests.WriteAsync(runner, server, context, "Regular", 9700 + i, now.AddHours(-3), FirstId + i, 1_000 - i, 2_000, 4_000, ct);
            }
        }, ct);

        await using (var texts = new NpgsqlCommand(
            @"UPDATE query_store_stats SET query_text = NULL WHERE server_id = $1;
              INSERT INTO query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
              SELECT $1, $2, $3 + i, CASE WHEN i < 4 THEN 'SELECT /* ' || $4 || ' */ ' || i WHEN i < 7 THEN 'WAITFOR DELAY ''00:00:0' || i || '''' ELSE 'SELECT ' || i END, $5
              FROM generate_series(0, 111) AS i".Replace("$1", ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal)
                .Replace("$2", "'" + Db + "'", StringComparison.Ordinal)
                .Replace("$3", FirstId.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal)
                .Replace("$4", "'" + QueryStoreCollector.SelfQueryMarker + "'", StringComparison.Ordinal)
                .Replace("$5", "now()::timestamp", StringComparison.Ordinal), rig.Connection))
        {
            await texts.ExecuteNonQueryAsync(ct);
        }

        Assert.False(await QueryStoreSelfKeys.ReadyAsync(rig.Connection, null, 30, ct));
        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var rows = await viewer.GetQueryStoreComparisonAsync(ServerId, now.AddHours(-24), now.AddMinutes(1), now.AddHours(-48), now.AddHours(-24), null, ct);

        Assert.Equal(
            Enumerable.Range(FirstId + LeftOut, 100).Select(id => "0x" + id.ToString("X8", System.Globalization.CultureInfo.InvariantCulture)),
            rows.OrderByDescending(r => r.ExecutionCount).Select(r => r.QueryHash));
    }

    [Fact]
    public async Task TheMonitorsOwnStatement_StoredOnlyInTheTextTable_IsHiddenFromEveryRankedQueryStoreReader()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to a Postgres connection string to run the #6665 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = LiveClock.Now();
        await using var rig = await QueryStoreRegressionsFailureGroupsLiveTests.OpenAsync(async (runner, server, context, today, start) =>
        {
            long id = 9700;
            foreach (var query in new[] { Normal, Own })
            {
                foreach (var type in new[] { "Regular", "Aborted" })
                {
                    id++;
                    await QueryStoreRegressionsFailureGroupsLiveTests.WriteAsync(runner, server, context, type, id, now.AddHours(-3), query, 100, 2_000, 4_000, ct);
                }
            }
        }, ct);

        /* The live shape: no inline text on the stats rows, the text of both queries in collect.query_store_text. */
        await using (var blank = new NpgsqlCommand("UPDATE query_store_stats SET query_text = NULL WHERE server_id = $1", rig.Connection))
        {
            blank.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            await blank.ExecuteNonQueryAsync(ct);
        }

        await using (var production = new NpgsqlCommand(
            "INSERT INTO query_store_text (server_id, database_name, query_id, query_sql_text, last_seen) VALUES ($1, $2, $3, 'SELECT normal', $5), ($1, $2, $4, $6, $5)",
            rig.Connection))
        {
            production.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            production.Parameters.Add(new NpgsqlParameter<string> { TypedValue = Db });
            production.Parameters.Add(new NpgsqlParameter<long> { TypedValue = Normal });
            production.Parameters.Add(new NpgsqlParameter<long> { TypedValue = Own });
            production.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(now, DateTimeKind.Unspecified) });
            production.Parameters.Add(new NpgsqlParameter<string> { TypedValue = "(@cutoff_time datetime2(7))SELECT /* " + QueryStoreCollector.SelfQueryMarker + " */ qsrs.plan_id" });
            await production.ExecuteNonQueryAsync(ct);
        }

        /* Not vacuous: both queries' rows are stored, so what hides query 23 is the readers. */
        await using (var count = new NpgsqlCommand("SELECT count(DISTINCT query_id) FROM query_store_stats WHERE server_id = $1 AND query_text IS NULL", rig.Connection))
        {
            count.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            Assert.Equal(2L, await count.ExecuteScalarAsync(ct));
        }

        var start = now.AddHours(-24);
        var end = now.AddMinutes(1);

        var top = await DarlingDataReader.GetQueryStoreTopAsync(rig.Postgres, ServerId, start, end, 10, DatabaseFilter.All, ct);
        Assert.Equal([Normal], top.Select(r => r.QueryId).Distinct().ToList());

        await using var viewer = new ViewerDataService(rig.Scratch.ConnectionString);
        var grid = await viewer.GetQueryStoreTopQueriesAsync(ServerId, start, end, 10, null, null, null, ct);
        Assert.Equal([Normal], grid.Select(r => r.QueryId).Distinct().ToList());

        var aborts = await DarlingQueryStoreAbortsReader.ReadAsync(rig.Postgres, ServerId, start, end, 10, DatabaseFilter.All, ct);
        Assert.Equal([Normal], aborts.Rows.Select(r => r.QueryId).ToList());

        var comparison = await viewer.GetQueryStoreComparisonAsync(ServerId, start, end, start.AddHours(-24), start, null, ct);
        var hash = "0x" + Normal.ToString("X8", System.Globalization.CultureInfo.InvariantCulture);
        Assert.Equal([hash], comparison.Select(r => r.QueryHash).ToList());
    }
}
