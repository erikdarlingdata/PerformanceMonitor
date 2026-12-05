/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10417: the raw read of <c>get_query_store_aborts</c> first finds the keys with a failed run and numbers only their rows, and the start
/// path builds the two indexes that the top read's text fallback and that first step read through. The aborts read is run over one seeded
/// store beside the statement as it was before (the old head as a literal, the product's own tail), for one database, all databases, a
/// window with failed runs and a window with none, and the rows must be equal. The indexes are built by the start pass and not by the
/// hourly one, are valid, and each is the one the planner names for its read. The old head is the 3.14.0 text. Delete the differential
/// after the next release (#10206).
/// </summary>
/* #1776 own-store: every test takes its own scratch database through ScratchPostgres, so nothing here shares rows with another test. */
public sealed class QueryStoreStartIndexesLiveTests
{
    private const int ServerId = 104170;
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static long s_collectionId = 8_000_000;

    /// <summary>The raw head of <see cref="DarlingQueryStoreAbortsReader.RawSql"/> as 3.14.0 has it: every row of the server in the window is numbered.</summary>
    private static readonly string OldHead = $@"WITH deduped AS (
    SELECT
        database_name, query_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM query_store_stats
    WHERE server_id = $1
    AND   {QueryStoreIntervalWide.IntervalStartExpressionSql} >= $2
    AND   {QueryStoreIntervalWide.IntervalStartExpressionSql} < $3
    AND   collection_time >= $2 - {QueryStoreIntervalWide.CollectionFloorSlackSql}
    AND   collection_time <= $3 + {QueryStoreIntervalWide.CollectionCeilingSql}
    AND   ($5::text[] IS NULL OR database_name = ANY($5))
),
";

    /// <summary>The 3.14.0 statement: the old head and the tail as the product has it, from <c>ranked AS (</c> on.</summary>
    private static string OldSql()
    {
        var shipped = DarlingQueryStoreAbortsReader.RawSql;
        var tailAt = shipped.IndexOf("ranked AS (", StringComparison.Ordinal);
        Assert.True(tailAt > 0, "the shipped statement carries the ranked CTE");
        return OldHead + shipped.Substring(tailAt);
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task InsertAsync(
        NpgsqlConnection connection, string database, long queryId, long planId, long intervalId, DateTime collectionTime, long executions, string outcome, CancellationToken ct, DateTime? firstExecution = null)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, query_hash, plan_id, runtime_stats_interval_id,
     first_execution_time, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, is_forced_plan, execution_type_desc)
VALUES ($1, $2, $3, 'a10417', $4, $5, $6, $7, $8, COALESCE($11, $2), $2, $9, 5000, 5000, FALSE, $10)", connection);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = Interlocked.Increment(ref s_collectionId) });
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp(collectionTime));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = database });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = queryId });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = "0x" + queryId.ToString(CultureInfo.InvariantCulture) });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = planId });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = intervalId });
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = executions });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = outcome });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = firstExecution is { } f ? DateTime.SpecifyKind(f, DateTimeKind.Unspecified) : DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Database A: query 1 has Regular runs and an Aborted interval collected twice (the dedupe keeps the newer), query 2 is Regular only, query 3
    /// is Exception only, query 4 has an Aborted run with a Regular run in a second plan, and query 7 has its Aborted run before the window.
    /// Database B: query 5 is Aborted, query 6 is Regular only, and query 1 is Regular only (the same id as A's failing query).
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "a10417-aborts", ct);
        var t = end.AddHours(-2);
        await InsertAsync(connection, "A", 1, 11, 1, t, 10, "Regular", ct);
        await InsertAsync(connection, "A", 1, 11, 2, t.AddMinutes(1), 2, "Aborted", ct, t.AddMinutes(1));
        await InsertAsync(connection, "A", 1, 11, 2, t.AddMinutes(2), 4, "Aborted", ct, t.AddMinutes(1));
        await InsertAsync(connection, "A", 2, 21, 1, t, 500, "Regular", ct);
        await InsertAsync(connection, "A", 3, 31, 1, t, 7, "Regular", ct);
        await InsertAsync(connection, "A", 3, 31, 2, t, 3, "Exception", ct);
        await InsertAsync(connection, "A", 4, 41, 1, t, 90, "Regular", ct);
        await InsertAsync(connection, "A", 4, 42, 1, t, 2, "Aborted", ct);
        await InsertAsync(connection, "A", 7, 71, 1, t, 40, "Regular", ct);
        await InsertAsync(connection, "A", 7, 71, 2, end.AddHours(-30), 5, "Aborted", ct);
        await InsertAsync(connection, "B", 5, 51, 1, t, 6, "Aborted", ct);
        await InsertAsync(connection, "B", 6, 61, 1, t, 60, "Regular", ct);
        await InsertAsync(connection, "B", 1, 11, 1, t, 80, "Regular", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_stats");
    }

    private static object?[] Parameters(DateTime windowStart, DateTime windowEnd, string[]? databases) =>
        [ServerId, DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified), 100, databases];

    private static async Task RunAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10417 aborts and index live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = await QueryStoreTopSplitLiveTests.OpenAsync(scratch, ct);
            await SeedAsync(connection, end, ct);
            await body(connection, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public Task TheAbortsRawRead_ReturnsTheRowsOfTheReadThatNumberedEveryRow() => RunAsync(async (connection, end, ct) =>
    {
        var oldSql = OldSql();
        var newSql = DarlingQueryStoreAbortsReader.RawSql;
        var start = end.AddHours(-6);

        var allDatabases = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, null), cancellationToken: ct);
        var oneDatabase = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, ["A"]), cancellationToken: ct);
        var otherDatabase = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, ["B"]), cancellationToken: ct);
        var noFailures = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, ["NoSuchDatabase"]), cancellationToken: ct);
        var emptyWindow = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start.AddDays(-30), start.AddDays(-29), null), cancellationToken: ct);
        var wideWindow = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(end.AddHours(-40), end, null), cancellationToken: ct);

        /* Non-vacuous: A's queries 1, 3 and 4 and B's query 5 fail inside the window, and query 7 joins them only when the window reaches back 30 hours. */
        Assert.Equal(4, allDatabases);
        Assert.Equal(3, oneDatabase);
        Assert.Equal(1, otherDatabase);
        Assert.Equal(0, noFailures);
        Assert.Equal(0, emptyWindow);
        Assert.Equal(5, wideWindow);
    });

    [Fact]
    public Task TheAbortsRawRead_KeepsTheRegularRowsOfAFailingQuery_AsItsDenominator() => RunAsync(async (connection, end, ct) =>
    {
        await using var command = new NpgsqlCommand(DarlingQueryStoreAbortsReader.RawSql, connection);
        var parameters = Parameters(end.AddHours(-6), end, ["A"]);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp((DateTime)parameters[1]!));
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp((DateTime)parameters[2]!));
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 100 });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = new[] { "A" } });
        var totals = new Dictionary<long, (long Regular, long Aborted, long Total)>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                totals[reader.GetInt64(reader.GetOrdinal("query_id"))] = (
                    reader.GetInt64(reader.GetOrdinal("regular_runs")), reader.GetInt64(reader.GetOrdinal("aborted_runs")), reader.GetInt64(reader.GetOrdinal("total_runs")));
            }
        }

        /* Query 1: 10 Regular runs, and the Aborted interval counted once at its newer 4 runs. Query 4: 90 Regular runs and 2 Aborted. */
        Assert.Equal((10L, 4L, 14L), totals[1]);
        Assert.Equal((90L, 2L, 92L), totals[4]);
        Assert.False(totals.ContainsKey(2), "a Regular-only query is not listed");
    });

    private static async Task<bool> IndexValidAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) > 0 AND bool_and(i.indisvalid) FROM pg_index AS i JOIN pg_class AS c ON c.oid = i.indexrelid WHERE c.relname = $1", connection);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task<bool> IndexExistsAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT count(*) FROM pg_class WHERE relname = $1 AND relkind IN ('i', 'I')", connection);
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
        return (long)(await command.ExecuteScalarAsync(ct))! > 0;
    }

    /// <summary>The plan of <paramref name="sql"/> as text, with sequential scans off so the planner names the index it would use when one applies.</summary>
    private static async Task<string> PlanAsync(NpgsqlConnection connection, string sql, IReadOnlyList<object?> parameters, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "SET enable_seqscan = off");
        try
        {
            await using var command = new NpgsqlCommand("EXPLAIN (COSTS OFF) " + sql, connection);
            for (var i = 0; i < parameters.Count; i++)
            {
                command.Parameters.Add(parameters[i] switch
                {
                    null => new NpgsqlParameter { NpgsqlDbType = i == 4 ? NpgsqlDbType.Array | NpgsqlDbType.Text : NpgsqlDbType.Text, Value = DBNull.Value },
                    DateTime d => QueryStoreTopSplitLiveTests.Timestamp(d),
                    int n => new NpgsqlParameter<int> { TypedValue = n },
                    var other => new NpgsqlParameter { Value = other },
                });
            }

            var lines = new List<string>();
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }

            return string.Join("\n", lines);
        }
        finally
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "RESET enable_seqscan");
        }
    }

    /// <summary>A store with many keys, a few with failed runs, and text inline for some of them, so each index has rows to choose over.</summary>
    private static async Task SeedManyAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, "a10417-plans", ct);
        await DarlingMcpTestData.ExecAsync(
            connection, ct,
            string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO collect.query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, query_hash, plan_id, runtime_stats_interval_id,
     first_execution_time, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us, is_forced_plan, execution_type_desc, query_text)
SELECT 9000000 + g, timestamp '{Ts(end.AddHours(-3))}' + make_interval(secs => g % 5000), {ServerId}, 'a10417', 'db' || (g % 3), g % 400, '0x' || (g % 400), g % 7, g % 7,
       timestamp '{Ts(end.AddHours(-3))}', timestamp '{Ts(end.AddHours(-3))}', 5, 5000, 5000, FALSE,
       CASE WHEN g % 97 = 0 THEN 'Aborted' WHEN g % 211 = 0 THEN 'Exception' ELSE 'Regular' END,
       CASE WHEN g % 5 = 0 THEN 'text ' || (g % 400) END
FROM generate_series(1, 20000) AS g"));
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_stats");
    }

    [Fact]
    public Task TheStartPass_BuildsTheTwoIndexes_AndTheHourlyPassDoesNot() => RunAsync(async (connection, end, ct) =>
    {
        var names = new[] { PgTableTuning.QueryStoreTextLookupIndexName, PgTableTuning.QueryStoreFailingRowIndexName };
        foreach (var name in names)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DROP INDEX IF EXISTS collect." + name);
        }

        await PgTableTuning.ApplyAsync(connection, NullLogger.Instance, hourly: true, ct);
        foreach (var name in names)
        {
            Assert.False(await IndexExistsAsync(connection, name, ct), name + ": the hourly pass builds no index");
        }

        await TuningStartPasses.ConvergeAsync(connection, ct);
        foreach (var name in names)
        {
            Assert.True(await IndexValidAsync(connection, name, ct), name + ": the start pass builds it and it is valid");
        }
    });

    [Fact]
    public Task TheAbortsRawRead_ReadsItsFailingKeysThroughTheFailingRowIndex() => RunAsync(async (connection, end, ct) =>
    {
        await SeedManyAsync(connection, end, ct);
        await TuningStartPasses.ConvergeAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_stats");

        var plan = await PlanAsync(connection, DarlingQueryStoreAbortsReader.RawSql, Parameters(end.AddHours(-6), end, null), ct);
        Assert.Contains(PgTableTuning.QueryStoreFailingRowIndexName, plan, StringComparison.Ordinal);
    });

    [Fact]
    public Task TheTopRead_ReadsItsInlineTextFallbackThroughTheTextLookupIndex() => RunAsync(async (connection, end, ct) =>
    {
        await SeedManyAsync(connection, end, ct);
        await TuningStartPasses.ConvergeAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_store_stats");

        var parameters = new object?[] { ServerId, DateTime.SpecifyKind(end.AddHours(-6), DateTimeKind.Unspecified), DateTime.SpecifyKind(end, DateTimeKind.Unspecified), 500, null, null, null, TopFill.FirstCandidates(500) };
        var plan = await PlanAsync(connection, DarlingDataReader.QueryStoreTopSql, parameters, ct);
        Assert.Contains(PgTableTuning.QueryStoreTextLookupIndexName, plan, StringComparison.Ordinal);
    });
}
