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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10417: the Query Store top read's split head names the columns the ranking reads in place of <c>*</c>. The test runs the statement as it
/// was before (the product's own text with the head's select list put back to <c>*</c>) and the shipped statement over one seeded store,
/// with the same parameters, and the rows must be equal for a one-database call, an all-database call, an outcome filter, a module filter
/// and an empty window. The seed adds what a narrow list could change: a NULL module and replica role, a second database, an Aborted row
/// beside a Regular one of the same plan, ties in the ranking cost, last executions a microsecond apart, and two plans for one query.
/// Delete this after the next release (#10206).
/// </summary>
/* #1776 own-store: every test takes its own scratch database through ScratchPostgres, so nothing here shares rows with another test. */
public sealed class QueryStoreTopSplitColumnsDifferentialLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The select list the shipped head projects, as it reads in <c>DarlingDataReader</c>. The old text is the shipped statement with this put back to the head it had.</summary>
    private const string NewSelectList =
        "database_name, query_id, plan_id, query_hash, execution_type_desc, module_name, replica_role, execution_count, avg_duration_us, "
        + "avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, last_execution_time, query_plan_hash, 1 AS rn";

    /// <summary>The split head before #10417 (the 3.14.0 text): <c>SELECT *, 1 AS rn</c> in both arms.</summary>
    private static string OldSql()
    {
        var shipped = DarlingDataReader.QueryStoreTopTableSplitSql;
        Assert.Contains(NewSelectList, shipped);
        var old = shipped.Replace(NewSelectList, "*, 1 AS rn", StringComparison.Ordinal);
        Assert.NotEqual(shipped, old);
        return old;
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task SeedExtrasAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        var start = end.AddHours(-24);
        var wide = QueryStoreTopSplitLiveTests.Wide;
        var server = QueryStoreTopSplitLiveTests.ServerId;
        await using var command = new NpgsqlCommand(string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO {wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     module_name, replica_role, query_hash, query_plan_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, runtime_stats_interval_id, interval_start_time_utc)
VALUES
    -- another database, same shape of row: a one-database call must not return it
    (timestamp '{Ts(start.AddHours(3))}', {server}, 'other', 1, 1, 'Regular', timestamp '{Ts(start.AddHours(2).AddMinutes(10))}', timestamp '{Ts(start.AddHours(2).AddMinutes(50))}',
     'dbo.p_other', 'PRIMARY', '0xaa', '0xbb', 40, 5000, 4000, 300, 3, 2, 7, 501, timestamp '{Ts(start.AddHours(2))}'),
    -- two plans of one query, one with a NULL module and replica role, and an Aborted row beside a Regular one of plan 1
    (timestamp '{Ts(start.AddHours(4))}', {server}, 'db', 90001, 1, 'Regular', timestamp '{Ts(start.AddHours(3).AddMinutes(10))}', timestamp '{Ts(start.AddHours(3).AddMinutes(50))}',
     NULL, NULL, '0xc1', '0xd1', 10, 2000, 1500, 100, 1, 0, 3, 601, timestamp '{Ts(start.AddHours(3))}'),
    (timestamp '{Ts(start.AddHours(4))}', {server}, 'db', 90001, 2, 'Regular', timestamp '{Ts(start.AddHours(3).AddMinutes(10))}', timestamp '{Ts(start.AddHours(3).AddMinutes(50))}',
     'dbo.p_main', 'PRIMARY', '0xc1', '0xd2', 10, 2000, 1500, 100, 1, 0, 3, 601, timestamp '{Ts(start.AddHours(3))}'),
    (timestamp '{Ts(start.AddHours(4))}', {server}, 'db', 90001, 1, 'Aborted', timestamp '{Ts(start.AddHours(3).AddMinutes(10))}', timestamp '{Ts(start.AddHours(3).AddMinutes(50))}',
     'dbo.p_main', 'SECONDARY', '0xc1', '0xd1', 4, 9000, 100, 50, 0, 0, 0, 601, timestamp '{Ts(start.AddHours(3))}'),
    -- ties in the ranking cost (executions times duration) and last executions one microsecond apart
    (timestamp '{Ts(start.AddHours(6))}', {server}, 'db', 90002, 1, 'Regular', timestamp '{Ts(start.AddHours(5).AddMinutes(10))}', timestamp '{Ts(start.AddHours(5).AddMinutes(50))}',
     'dbo.p_tie', 'PRIMARY', '0xe1', '0xf1', 10, 100000, 1, 1, 1, 1, 1, 602, timestamp '{Ts(start.AddHours(5))}'),
    (timestamp '{Ts(start.AddHours(6))}', {server}, 'db', 90003, 1, 'Regular', timestamp '{Ts(start.AddHours(5).AddMinutes(10))}', timestamp '{Ts(start.AddHours(5).AddMinutes(50).AddTicks(10))}',
     'dbo.p_tie', 'PRIMARY', '0xe2', '0xf2', 10, 100000, 1, 1, 1, 1, 1, 602, timestamp '{Ts(start.AddHours(5))}');
ANALYZE {wide};"), connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static object?[] Parameters(DateTime windowStart, DateTime windowEnd, string[]? databases, string? outcome, string? module) =>
        [QueryStoreTopSplitLiveTests.ServerId, DateTime.SpecifyKind(windowStart, DateTimeKind.Unspecified), DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified), 500, databases, outcome, module, TopFill.FirstCandidates(500)];

    private static async Task RunAsync(Func<NpgsqlConnection, DateTime, CancellationToken, Task> body)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10417 live test.");
        var ct = TestContext.Current.CancellationToken;
        var end = LiveClock.AnchoredEnd();
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = await QueryStoreTopSplitLiveTests.OpenAsync(scratch, ct);
            await QueryStoreTopSplitLiveTests.SeedAsync(connection, end, ct);
            await SeedExtrasAsync(connection, end, ct);
            await QueryStoreBackgroundIndexesLiveTests.EnsureAllAsync(connection, ct);
            await using (var analyze = new NpgsqlCommand($"ANALYZE {QueryStoreTopSplitLiveTests.Wide}", connection))
            {
                await analyze.ExecuteNonQueryAsync(ct);
            }

            await body(connection, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public Task TheNarrowSplitHead_ReturnsTheRowsOfTheStarHead_ForEveryFilter() => RunAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var oldSql = OldSql();
        var newSql = DarlingDataReader.QueryStoreTopTableSplitSql;

        var oneDatabase = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, ["db"], null, null), cancellationToken: ct);
        var allDatabases = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, null, null, null), cancellationToken: ct);
        var aborted = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, ["db"], "Aborted", null), cancellationToken: ct);
        var module = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start, end, null, null, "dbo.p_main"), cancellationToken: ct);
        var empty = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, newSql, Parameters(start.AddDays(-30), start.AddDays(-29), ["db"], null, null), cancellationToken: ct);

        /* Non-vacuous: the window holds the seed's rows, the second database adds one, the filters pick their own, the far window returns only the candidate-count row the statement always ends with. */
        Assert.True(oneDatabase > QueryStoreTopSplitLiveTests.WindowRows, $"one database: {oneDatabase}");
        Assert.True(allDatabases > oneDatabase, $"all databases {allDatabases} against one {oneDatabase}");
        Assert.Equal(1, aborted);
        Assert.Equal(2, module);
        Assert.Equal(1, empty);
    });

    /// <summary>The self-statement slot (<c>/*SELFKEY:deduped*/</c>) is a comment until WithRankedKeyTest fills it, and then reads database_name and query_id of <c>deduped</c>: the narrow list has to carry both.</summary>
    [Fact]
    public Task TheNarrowSplitHead_ReturnsTheRowsOfTheStarHead_WithTheSelfKeyTestInPlace() => RunAsync(async (connection, end, ct) =>
    {
        var start = end.AddHours(-24);
        var parameters = Parameters(start, end, null, null, null);
        var before = await StoreQueryDifferential.AssertSameRowsAsync(connection, OldSql(), DarlingDataReader.QueryStoreTopTableSplitSql, parameters, cancellationToken: ct);
        await using (var key = new NpgsqlCommand($"INSERT INTO {QueryStoreSelfKeys.TableName} (server_id, database_name, query_id) VALUES ({QueryStoreTopSplitLiveTests.ServerId}, 'db', 1), ({QueryStoreTopSplitLiveTests.ServerId}, 'other', 1)", connection))
        {
            await key.ExecuteNonQueryAsync(ct);
        }

        var after = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, QueryStoreSelfStatement.WithRankedKeyTest(OldSql()), QueryStoreSelfStatement.WithRankedKeyTest(DarlingDataReader.QueryStoreTopTableSplitSql), parameters, cancellationToken: ct);

        /* Non-vacuous: the two keys name two ranked rows, which the key test removes from both statements. */
        Assert.Equal(before - 2, after);
    });

    /// <summary>The tag token (<c>/*TAG:hash:query_hash*/</c>) is a comment until Apply turns it into the map test over the query_hash of <c>deduped</c>: the narrow list has to carry it.</summary>
    [Fact]
    public Task TheNarrowSplitHead_ReturnsTheRowsOfTheStarHead_WithATagFilterApplied() => RunAsync(async (connection, end, ct) =>
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, QueryStoreTopSplitLiveTests.ServerId, "a10417-tag", ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.query_tags (name) VALUES ('T10417')");
        await DarlingMcpTestData.ExecAsync(
            connection, ct,
            "INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source) SELECT $1, 'hash', '0xc1', id, 'rule' FROM config.query_tags WHERE name = 'T10417'",
            QueryStoreTopSplitLiveTests.ServerId);
        int tagId;
        await using (var read = new NpgsqlCommand("SELECT id FROM config.query_tags WHERE name = 'T10417'", connection))
        {
            tagId = (int)(await read.ExecuteScalarAsync(ct))!;
        }

        var filter = new QueryTagFilter([tagId], false, false, "T10417");
        var start = end.AddHours(-24);
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection,
            QueryTagReadJoin.Apply(OldSql(), QueryStoreTopSplitLiveTests.ServerId, filter),
            QueryTagReadJoin.Apply(DarlingDataReader.QueryStoreTopTableSplitSql, QueryStoreTopSplitLiveTests.ServerId, filter),
            Parameters(start, end, null, null, null),
            cancellationToken: ct);

        /* Non-vacuous: the three runtime-stats rows of query 90001 carry hash 0xc1, and nothing else is tagged. */
        Assert.Equal(3, rows);
    });
}
