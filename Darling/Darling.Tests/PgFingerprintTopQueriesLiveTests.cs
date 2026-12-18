/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12050: the statement fingerprint on <c>get_pg_top_queries</c> rows, its <c>group_by=fingerprint</c> grouping across the databases of one
/// server, and the slower-database signal on <c>get_query_fleet_summary</c>'s PostgreSQL arm.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgFingerprintTopQueriesLiveTests
{
    private static readonly DateTime H = new(2026, 11, 18, 3, 0, 0, DateTimeKind.Unspecified);
    private const string AsOf = "2026-11-18T04:30:00Z";
    private const string Shared = "SELECT a FROM t WHERE id = $1";
    private const string Other = "SELECT b FROM t WHERE id = $1";

    private static string Sha256(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant();

    private static long _collectionId;

    private static Task SeedServersAsync(NpgsqlConnection c, CancellationToken ct) =>
        ExecAsync(c, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (1, 'pg-a', 'Alpha', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (2, 'pg-b', 'Beta',  TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);

    private static Task WriteTextAsync(NpgsqlDataSource postgres, int serverId, long[] ids, string[] texts, CancellationToken ct) =>
        PgStatementText.WriteFetchAsync(postgres, serverId, ids, texts, new string?[ids.Length], new string?[ids.Length], H, 120, ct);

    /// <summary>One stored sample: the delta is the interval that ended at it, the cumulative calls are the same figure.</summary>
    private static Task StatAsync(NpgsqlConnection c, int serverId, long queryId, long databaseId, string databaseName, int minute, long calls, long totalMs, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
VALUES ({System.Threading.Interlocked.Increment(ref _collectionId)}, '{H.AddMinutes(minute):yyyy-MM-dd HH:mm:ss}', {serverId}, 'pg-{serverId}', {queryId}, {databaseId}, 10, TRUE, {calls}, {totalMs}, {calls},
        {calls}, {totalMs}, {calls}, '{databaseName}')"), ct);

    [Fact]
    public async Task EachTopQueriesRow_CarriesItsStatementFingerprint_AndAWithheldOrUnstoredTextHasNone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* 101 has stored text, 301 is the shared placeholder the sensitive filter writes, 302 has no stored text yet. */
        await WriteTextAsync(postgres, 1, [101, 301], [Shared, PgSensitiveStatementFilter.PlaceholderText], ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", 10, 10, 400, ct);
        await StatAsync(store, 1, 301, 5, "tenant_a", 11, 10, 300, ct);
        await StatAsync(store, 1, 302, 6, "tenant_b", 12, 10, 200, ct);

        var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, "pg-a", 24, as_of: AsOf)).RootElement;

        var rows = root.GetProperty("queries").EnumerateArray().ToDictionary(r => r.GetProperty("queryid").GetString()!);
        Assert.Equal(Sha256(Shared), rows["101"].GetProperty("statement_fingerprint").GetString());
        Assert.Equal(JsonValueKind.Null, rows["301"].GetProperty("statement_fingerprint").ValueKind);
        Assert.Equal(JsonValueKind.Null, rows["302"].GetProperty("statement_fingerprint").ValueKind);
    }

    /// <summary>#12050: statements ran but none has a stored text yet, so the answer is not a true negative: unavailable, not empty.</summary>
    [Fact]
    public async Task GroupByFingerprint_WhenStatementsRanButNoneHasAStoredText_IsUnavailable_NotEmpty()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);
        await StatAsync(store, 1, 302, 6, "tenant_b", 12, 10, 200, ct);

        var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, "pg-a", 24, as_of: AsOf, group_by: "fingerprint")).RootElement;

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
    }

    [Fact]
    public async Task GroupByFingerprint_SumsOneStatementAcrossTheServersDatabases_AndTotalsWhatHasNoFingerprint()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* One statement under four query ids, one per database. Database 8 ran it 10 times, too few to set the spread. Another statement and a
           statement with no stored text run beside them, and the same statement on the other server must not join the sum. */
        await WriteTextAsync(postgres, 1, [101, 102, 103, 105, 104], [Shared, Shared, Shared, Shared, Other], ct);
        await WriteTextAsync(postgres, 2, [201], [Shared], ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", 10, 100, 1_000, ct);
        await StatAsync(store, 1, 102, 6, "tenant_b", 11, 100, 1_000, ct);
        await StatAsync(store, 1, 103, 7, "tenant_c", 12, 60, 3_600, ct);
        await StatAsync(store, 1, 105, 8, "tenant_d", 13, 10, 10_000, ct);
        await StatAsync(store, 1, 104, 5, "tenant_a", 14, 10, 50, ct);
        await StatAsync(store, 1, 302, 6, "tenant_b", 15, 3, 30, ct);
        await StatAsync(store, 2, 201, 5, "tenant_a", 16, 500, 99_999, ct);

        var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, "pg-a", 24, as_of: AsOf, group_by: "fingerprint")).RootElement;

        Assert.Equal("fingerprint", root.GetProperty("group_by").GetString());
        var rows = root.GetProperty("queries").EnumerateArray().ToList();
        Assert.Equal(2, rows.Count);
        var shared = rows[0];
        Assert.Equal(Sha256(Shared), shared.GetProperty("statement_fingerprint").GetString());
        Assert.Equal(4, shared.GetProperty("database_count").GetInt32());
        Assert.Equal(270, shared.GetProperty("calls").GetInt64());
        Assert.Equal(15_600, shared.GetProperty("total_exec_time_ms").GetInt64());
        /* Over the databases with 50 calls or more: 10 ms, 10 ms and 60 ms per call. */
        Assert.Equal(10, shared.GetProperty("fastest_database_mean_exec_time_ms").GetDouble());
        Assert.Equal(60, shared.GetProperty("slowest_database_mean_exec_time_ms").GetDouble());
        Assert.Equal(6, shared.GetProperty("slowest_to_fastest_x").GetDouble());
        Assert.Equal(Sha256(Other), rows[1].GetProperty("statement_fingerprint").GetString());
        Assert.Equal(JsonValueKind.Null, rows[1].GetProperty("slowest_database_mean_exec_time_ms").ValueKind);
        /* The window's total includes the statement with no fingerprint, and that part is named. */
        Assert.Equal(30, root.GetProperty("without_fingerprint_exec_time_ms").GetInt64());
        Assert.Equal(15_680, root.GetProperty("total_exec_time_ms").GetInt64());

        var refused = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(postgres, "pg-a", 24, as_of: AsOf, group_by: "database")).RootElement;
        Assert.Equal("invalid", refused.GetProperty("status").GetString());
    }

    /// <summary>The web page's read of <c>get_pg_top_queries</c>, through the dispatch the page calls, with the query string it sends.</summary>
    private static async Task<JsonElement> WebTopQueriesAsync(NpgsqlDataSource postgres, params (string Key, string Value)[] extra)
    {
        var query = new System.Collections.Generic.List<System.Collections.Generic.KeyValuePair<string, string?>>
        {
            new("server_name", "pg-a"), new("hours_back", "24"), new("as_of", AsOf),
        };
        query.AddRange(extra.Select(e => new System.Collections.Generic.KeyValuePair<string, string?>(e.Key, e.Value)));
        var context = new Microsoft.AspNetCore.Http.DefaultHttpContext();
        context.Request.QueryString = Microsoft.AspNetCore.Http.QueryString.Create(query);
        var json = await PerformanceMonitor.Darling.Service.DarlingWebEndpoints.BuildReadDispatch()["get_pg_top_queries"](context, postgres, null!);
        return JsonDocument.Parse(json).RootElement;
    }

    /// <summary>
    /// #12050: the web Queries tab's "By statement" switch sends <c>group_by=fingerprint</c> and gets the grouped shape (one row per fingerprint, summed over
    /// the databases, with the spread). Without the key, and with <c>group_by=query_id</c>, the read is the per-query rows it always was, now with each row's
    /// fingerprint. A value the tool does not know is refused, not read as the default.
    /// </summary>
    [Fact]
    public async Task TheWebRead_GroupsByFingerprintOnlyWhenAsked_AndTheDefaultStaysPerQuery()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* One statement under two query ids, one per database. */
        await WriteTextAsync(postgres, 1, [101, 102], [Shared, Shared], ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", 10, 100, 1_000, ct);
        await StatAsync(store, 1, 102, 6, "tenant_b", 11, 100, 3_000, ct);

        var grouped = await WebTopQueriesAsync(postgres, ("group_by", "fingerprint"));
        Assert.Equal("fingerprint", grouped.GetProperty("group_by").GetString());
        var groupedRow = Assert.Single(grouped.GetProperty("queries").EnumerateArray());
        Assert.Equal(Sha256(Shared), groupedRow.GetProperty("statement_fingerprint").GetString());
        Assert.Equal(2, groupedRow.GetProperty("database_count").GetInt32());
        Assert.Equal(4_000, groupedRow.GetProperty("total_exec_time_ms").GetInt64());

        foreach (var perQuery in new[]
                 {
                     await WebTopQueriesAsync(postgres),
                     await WebTopQueriesAsync(postgres, ("group_by", "query_id")),
                 })
        {
            Assert.False(perQuery.TryGetProperty("group_by", out _), "the default read has no group_by field");
            var rows = perQuery.GetProperty("queries").EnumerateArray().ToList();
            Assert.Equal(2, rows.Count);
            Assert.All(rows, r => Assert.Equal(Sha256(Shared), r.GetProperty("statement_fingerprint").GetString()));
            Assert.Equal(new[] { "101", "102" }, rows.Select(r => r.GetProperty("queryid").GetString()!).OrderBy(q => q, StringComparer.Ordinal).ToArray());
        }

        var refused = await WebTopQueriesAsync(postgres, ("group_by", "database"));
        Assert.Equal("invalid", refused.GetProperty("status").GetString());
    }

    [Fact]
    public async Task TheFleetArm_FlagsTheDatabaseTwiceAsSlowAsTheMedian_AndOnlyWhenEnoughCallsBackIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101, 102, 103, 104], [Shared, Shared, Shared, Shared], ct);
        await WriteTextAsync(postgres, 2, [201, 202], [Shared, Shared], ct);
        /* Four entries at 10 ms a call and one at 30 ms (3 times the median of 10), and one at 100 ms with only 10 calls (too few to be flagged or to count). */
        await StatAsync(store, 1, 101, 5, "tenant_a", 10, 100, 1_000, ct);
        await StatAsync(store, 1, 102, 6, "tenant_b", 11, 100, 1_000, ct);
        await StatAsync(store, 1, 103, 7, "tenant_c", 12, 100, 3_000, ct);
        await StatAsync(store, 1, 104, 8, "tenant_d", 13, 10, 1_000, ct);
        await StatAsync(store, 2, 201, 5, "tenant_a", 14, 100, 1_000, ct);
        await StatAsync(store, 2, 202, 6, "tenant_b", 15, 100, 1_000, ct);
        await PgStatementFingerprintHourlyBuilder.BuildHoursAsync(store, 1, [H], H, H.AddHours(1), ct);
        await PgStatementFingerprintHourlyBuilder.BuildHoursAsync(store, 2, [H], H, H.AddHours(1), ct);

        var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Sha256(Shared), 24, AsOf, 50, null, ct);
        var answer = JsonDocument.Parse(json).RootElement;

        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        JsonElement Entry(string server, string database) =>
            entries.Single(e => e.GetProperty("server_name").GetString() == server && e.GetProperty("database_name").GetString() == database);
        Assert.Equal(30, Entry("pg-a", "tenant_c").GetProperty("mean_exec_time_ms").GetDouble());
        Assert.Equal(3, Entry("pg-a", "tenant_c").GetProperty("slower_than_median_x").GetDouble());
        Assert.Equal(100, Entry("pg-a", "tenant_d").GetProperty("mean_exec_time_ms").GetDouble());
        Assert.Equal(JsonValueKind.Null, Entry("pg-a", "tenant_d").GetProperty("slower_than_median_x").ValueKind);
        Assert.Equal(JsonValueKind.Null, Entry("pg-a", "tenant_a").GetProperty("slower_than_median_x").ValueKind);
        var signal = answer.GetProperty("slower_database_signal");
        Assert.Equal(5, signal.GetProperty("compared_entries").GetInt32());
        Assert.Equal(10, signal.GetProperty("median_mean_exec_time_ms").GetDouble());
        Assert.Equal(1, signal.GetProperty("flagged_entries").GetInt32());
    }

    [Fact]
    public void TheSignal_NeedsTwiceTheMedianMean_AndAtLeastFiftyCallsOnTheFlaggedEntry()
    {
        /* Exactly twice the median is flagged. */
        var atBar = PgFingerprintSignal.Evaluate([(100, 1_000), (100, 1_000), (100, 2_000)]);
        Assert.Equal(10, atBar.MedianMeanMs);
        Assert.Equal(2, atBar.SlowerThanMedianX[2]);
        Assert.Null(atBar.SlowerThanMedianX[0]);

        /* Just under twice the median is not. */
        Assert.Null(PgFingerprintSignal.Evaluate([(100, 1_000), (100, 1_000), (100, 1_990)]).SlowerThanMedianX[2]);

        /* 49 calls cannot be flagged, however slow, and do not count towards the median. */
        var fewCalls = PgFingerprintSignal.Evaluate([(100, 1_000), (100, 1_000), (49, 49_000)]);
        Assert.Equal(2, fewCalls.ComparedEntries);
        Assert.Null(fewCalls.SlowerThanMedianX[2]);
    }

    [Fact]
    public void TheSignal_NeverFlagsTwoEntries_AndSaysNothingWhenNoEntryHasEnoughCalls()
    {
        /* The median of two is their average, which neither reaches twice. */
        Assert.All(PgFingerprintSignal.Evaluate([(100, 1_000), (100, 90_000)]).SlowerThanMedianX, Assert.Null);

        var none = PgFingerprintSignal.Evaluate([(10, 100), (49, 4_900)]);
        Assert.Null(none.MedianMeanMs);
        Assert.Equal(0, none.ComparedEntries);
    }
}
