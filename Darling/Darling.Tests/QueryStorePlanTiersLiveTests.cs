/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test seeds its own scratch database, so nothing here shares rows with another test and the class is
   deliberately NOT [Collection("live-postgres")]. */
/// <summary>
/// #11556 (gated, DARLING_TEST_PG): the unpinned Query Store plan read looks at the newest day of the query's plans first and at the
/// rest of the lookback only when nothing in that day has content, then at the whole history. The reply is the plan one read over the
/// lookback would give: the newest plan with content, whichever tier holds it. Every time here is counted back from a fixed
/// <c>asOf</c>, never the wall clock.
/// </summary>
public sealed class QueryStorePlanTiersLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the unpinned plan tier live tests.";
    private const string ServerName = "darling-qs-tiers";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "TierDb";
    private static readonly DateTime AsOf = new(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);

    private static string Plan(string label) =>
        "<?xml version=\"1.0\" encoding=\"utf-16\"?>" +
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" +
        $"<StmtSimple StatementText=\"SELECT '{label}'\" StatementId=\"1\" StatementType=\"SELECT\" />" +
        "</Statements></Batch></BatchSequence></ShowPlanXML>";

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, string, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var storeString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(storeString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var postgres = NpgsqlDataSource.Create(storeString);
        try
        {
            await body(connection, postgres, scratch.DatabaseName, ct);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
        }
    }

    private static Task<QueryStorePlanRead?> ReadAsync(NpgsqlDataSource postgres, long queryId, CancellationToken ct) =>
        DarlingStoredPlanReader.ResolveQueryStorePlanAsync(postgres, ServerId, Db, queryId, planId: null, asOf: AsOf, cancellationToken: ct);

    [Fact]
    public Task WhenTheNewestDayHoldsAPlanWithContent_TheReplyIsThatPlan_NotAnOlderOne() =>
        WithStoreAsync(async (connection, postgres, _, ct) =>
        {
            var newest = Plan("newest-day");
            var older = Plan("three-days-back");
            var oldest = Plan("five-days-back");
            await SeedPlanAsync(connection, queryId: 1, planId: 11, newest, AsOf.AddHours(-2), ct);
            await SeedPlanAsync(connection, queryId: 1, planId: 12, older, AsOf.AddDays(-3), ct);
            await SeedPlanAsync(connection, queryId: 1, planId: 13, oldest, AsOf.AddDays(-5), ct);

            var read = await ReadAsync(postgres, 1, ct);
            Assert.NotNull(read);
            Assert.Equal(11, read.PlanId);
            Assert.Equal(newest, read.PlanXml);
        });

    [Fact]
    public Task WhenTheNewestDayHoldsOnlyPlansWithoutContent_TheReplyIsTheNewestOlderPlanWithContent() =>
        WithStoreAsync(async (connection, postgres, _, ct) =>
        {
            var threeDays = Plan("three-days-back");
            var fiveDays = Plan("five-days-back");
            /* Two plans seen in the newest day, neither with content: a NULL-digest marker, and a marker that also ran three days
               back, so its newest row alone puts it first. */
            await SeedMarkerAsync(connection, queryId: 2, planId: 21, AsOf.AddHours(-1), ct);
            await SeedMarkerAsync(connection, queryId: 2, planId: 22, AsOf.AddDays(-3), ct);
            await SeedMarkerAsync(connection, queryId: 2, planId: 22, AsOf.AddHours(-5), ct);
            await SeedPlanAsync(connection, queryId: 2, planId: 23, threeDays, AsOf.AddDays(-3).AddHours(-1), ct);
            await SeedPlanAsync(connection, queryId: 2, planId: 24, fiveDays, AsOf.AddDays(-5), ct);

            var read = await ReadAsync(postgres, 2, ct);
            Assert.NotNull(read);
            Assert.Equal(23, read.PlanId);
            Assert.Equal(threeDays, read.PlanXml);
        });

    [Fact]
    public Task WhenOnlyPlansOlderThanTheLookbackHaveContent_TheReplyIsTheNewestOfThem() =>
        WithStoreAsync(async (connection, postgres, _, ct) =>
        {
            var nineDays = Plan("nine-days-back");
            var twelveDays = Plan("twelve-days-back");
            await SeedMarkerAsync(connection, queryId: 3, planId: 31, AsOf.AddHours(-2), ct);
            await SeedMarkerAsync(connection, queryId: 3, planId: 32, AsOf.AddDays(-3), ct);
            await SeedPlanAsync(connection, queryId: 3, planId: 33, nineDays, AsOf.AddDays(-9), ct);
            await SeedPlanAsync(connection, queryId: 3, planId: 34, twelveDays, AsOf.AddDays(-12), ct);

            var read = await ReadAsync(postgres, 3, ct);
            Assert.NotNull(read);
            Assert.Equal(33, read.PlanId);
            Assert.Equal(nineDays, read.PlanXml);
        });

    [Fact]
    public Task AQueryWithNoPlanWithContentAnywhere_HasNoReply() =>
        WithStoreAsync(async (connection, postgres, _, ct) =>
        {
            await SeedMarkerAsync(connection, queryId: 4, planId: 41, AsOf.AddHours(-2), ct);
            await SeedMarkerAsync(connection, queryId: 4, planId: 42, AsOf.AddDays(-3), ct);
            await SeedMarkerAsync(connection, queryId: 4, planId: 43, AsOf.AddDays(-9), ct);

            Assert.Null(await ReadAsync(postgres, 4, ct));
            Assert.Null(await ReadAsync(postgres, 5, ct));
        });

    /* The statements one read ran, counted on the scratch database by the product's own statement constants: the bounded candidate
       list, the unbounded candidate list and the by-id plan read. A zero from every counter means the counter saw nothing, which the
       bounded count asserts against first in each test (every read runs the bounded list at least once). */
    private sealed record Reads(QueryStorePlanRead? Read, long Bounded, long Unbounded, long ById);

    private static async Task<Reads> CountedReadAsync(NpgsqlDataSource postgres, string databaseName, long queryId, CancellationToken ct)
    {
        using var bounded = new NpgsqlCommandCounter(databaseName, DarlingStoredPlanReader.QueryStorePlanCandidatesSql);
        using var unbounded = new NpgsqlCommandCounter(databaseName, DarlingStoredPlanReader.QueryStorePlanCandidatesUnboundedSql);
        using var byId = new NpgsqlCommandCounter(databaseName, DarlingStoredPlanReader.QueryStorePlanViaMapSql);
        var read = await ReadAsync(postgres, queryId, ct);
        return new Reads(read, bounded.Count, unbounded.Count, byId.Count);
    }

    [Fact]
    public Task AContentPlanInTheNewestDay_CostsOneBoundedCandidateRead_AndNoUnboundedRead() =>
        WithStoreAsync(async (connection, postgres, databaseName, ct) =>
        {
            var newest = Plan("newest-day");
            await SeedPlanAsync(connection, queryId: 6, planId: 61, newest, AsOf.AddHours(-2), ct);
            await SeedPlanAsync(connection, queryId: 6, planId: 62, Plan("three-days-back"), AsOf.AddDays(-3), ct);

            var reads = await CountedReadAsync(postgres, databaseName, 6, ct);
            Assert.NotNull(reads.Read);
            Assert.Equal(61, reads.Read.PlanId);
            Assert.Equal(newest, reads.Read.PlanXml);
            Assert.Equal((1L, 0L, 1L), (reads.Bounded, reads.Unbounded, reads.ById));
        });

    [Fact]
    public Task AContentPlanOnlyInTheOlderTier_CostsTwoBoundedReads_AndResolvesEachPlanOnce() =>
        WithStoreAsync(async (connection, postgres, databaseName, ct) =>
        {
            var threeDays = Plan("three-days-back");
            /* Two plans seen in the newest day with no content, then the first plan with content three days back. The second
               bounded list holds the two slice plans again, and a plan already resolved is not resolved a second time: three by-id
               reads in all, the two slice plans and the plan with content. */
            await SeedMarkerAsync(connection, queryId: 2, planId: 21, AsOf.AddHours(-1), ct);
            await SeedMarkerAsync(connection, queryId: 2, planId: 22, AsOf.AddDays(-3), ct);
            await SeedMarkerAsync(connection, queryId: 2, planId: 22, AsOf.AddHours(-5), ct);
            await SeedPlanAsync(connection, queryId: 2, planId: 23, threeDays, AsOf.AddDays(-3).AddHours(-1), ct);
            await SeedPlanAsync(connection, queryId: 2, planId: 24, Plan("five-days-back"), AsOf.AddDays(-5), ct);

            var reads = await CountedReadAsync(postgres, databaseName, 2, ct);
            Assert.NotNull(reads.Read);
            Assert.Equal(23, reads.Read.PlanId);
            Assert.Equal(threeDays, reads.Read.PlanXml);
            Assert.Equal((2L, 0L, 3L), (reads.Bounded, reads.Unbounded, reads.ById));
        });

    [Fact]
    public Task AContentPlanOlderThanTheLookback_RunsTheUnboundedReadOnce_AndResolvesEachPlanOnce() =>
        WithStoreAsync(async (connection, postgres, databaseName, ct) =>
        {
            var nineDays = Plan("nine-days-back");
            await SeedMarkerAsync(connection, queryId: 3, planId: 31, AsOf.AddHours(-2), ct);
            await SeedMarkerAsync(connection, queryId: 3, planId: 32, AsOf.AddDays(-3), ct);
            await SeedPlanAsync(connection, queryId: 3, planId: 33, nineDays, AsOf.AddDays(-9), ct);
            await SeedPlanAsync(connection, queryId: 3, planId: 34, Plan("twelve-days-back"), AsOf.AddDays(-12), ct);

            var reads = await CountedReadAsync(postgres, databaseName, 3, ct);
            Assert.NotNull(reads.Read);
            Assert.Equal(33, reads.Read.PlanId);
            Assert.Equal(nineDays, reads.Read.PlanXml);
            Assert.Equal((2L, 1L, 3L), (reads.Bounded, reads.Unbounded, reads.ById));
        });

    [Fact]
    public Task ARowAtTheSliceFloorIsInTheSlice_AndARowASecondBeforeItIsNot() =>
        WithStoreAsync(async (connection, postgres, databaseName, ct) =>
        {
            var atFloor = Plan("exactly-at-the-floor");
            var beforeFloor = Plan("a-second-before-the-floor");
            await SeedPlanAsync(connection, queryId: 7, planId: 71, atFloor, AsOf.AddHours(-24), ct);
            await SeedPlanAsync(connection, queryId: 8, planId: 81, beforeFloor, AsOf.AddHours(-24).AddSeconds(-1), ct);

            var inSlice = await CountedReadAsync(postgres, databaseName, 7, ct);
            Assert.NotNull(inSlice.Read);
            Assert.Equal(71, inSlice.Read.PlanId);
            Assert.Equal(atFloor, inSlice.Read.PlanXml);
            Assert.Equal((1L, 0L, 1L), (inSlice.Bounded, inSlice.Unbounded, inSlice.ById));

            var outOfSlice = await CountedReadAsync(postgres, databaseName, 8, ct);
            Assert.NotNull(outOfSlice.Read);
            Assert.Equal(81, outOfSlice.Read.PlanId);
            Assert.Equal(beforeFloor, outOfSlice.Read.PlanXml);
            Assert.Equal((2L, 0L, 1L), (outOfSlice.Bounded, outOfSlice.Unbounded, outOfSlice.ById));
        });

    [Fact]
    public Task TwoSlicePlansWithTheSameNewestRow_TheHigherPlanIdWinsWhenBothHaveContent_AndTheLowerWhenOnlyItDoes() =>
        WithStoreAsync(async (connection, postgres, databaseName, ct) =>
        {
            var higher = Plan("higher-plan-id");
            var lower = Plan("lower-plan-id");
            var lowerOnly = Plan("lower-plan-id-alone");
            var tied = AsOf.AddHours(-2);
            await SeedPlanAsync(connection, queryId: 9, planId: 91, lower, tied, ct);
            await SeedPlanAsync(connection, queryId: 9, planId: 92, higher, tied, ct);
            await SeedPlanAsync(connection, queryId: 10, planId: 101, lowerOnly, tied, ct);
            await SeedMarkerAsync(connection, queryId: 10, planId: 102, tied, ct);

            var both = await CountedReadAsync(postgres, databaseName, 9, ct);
            Assert.NotNull(both.Read);
            Assert.Equal(92, both.Read.PlanId);
            Assert.Equal(higher, both.Read.PlanXml);
            Assert.Equal((1L, 0L, 1L), (both.Bounded, both.Unbounded, both.ById));

            var onlyLower = await CountedReadAsync(postgres, databaseName, 10, ct);
            Assert.NotNull(onlyLower.Read);
            Assert.Equal(101, onlyLower.Read.PlanId);
            Assert.Equal(lowerOnly, onlyLower.Read.PlanXml);
            Assert.Equal((1L, 0L, 2L), (onlyLower.Bounded, onlyLower.Unbounded, onlyLower.ById));
        });

    [Fact]
    public Task ARowNewerThanAsOf_IsInTheSlice_AndItsPlanIsTheNewest() =>
        WithStoreAsync(async (connection, postgres, databaseName, ct) =>
        {
            var future = Plan("newer-than-as-of");
            await SeedPlanAsync(connection, queryId: 11, planId: 111, future, AsOf.AddHours(1), ct);
            await SeedPlanAsync(connection, queryId: 11, planId: 112, Plan("three-days-back"), AsOf.AddDays(-3), ct);

            var reads = await CountedReadAsync(postgres, databaseName, 11, ct);
            Assert.NotNull(reads.Read);
            Assert.Equal(111, reads.Read.PlanId);
            Assert.Equal(future, reads.Read.PlanXml);
            Assert.Equal((1L, 0L, 1L), (reads.Bounded, reads.Unbounded, reads.ById));
        });

    private static async Task SeedPlanAsync(NpgsqlConnection connection, long queryId, long planId, string plan, DateTime collectionTime, CancellationToken ct)
    {
        await InsertFactAsync(connection, collectionTime, queryId, planId, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            PayloadDimensions.Digest(plan), plan, AsOf);
        await InsertMapAsync(connection, planId, PayloadDimensions.Digest(plan), ct);
    }

    /* A map row with a NULL digest: the plan_id was collected and will never have a plan. */
    private static async Task SeedMarkerAsync(NpgsqlConnection connection, long queryId, long planId, DateTime collectionTime, CancellationToken ct)
    {
        await InsertFactAsync(connection, collectionTime, queryId, planId, ct);
        await InsertMapAsync(connection, planId, null, ct);
    }

    private static Task InsertFactAsync(NpgsqlConnection connection, DateTime collectionTime, long queryId, long planId, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_plan_text, query_text)
              VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, $8)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName, Db, queryId, planId, $"SELECT /*q{queryId}*/");

    private static async Task InsertMapAsync(NpgsqlConnection connection, long planId, byte[]? digest, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            @"INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen)
              VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING",
            connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue(planId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bytea, Value = (object?)digest ?? DBNull.Value });
        command.Parameters.AddWithValue("0x11556");
        command.Parameters.AddWithValue(AsOf);
        await command.ExecuteNonQueryAsync(ct);
    }
}
