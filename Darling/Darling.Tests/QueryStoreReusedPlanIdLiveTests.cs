/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// #14494: a database created again restarts its Query Store ids, and the plan map then holds another statement's plan under a plan_id
/// that older rows still name. Every stored-plan read must answer that plan as not stored, and only when both plan hashes are known.
/// </summary>
public sealed class QueryStoreReusedPlanIdLiveTests
{
    private const int ServerId = 14494;
    private const string ServerName = "reused-plan-id";
    private const string Db = "ReusedDb";
    private const string Collected = "0x2047AB";
    private const string Other = "0xF7EBCD";

    private static string Plan(string label) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.539\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" +
        $"<StmtSimple StatementText=\"SELECT '{label}'\" StatementId=\"1\" StatementType=\"SELECT\" />" +
        "</Statements></Batch></BatchSequence></ShowPlanXML>";

    [Fact]
    public Task APinnedPlanIdOfAnotherPlan_IsUnavailableInBothTools_AndNullForTheOtherReaders() =>
        WithStoreAsync(async (connection, postgres, connectionString, end, ct) =>
        {
            await MapAsync(connection, 225, "other-225", Other, end, ct);
            await FactAsync(connection, end.AddHours(-3), 216, 225, Collected, ct);
            await FactAsync(connection, end.AddHours(-1), 216, 225, null, ct);
            /* The hash sits in the older tier. */
            await MapAsync(connection, 226, "other-226", Other, end, ct);
            await FactAsync(connection, end.AddDays(-3), 217, 226, Collected, ct);

            foreach (var (query, plan) in new[] { (216L, 225L), (217L, 226L) })
            {
                AssertUnavailable(await DarlingMcpPlanTools.AnalyzeQueryStorePlan(postgres, Db, query, ServerName, plan, cancellationToken: ct), plan);
                AssertUnavailable(await DarlingMcpPlanTools.GetQueryStorePlanXml(postgres, Db, query, ServerName, plan, ct), plan);
                Assert.Null(await DarlingStoredPlanReader.ReadQueryStorePlanByIdAsync(postgres, ServerId, Db, query, plan, cancellationToken: ct));
                await using var viewer = new ViewerDataService(connectionString);
                Assert.Null(await viewer.GetQueryStorePlanTextAsync(ServerId, Db, query, plan, cancellationToken: ct));
                /* The plan is opened for a row that ran it, whatever was collected last. */
                Assert.Equal(Plan($"other-{plan}"), await viewer.GetQueryStorePlanTextAsync(ServerId, Db, query, plan, Other, ct));
            }
        });

    [Fact]
    public Task WithoutAPlanId_TheReadWalksOnToThePlanThatStillMatches_OrIsUnavailable() =>
        WithStoreAsync(async (connection, postgres, _, end, ct) =>
        {
            await MapAsync(connection, 12, "other-12", Other, end, ct);
            await FactAsync(connection, end.AddHours(-1), 1, 12, Collected, ct);
            await MapAsync(connection, 11, "own-11", Collected, end, ct);
            await FactAsync(connection, end.AddHours(-5), 1, 11, Collected, ct);
            await MapAsync(connection, 21, "other-21", Other, end, ct);
            await FactAsync(connection, end.AddHours(-1), 2, 21, Collected, ct);

            using (var analysed = JsonDocument.Parse(await DarlingMcpPlanTools.AnalyzeQueryStorePlan(postgres, Db, 1, ServerName, cancellationToken: ct)))
            {
                Assert.Equal($"{Db}:1:11", analysed.RootElement.GetProperty("identifier").GetString());
            }

            Assert.Contains("own-11", await DarlingMcpPlanTools.GetQueryStorePlanXml(postgres, Db, 1, ServerName, cancellationToken: ct), StringComparison.Ordinal);

            AssertUnavailable(await DarlingMcpPlanTools.AnalyzeQueryStorePlan(postgres, Db, 2, ServerName, cancellationToken: ct), 21);
            AssertUnavailable(await DarlingMcpPlanTools.GetQueryStorePlanXml(postgres, Db, 2, ServerName, cancellationToken: ct), 21);
        });

    [Fact]
    public Task EqualHashes_AnUnknownHashOnEitherSide_AndNoCollectedRow_ReturnThePlan() =>
        WithStoreAsync(async (connection, postgres, connectionString, end, ct) =>
        {
            await MapAsync(connection, 31, "plan-31", Collected.ToLowerInvariant(), end, ct);
            await FactAsync(connection, end.AddHours(-1), 3, 31, Collected, ct);
            await MapAsync(connection, 32, "plan-32", null, end, ct);
            await FactAsync(connection, end.AddHours(-1), 3, 32, Collected, ct);
            await MapAsync(connection, 33, "plan-33", Other, end, ct);
            await FactAsync(connection, end.AddHours(-1), 3, 33, null, ct);
            await MapAsync(connection, 34, "plan-34", Other, end, ct);

            await using var viewer = new ViewerDataService(connectionString);
            /* Both ids went to another statement: the newest collected hash is the map's, the older row's is not. */
            Assert.Null(await viewer.GetQueryStorePlanTextAsync(ServerId, Db, 3, 31, Other, ct));
            foreach (var plan in new long[] { 31, 32, 33, 34 })
            {
                Assert.Contains($"plan-{plan}", await DarlingMcpPlanTools.GetQueryStorePlanXml(postgres, Db, 3, ServerName, plan, ct), StringComparison.Ordinal);
                Assert.Equal(Plan($"plan-{plan}"), await viewer.GetQueryStorePlanTextAsync(ServerId, Db, 3, plan, cancellationToken: ct));
            }
        });

    [Fact]
    public Task TheRecentPlansOfAPage_LeaveOutAPlanOfAnotherStatement() =>
        WithStoreAsync(async (connection, postgres, _, end, ct) =>
        {
            await MapAsync(connection, 41, "other-41", Other, end, ct);
            await FactAsync(connection, end.AddHours(-2), 4, 41, Collected, ct);
            await FactAsync(connection, end.AddHours(-1), 4, 41, null, ct);
            await MapAsync(connection, 51, "other-51", Other, end, ct);
            await FactAsync(connection, end.AddDays(-3), 5, 51, Collected, ct);
            await MapAsync(connection, 61, "own-61", Collected.ToLowerInvariant(), end, ct);
            await FactAsync(connection, end.AddHours(-1), 6, 61, Collected, ct);
            await MapAsync(connection, 71, "unknown-71", Other, end, ct);
            await FactAsync(connection, end.AddHours(-1), 7, 71, null, ct);

            var read = await DarlingStoredPlanReader.ReadRecentQueryStorePlansAsync(
                postgres, ServerId, [(Db, 4, 41), (Db, 5, 51), (Db, 6, 61), (Db, 7, 71)], end.AddDays(-7), end, ct);

            Assert.Equal(new RecentQueryStorePlan(41, null), read[(Db, 4)]);
            Assert.Equal(new RecentQueryStorePlan(51, null), read[(Db, 5)]);
            Assert.Equal(new RecentQueryStorePlan(61, Plan("own-61")), read[(Db, 6)]);
            Assert.Equal(new RecentQueryStorePlan(71, Plan("unknown-71")), read[(Db, 7)]);
        });

    [Fact]
    public Task TheActualPlanRead_PrefersThePlanThatStillMatches_AndKeepsTheTextWithoutOne() =>
        WithStoreAsync(async (connection, _, _, end, ct) =>
        {
            /* The newest row of plan 82 knows no hash: the older row's hash still decides. */
            await MapAsync(connection, 82, "other-82", Other, end, ct);
            await FactAsync(connection, end.AddHours(-2), 8, 82, Collected, ct);
            await FactAsync(connection, end.AddHours(-1), 8, 82, null, ct);
            await MapAsync(connection, 81, "own-81", Collected.ToLowerInvariant(), end, ct);
            await FactAsync(connection, end.AddHours(-5), 8, 81, Collected, ct);
            await MapAsync(connection, 91, "other-91", Other, end, ct);
            await FactAsync(connection, end.AddHours(-2), 9, 91, Collected, ct);
            await FactAsync(connection, end.AddHours(-1), 9, 91, null, ct);
            await MapAsync(connection, 101, "unknown-101", Other, end, ct);
            await FactAsync(connection, end.AddHours(-1), 10, 101, null, ct);

            Assert.Equal(("SELECT /*q8*/", Plan("own-81")), await ResolveAsync(connection, 8, ct));
            Assert.Equal(("SELECT /*q9*/", (string?)null), await ResolveAsync(connection, 9, ct));
            Assert.Equal(("SELECT /*q10*/", Plan("unknown-101")), await ResolveAsync(connection, 10, ct));
        });

    private static void AssertUnavailable(string reply, long planId)
    {
        Assert.DoesNotContain("other-", reply, StringComparison.Ordinal);
        using var doc = JsonDocument.Parse(reply);
        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains($"plan_id {planId}", doc.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    private static async Task<(string? Text, string? Plan)> ResolveAsync(NpgsqlConnection connection, long queryId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(DarlingWorker.ResolveStoredQueryStoreForActualPlanSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(Db);
        command.Parameters.AddWithValue(queryId);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (
            reader.IsDBNull(0) ? null : reader.GetString(0),
            PayloadDimensions.ResolveContent(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3)));
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, string, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live reused plan_id test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, null, ct);

        /* The reads count back from the wall clock. */
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await ExecAsync(connection,
            "INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, $3)", ct,
            (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Text, ServerName), (NpgsqlDbType.Timestamp, end));
        await body(connection, postgres, connectionString, end, ct);
    }

    private static long s_collectionId;

    private static Task FactAsync(NpgsqlConnection connection, DateTime at, long queryId, long planId, string? planHash, CancellationToken ct) =>
        ExecAsync(connection,
            @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_text, query_plan_hash, last_execution_time)
              VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $2)", ct,
            (NpgsqlDbType.Bigint, Interlocked.Increment(ref s_collectionId)), (NpgsqlDbType.Timestamp, at), (NpgsqlDbType.Integer, ServerId),
            (NpgsqlDbType.Text, ServerName), (NpgsqlDbType.Text, Db), (NpgsqlDbType.Bigint, queryId), (NpgsqlDbType.Bigint, planId),
            (NpgsqlDbType.Text, $"SELECT /*q{queryId}*/"), (NpgsqlDbType.Text, planHash));

    private static async Task MapAsync(NpgsqlConnection connection, long planId, string label, string? planHash, DateTime seen, CancellationToken ct)
    {
        var digest = PayloadDimensions.Digest(Plan(label));
        await ExecAsync(connection, "INSERT INTO query_plan_dim (digest, query_plan_xml, last_seen) VALUES ($1, $2, $3)", ct,
            (NpgsqlDbType.Bytea, digest), (NpgsqlDbType.Text, Plan(label)), (NpgsqlDbType.Timestamp, seen));
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES ($1, $2, $3, $4, $5, $6)", ct,
            (NpgsqlDbType.Integer, ServerId), (NpgsqlDbType.Text, Db), (NpgsqlDbType.Bigint, planId), (NpgsqlDbType.Bytea, digest),
            (NpgsqlDbType.Text, planHash), (NpgsqlDbType.Timestamp, seen));
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params (NpgsqlDbType Type, object? Value)[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (type, value) in values)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = type, Value = value ?? DBNull.Value });
        }

        Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
    }
}
