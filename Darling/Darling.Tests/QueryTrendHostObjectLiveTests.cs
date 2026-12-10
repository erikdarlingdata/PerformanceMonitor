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
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #11325: <c>get_query_trend</c> ties a hash to the host object the <c>group_by: "host_object"</c> rollup joins it into.
///
/// <para><b>The defect.</b> Dynamic SQL with per-value literals splits one statement across many hashes, so one hash's trend is
/// a small share of the procedure's cost. The rollup shows the procedure, but nothing tied the hash a user brought to that row,
/// and an agent that read both still answered that it could not name the query. The rollup's count of distinct hashes is not
/// read by get_query_trend: no index bounds it, and it cost seconds per call.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class QueryTrendHostObjectLiveTests
{
    private const string ServerName = "darling-trend-host-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "inventory";
    private const string Proc = "API.GetInventoryWithLabsV5";

    [Fact]
    public async Task QueryTrend_NamesTheHostObject_AndLeavesAnAdHocHashAlone_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live get_query_trend host-object test.");

        var ct = TestContext.Current.CancellationToken;

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await CleanupAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var succeeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.Naive(DateTime.UtcNow);

            /* One procedure's statement split across four literal variants, a second procedure with one hash, and an ad-hoc hash. */
            await PlantAsync(connection, ct, now.AddMinutes(-9), "0xFRAG1", Proc, 100L);
            await PlantAsync(connection, ct, now.AddMinutes(-8), "0xFRAG2", Proc, 100L);
            await PlantAsync(connection, ct, now.AddMinutes(-7), "0xFRAG3", Proc, 100L);
            await PlantAsync(connection, ct, now.AddMinutes(-6), "0xFRAG4", Proc, 100L);
            await PlantAsync(connection, ct, now.AddMinutes(-5), "0xOTHER1", "dbo.SomethingElse", 40L);
            await PlantAsync(connection, ct, now.AddMinutes(-4), "0xADHOC1", null, 250L);
            /* The same hash text in a different database, under a host object of its own and newer than this database's row,
               must not change the answer for this database. */
            await PlantAsync(connection, ct, now.AddMinutes(-3), "0xFRAG2", "API.GetInventoryWithLabsV5", 100L, database: "otherdb");
            await PlantAsync(connection, ct, now.AddMinutes(-2), "0xFRAG2", "dbo.NotTheSameProc", 100L, database: "otherdb");

            /* The rollup's own answer for the same window: the host object it joins this hash into is the one named. */
            var rolled = await DarlingDataReader.GetTopQueriesByCpuAsync(
                postgres, ServerId, now.AddHours(-24), now.AddMinutes(5), top: 20, databaseName: Db,
                rollUpByHostObject: true, cancellationToken: ct);
            Assert.Single(rolled, r => r.HostObjectName == Proc);

            /* A fragment of the procedure: the host object comes back, with the pointer and without a hash count. */
            var frag = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryTrend(postgres, "0xFRAG2", Db, ServerName)).RootElement;
            Assert.Equal(Proc, frag.GetProperty("host_object").GetString());
            Assert.False(frag.TryGetProperty("host_object_distinct_query_hashes", out _), frag.GetRawText());
            var note = frag.GetProperty("host_object_note").GetString()!;
            Assert.Contains("get_top_queries_by_cpu", note, StringComparison.Ordinal);
            Assert.Contains("host_object", note, StringComparison.Ordinal);
            /* Everything else of the answer is the hash's own history. */
            Assert.Equal(1, frag.GetProperty("data_points").GetInt32());

            var other = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryTrend(postgres, "0xOTHER1", Db, ServerName)).RootElement;
            Assert.Equal("dbo.SomethingElse", other.GetProperty("host_object").GetString());

            /* An ad-hoc hash has no host object: the answer carries none of the host_object keys, as it did before. */
            var adHoc = JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryTrend(postgres, "0xADHOC1", Db, ServerName)).RootElement;
            Assert.Equal(1, adHoc.GetProperty("data_points").GetInt32());
            Assert.False(adHoc.TryGetProperty("host_object", out _), adHoc.GetRawText());
            Assert.False(adHoc.TryGetProperty("host_object_distinct_query_hashes", out _), adHoc.GetRawText());
            Assert.False(adHoc.TryGetProperty("host_object_note", out _), adHoc.GetRawText());

            succeeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, succeeded, async (cleanup, cleanupCt) =>
                await CleanupAsync(cleanup, cleanupCt));
        }
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at,
        string queryHash, string? hostObject, long weight, string database = Db)
    {
        var queryText = "select " + queryHash;
        var digest = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(queryText));
        var sqlHandle = "0xSQLH" + Convert.ToHexString(digest)[..12];

        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name,
                                       query_hash, query_plan_hash, sql_handle, plan_handle, query_text,
                                       query_text_digest, host_object_name, delta_execution_count,
                                       delta_worker_time, delta_elapsed_time, delta_logical_reads, min_dop, max_dop)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, database,
            queryHash, "0xPLANHASH", sqlHandle, "0xPLANH", queryText,
            digest, (object?)hostObject ?? DBNull.Value,
            weight, weight * 1000L, weight * 2000L, weight * 10L, 1, 1);
    }

    private static async Task CleanupAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            $"DELETE FROM query_stats WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId}");
}
