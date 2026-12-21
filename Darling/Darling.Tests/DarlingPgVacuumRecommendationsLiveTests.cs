/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12362 part A: <c>get_pg_autovacuum_health</c> returns the <c>recommendations</c> section for a seeded table that fell behind, through the store's
/// own reads. A mixed-case table proves the statement is quoted, and a table behind in only two samples proves it gets none.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPgVacuumRecommendationsLiveTests
{
    private const int ServerId = -853923;
    private const string ServerName = "pg-vacuum-advice-e2e";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ATableBehindInThreeSamples_ComesBackWithItsAlterTable_AndAnotherBehindInTwoDoesNot()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* behind: dead tuples over the 200,050 trigger at every one of four samples. */
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "OrderLines", deadTuples: 300_000 + i * 1_000, vacuumThreshold: 200_050);
            }

            /* twice: over the trigger in two samples and under it in two. */
            await SeedAsync(connection, ct, MinutesAgo(40), "twice", deadTuples: 300_000, vacuumThreshold: 200_050);
            await SeedAsync(connection, ct, MinutesAgo(30), "twice", deadTuples: 300_000, vacuumThreshold: 200_050);
            await SeedAsync(connection, ct, MinutesAgo(20), "twice", deadTuples: 100, vacuumThreshold: 200_050);
            await SeedAsync(connection, ct, MinutesAgo(10), "twice", deadTuples: 100, vacuumThreshold: 200_050);

            var payload = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement;

            var section = payload.GetProperty("recommendations");
            Assert.Equal("statistics views only", section.GetProperty("basis").GetString()!.Split(',', '.')[0]);
            Assert.Contains("very large tables", section.GetProperty("large_table_note").GetString(), StringComparison.Ordinal);

            var item = Assert.Single(section.GetProperty("items").EnumerateArray());
            Assert.Equal("per_table_trigger", item.GetProperty("kind").GetString());
            Assert.Equal(
                "ALTER TABLE \"public\".\"OrderLines\" SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);",
                item.GetProperty("sql").GetString());
            Assert.Equal(4, item.GetProperty("numbers").GetProperty("samples_past_trigger").GetInt32());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static DateTime MinutesAgo(int minutes) =>
        DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-minutes));

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string tableName, long deadTuples, long vacuumThreshold) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, vacuum_threshold, mods_since_analyze, analyze_threshold,
     inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled, total_bytes, autovacuum_count)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc),
            ServerId, ServerName, "appdb", "public", tableName,
            1_000_000L, deadTuples, vacuumThreshold, 0L, 500L,
            0L, 200_000L, false, 1_000_000L, 1L);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_autovacuum_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
