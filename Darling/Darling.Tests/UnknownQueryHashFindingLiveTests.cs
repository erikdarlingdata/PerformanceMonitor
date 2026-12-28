/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13879: statements without a query hash are not one query. They make no BAD_ACTOR and no parameter-sensitive plan, and a drill-down list
/// keeps their row without the text of one of them.
/// </summary>
[Collection("live-postgres")]
public sealed class UnknownQueryHashFindingLiveTests
{
    private const int ServerId = -1387900;
    private const string Known = "0x13879ABCDEF01234";
    private const string Zero = "0x0000000000000000";
    private const string Database = "Hash13879Db";

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = "Hash13879Srv",
        TimeRangeStart = WindowEnd.AddHours(-4),
        TimeRangeEnd = WindowEnd,
    };

    /// <summary>Seeds one costly, parameter-sensitive row for a real hash, the all-zero hash, the empty one and NULL, and runs the body.</summary>
    private static async Task RunSeededAsync(Func<NpgsqlDataSource, Task> body)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the unknown query hash tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection))
            await setPath.ExecuteNonQueryAsync(ct);
        await DeleteTestRowsAsync(connection, ct);

        try
        {
            foreach (var hash in new[] { Known, Zero, "", null })
            {
                await using var command = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, creation_time, plan_handle, query_text,
     execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb, min_spills, max_spills, max_dop,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_spills)
VALUES ($1, $2, $3, 'Hash13879Srv', $4, $5, '0x13879PLAN', $6, '0x13879HANDLE', $7,
        5000, 20000, 20000000, 1024, 1048576, 0, 50, 1, 1000, 500000000, 900000000, 100000000, 400)", connection);
                command.Parameters.AddWithValue(PerformanceMonitor.Collectors.CollectionIdGenerator.Next());
                command.Parameters.AddWithValue(WindowEnd.AddMinutes(-30));
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(Database);
                command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Text, (object?)hash ?? DBNull.Value);
                command.Parameters.AddWithValue(WindowEnd.AddDays(-3));
                command.Parameters.AddWithValue("SELECT " + (hash ?? "none"));
                await command.ExecuteNonQueryAsync(ct);
            }

            await using var postgres = NpgsqlDataSource.Create(connectionString!);
            await body(postgres);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    private static async Task DeleteTestRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("DELETE FROM query_stats WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(ServerId);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public Task OnlyAStatementWithAHash_IsABadActorOrParameterSensitive() => RunSeededAsync(async postgres =>
    {
        var facts = await new PgFactCollector(postgres).CollectFactsAsync(Context());

        Assert.Equal(["BAD_ACTOR_" + Known], facts.Where(f => f.Key.StartsWith("BAD_ACTOR_", StringComparison.Ordinal)).Select(f => f.Key));
        Assert.Equal(1, Assert.Single(facts, f => f.Key == "PARAMETER_SENSITIVITY").Metadata["offender_count"]);
    });

    [Fact]
    public Task ADrillDownList_KeepsTheRowOfUnknownHashes_WithoutTheTextOfOne() => RunSeededAsync(async postgres =>
    {
        var collector = new PgDrillDownCollector(postgres);

        foreach (var (key, list) in new[] { ("CPU_SQL_PERCENT", "top_cpu_queries"), ("QUERY_SPILLS", "top_spilling_queries") })
        {
            var rows = await RowsAsync(collector, key, list);
            Assert.Equal(4, rows.Count);
            foreach (var row in rows)
            {
                var hash = row.GetProperty("query_hash").GetString();
                Assert.Equal(hash == Known ? "SELECT " + Known : QueryHashIdentity.SharedText, row.GetProperty("query_text").GetString());
            }
        }

        var sensitive = await RowsAsync(collector, "PARAMETER_SENSITIVITY", "parameter_sensitive_queries");
        Assert.Equal([Known], sensitive.Select(r => r.GetProperty("query_hash").GetString()));
    });

    private static async Task<List<JsonElement>> RowsAsync(PgDrillDownCollector collector, string key, string list)
    {
        var finding = new AnalysisFinding { RootFactKey = key, StoryPath = key, PathKeys = [key], Severity = 1.0 };
        await collector.EnrichFindingsAsync([finding], Context());
        Assert.NotNull(finding.DrillDown);
        return [.. JsonSerializer.SerializeToElement(finding.DrillDown[list]).EnumerateArray()];
    }
}
