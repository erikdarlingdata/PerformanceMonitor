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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#14503: an empty PostgreSQL deadlock answer says from the server's own counter whether there were none.</summary>
/* #1776 own-store: ScratchPostgres mints a database of its own. */
[Collection("live-postgres")]
public sealed class PgDeadlockEmptyAnswerLiveTests
{
    private const int ServerId = -1450301;
    private const string ServerName = "pg-deadlock-empty-answer";

    /// <summary>The counter of one database, sampled every minute of the last hour. <paramref name="step"/> is what it does
    /// <paramref name="stepMinutesAgo"/>, and <paramref name="firstMinutesAgo"/> is the oldest sample (0: no sample).</summary>
    [Theory]
    [InlineData("flat", 0, 0, 62, "SUCCESS", "empty", "none")]
    [InlineData("flat, no log run succeeded", 0, 0, 62, "ERROR", "empty", "none")]
    [InlineData("rise", 2, 30, 62, "SUCCESS", "unavailable", "counted")]
    [InlineData("rise in the last minutes", 2, 4, 62, "SUCCESS", "unavailable", "counted")]
    [InlineData("rise in a window sampled in part", 2, 10, 30, "SUCCESS", "unavailable", "counted")]
    [InlineData("no sample", 0, 0, 0, "SUCCESS", "empty", "unknown")]
    [InlineData("sampled in part", 0, 0, 30, "SUCCESS", "empty", "unknown")]
    [InlineData("fell", -3, 30, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("statistics reset", 0, 30, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("fell, then rose", -3, 30, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("failover", 12, 30, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("failover, equal counts", 0, 30, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("renamed database", 0, 0, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("dropped database", 0, 0, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("new database with a count", 0, 0, 62, "SUCCESS", "empty", "unknown")]
    [InlineData("new database", 0, 0, 62, "SUCCESS", "empty", "none")]
    public async Task AnEmptyAnswer_GoesByTheServersCounter(
        string scenario, int step, int stepMinutesAgo, int firstMinutesAgo, string logRuns, string status, string answer)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the empty PostgreSQL deadlock answer tests.");

        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);
            await DarlingMcpTestData.AddedLongAgoAsync(connection, ServerId, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT m, $1, $2, 'pg_deadlocks', $3::timestamp - make_interval(mins => m), 12, $4, 0 FROM generate_series(0, 70) AS m",
                ServerId, ServerName, DarlingMcpTestData.Naive(now), logRuns);
            /* Both nodes of a failover have statistics that were never reset. */
            var failover = scenario.StartsWith("failover", StringComparison.Ordinal);
            if (firstMinutesAgo > 0)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, deadlocks, stats_reset)
SELECT m, $3::timestamp - make_interval(mins => m), $1, $2, 'appdb', $8 + CASE WHEN m <= $5 THEN $6 ELSE 0 END,
       CASE WHEN $8 = 0 THEN NULL WHEN $7 AND m <= $5 THEN $3::timestamp - make_interval(mins => $5) ELSE $3::timestamp - interval '30 days' END
FROM generate_series(0, $4) AS m",
                    ServerId, ServerName, DarlingMcpTestData.Naive(now), firstMinutesAgo, stepMinutesAgo, step, scenario == "statistics reset", failover ? 0 : 7);
            }

            const string OtherDatabase = @"INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, deadlocks, stats_reset)
SELECT 100 + m, $3::timestamp - make_interval(mins => m), $1, $2, 'otherdb', ";
            var change = scenario switch
            {
                "fell, then rose" => "UPDATE collect.pg_database_stats SET deadlocks = deadlocks + 2 WHERE server_id = $1 AND collection_id <= 10",
                "renamed database" => "UPDATE collect.pg_database_stats SET database_name = 'renamed', deadlocks = 1 WHERE server_id = $1 AND collection_id <= 30",
                "dropped database" => OtherDatabase + "3, NULL FROM generate_series(31, 62) AS m",
                "new database with a count" => OtherDatabase + "1, NULL FROM generate_series(0, 30) AS m",
                "new database" => OtherDatabase + "0, NULL FROM generate_series(0, 30) AS m",
                _ when failover => @"INSERT INTO collect.pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time)
SELECT m, $3::timestamp - make_interval(mins => m), $1, $2, $3::timestamp - CASE WHEN m <= 30 THEN interval '20 days' ELSE interval '10 days' END
FROM generate_series(0, 62) AS m",
                _ => null,
            };
            if (change is not null)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, change, ServerId, ServerName, DarlingMcpTestData.Naive(now));
            }

            await using var store = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
            foreach (var json in new[]
            {
                await DarlingMcpPgDeadlockTools.GetPgDeadlocks(store, ServerName, 1, cancellationToken: ct),
                await DarlingMcpPgDeadlockTools.GetPgDeadlockDetail(store, ServerName, hours_back: 1, cancellationToken: ct),
            })
            {
                using var document = JsonDocument.Parse(json);
                var message = document.RootElement.GetProperty("message").GetString()!;
                Assert.Equal(status, document.RootElement.GetProperty("status").GetString());
                Assert.Equal(answer == "none", message.Contains("There were none", StringComparison.Ordinal));
                Assert.Equal(answer == "counted", message.Contains("2 deadlocks", StringComparison.Ordinal) && message.Contains("appdb", StringComparison.Ordinal));
                Assert.Equal(answer != "none", message.Contains("get_pg_plan_capture_readiness", StringComparison.Ordinal));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
