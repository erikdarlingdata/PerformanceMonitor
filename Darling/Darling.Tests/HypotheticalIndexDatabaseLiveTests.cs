/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Reflection;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12307: <c>test_hypothetical_index</c> signs in to the database the request names, and only to one the store collected for that server.
/// A name the store never saw is refused before any sign-in. The check's own login is not set up here (its password variable is unset), so a
/// name that passes the store lookup ends at the login refusal, which nothing sent to a server.
/// </summary>
[Collection("live-postgres")]
public sealed class HypotheticalIndexDatabaseLiveTests
{
    private static readonly MonitoredServer Config = new()
    {
        Name = "pg-12307",
        Host = "unroutable.invalid",
        Engine = "postgresql",
        HypotheticalIndexUsername = "hypo_login",
        HypotheticalIndexEncryptedPassword = "env:DARLING_TEST_NEVER_SET_12307",
    };

    private static int ServerId => Config.ServerId;
    private const long QueryId = 12307L;

    private static async Task<CommandOutcome> RunAsync(DarlingWorker worker, string? databaseName)
    {
        var config = Config;
        var state = new DarlingWorker.ServerLoopState
        {
            Config = config,
            Runtime = new ServerRuntime
            {
                Config = config,
                ConnectionString = "Host=unroutable.invalid;Port=1;Database=postgres;Username=monitor;Password=unused;Timeout=1",
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
                StorageName = config.StorageName,
                ServerId = ServerId,
            },
        };
        var request = new HypotheticalIndexRequest(QueryId.ToString(System.Globalization.CultureInfo.InvariantCulture), "public", "t", ["a"], databaseName);
        var method = typeof(DarlingWorker).GetMethod("RunTestHypotheticalIndexAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        return await (Task<CommandOutcome>)method.Invoke(
            worker, [new List<DarlingWorker.ServerLoopState> { state }, ServerId, request, CancellationToken.None])!;
    }

    private static DarlingWorker WorkerOver(NpgsqlDataSource postgres)
    {
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance,
            NullLoggerFactory.Instance,
            new McpRuntimeState(),
            new WebRuntimeState(),
            new MonitoredServerRegistryState(),
            new CollectorRuntimeState(),
            new WebTlsCertificateState(),
            new BaselineCache(),
            new ReadLatencyAccumulator());
        typeof(DarlingWorker).GetField("_postgres", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(worker, postgres);
        return worker;
    }

    [Fact]
    public async Task ADatabaseTheStoreNeverCollected_IsRefusedBeforeAnySignIn_AndACollectedOneIsNot()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the hypothetical-index database pins.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);

                var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
                await using var text = new NpgsqlCommand(
                    "INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen) VALUES ($1, $2, 'SELECT a FROM t WHERE a = $1', $3, $3)", connection);
                text.Parameters.AddWithValue(ServerId);
                text.Parameters.AddWithValue(QueryId);
                text.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                await text.ExecuteNonQueryAsync(ct);

                /* A database of this server and a database of another server: the lookup is per server. */
                await using var stats = new NpgsqlCommand(
                    "INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1, $2, $3, 'pg-12307', $4)", connection);
                var id = 12_307_000L;
                foreach (var (server, name) in new[] { (ServerId, "app2"), (ServerId + 1, "other_server_db") })
                {
                    stats.Parameters.Clear();
                    stats.Parameters.AddWithValue(++id);
                    stats.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                    stats.Parameters.AddWithValue(server);
                    stats.Parameters.AddWithValue(name);
                    await stats.ExecuteNonQueryAsync(ct);
                }
            }

            var worker = WorkerOver(postgres);

            foreach (var unknown in new[] { "other_server_db", "typo" })
            {
                var refused = await RunAsync(worker, unknown);
                Assert.False(refused.Success);
                Assert.Equal("database not collected", refused.ResultStatus);
                using var doc = JsonDocument.Parse(refused.ResultJson!);
                Assert.Contains(unknown, doc.RootElement.GetProperty("error").GetString(), StringComparison.Ordinal);
            }

            /* A collected name, a blank one and none all pass the store lookup, and end at the login refusal. */
            foreach (var passes in new string?[] { "app2", " app2 ", null, "  " })
            {
                var outcome = await RunAsync(worker, passes);
                Assert.Equal("hypothetical-index login not set up", outcome.ResultStatus);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }
}
