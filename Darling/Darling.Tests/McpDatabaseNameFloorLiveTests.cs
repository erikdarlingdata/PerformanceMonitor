/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test seeds its own scratch database, so nothing here shares rows with another test and the class is
   deliberately NOT [Collection("live-postgres")]. */
/// <summary>
/// #11556 (gated, DARLING_TEST_PG): the database-name read keeps the floor on both sides of its join, and answers as it does without
/// it: the names on the newest list inside the look-back, the time that list was taken, and the given spelling added only when an
/// earlier list inside the look-back holds it. Lists below the floor are never read. Every time is counted back from a fixed
/// <c>now</c>, never the wall clock.
/// </summary>
public sealed class McpDatabaseNameFloorLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the database-name floor live tests.";
    private static readonly DateTime Now = new(2026, 3, 10, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Floor = Now - DarlingMcpFindDatabaseTools.LookBack;

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var storeString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using var connection = new NpgsqlConnection(storeString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(storeString);
        try
        {
            await body(connection, postgres, ct);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
        }
    }

    private static string[] Sorted(McpDatabaseNameLookup? lookup) => lookup!.Names.OrderBy(n => n, StringComparer.Ordinal).ToArray();

    private static async Task<(int ServerId, string ServerName)> RegisterAsync(NpgsqlConnection connection, string serverName, bool postgresTarget, CancellationToken ct)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
        if (postgresTarget)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", serverId);
        }

        return (serverId, serverName);
    }

    /// <summary>One database list taken at <paramref name="taken"/>: a row per name, and a NULL name stands for a PostgreSQL target's shared-relations row.</summary>
    private static async Task ListAsync(NpgsqlConnection connection, int serverId, string serverName, DateTime taken, bool postgresTarget, params string?[] databases)
    {
        var ct = TestContext.Current.CancellationToken;
        foreach (var database in databases)
        {
            if (postgresTarget)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1,$2,$3,$4,$5)",
                    CollectionIdGenerator.Next(), taken, serverId, serverName, database);
            }
            else
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ($1,$2,$3,$4,$5,5,'ONLINE',FALSE)",
                    CollectionIdGenerator.Next(), taken, serverId, serverName, database);
            }
        }
    }

    [Fact]
    public Task ASqlServerDatabaseRenamedAcrossDays_ResolvesToTheNameOnTheNewestList_WithListsOnBothSidesOfTheFloor() =>
        WithStoreAsync(async (connection, postgres, ct) =>
        {
            var (id, name) = await RegisterAsync(connection, "dbn-floor-sql", postgresTarget: false, ct);
            var newest = Now.AddHours(-2);
            var earlier = Now.AddDays(-3);
            var belowTheFloor = Now.AddDays(-9);
            await ListAsync(connection, id, name, belowTheFloor, false, "master", "sales", "legacy");
            await ListAsync(connection, id, name, earlier, false, "master", "sales");
            await ListAsync(connection, id, name, newest, false, "master", "Sales");

            /* The newest list's spelling, in whatever case it is asked for. */
            var asked = await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "Sales", Now, ct);
            Assert.Equal(new[] { "Sales" }, Sorted(asked));
            Assert.Equal(newest, asked!.ListTakenUtc);
            Assert.Equal(new[] { "Sales" }, Sorted(await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "SALES", Now, ct)));

            /* The earlier spelling is added because a list inside the look-back holds it exactly. */
            var earlierSpelling = await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "sales", Now, ct);
            Assert.Equal(new[] { "Sales", "sales" }, Sorted(earlierSpelling));
            Assert.Equal(newest, earlierSpelling!.ListTakenUtc);

            /* A name only the list below the floor holds is on no list the read looks at: the newest list answers, without it. */
            var legacy = await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "legacy", Now, ct);
            Assert.NotNull(legacy);
            Assert.Empty(legacy.Names);
            Assert.Equal(newest, legacy.ListTakenUtc);
        });

    [Fact]
    public Task ASqlServerWithOnlyListsBelowTheFloor_HasNoList_AndAListJustInsideItIsRead() =>
        WithStoreAsync(async (connection, postgres, ct) =>
        {
            var (stale, staleName) = await RegisterAsync(connection, "dbn-floor-stale", postgresTarget: false, ct);
            await ListAsync(connection, stale, staleName, Now.AddDays(-9), false, "master", "Sales");
            await ListAsync(connection, stale, staleName, Floor, false, "master", "Sales");
            Assert.Null(await DarlingMcpDatabaseNames.CandidatesAsync(postgres, stale, "Sales", Now, ct));

            var (edge, edgeName) = await RegisterAsync(connection, "dbn-floor-edge", postgresTarget: false, ct);
            var justInside = Floor.AddSeconds(1);
            await ListAsync(connection, edge, edgeName, Floor, false, "master", "Old");
            await ListAsync(connection, edge, edgeName, justInside, false, "master", "Kept");
            var read = await DarlingMcpDatabaseNames.CandidatesAsync(postgres, edge, "kept", Now, ct);
            Assert.Equal(new[] { "Kept" }, Sorted(read));
            Assert.Equal(justInside, read!.ListTakenUtc);
            Assert.Empty(Sorted(await DarlingMcpDatabaseNames.CandidatesAsync(postgres, edge, "old", Now, ct)));
        });

    [Fact]
    public Task APostgreSqlDatabaseRenamedAcrossDays_ResolvesToTheNameOnTheNewestList_WithListsOnBothSidesOfTheFloor() =>
        WithStoreAsync(async (connection, postgres, ct) =>
        {
            var (id, name) = await RegisterAsync(connection, "dbn-floor-pg", postgresTarget: true, ct);
            var newest = Now.AddHours(-2);
            await ListAsync(connection, id, name, Now.AddDays(-9), true, "postgres", "appsales", "legacy");
            await ListAsync(connection, id, name, Now.AddDays(-3), true, "postgres", "appsales");
            await ListAsync(connection, id, name, newest, true, "postgres", "AppSales", null);

            var asked = await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "APPSALES", Now, ct);
            Assert.Equal(new[] { "AppSales" }, Sorted(asked));
            Assert.Equal(newest, asked!.ListTakenUtc);
            Assert.Equal(new[] { "AppSales", "appsales" }, Sorted(await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "appsales", Now, ct)));
            Assert.Empty(Sorted(await DarlingMcpDatabaseNames.CandidatesAsync(postgres, id, "legacy", Now, ct)));
        });
}
