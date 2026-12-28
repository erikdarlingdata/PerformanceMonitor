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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// #7706: Darling's <c>get_pvs_stats</c> tool carries <c>secondary_replica_note</c> for a database this server holds only as an availability
/// group secondary copy and that has no PVS row: on the rows reply, and on the empty reply a database filter gets when it picks only such
/// copies. The note judges the replica roles at the snapshot's own time, not today's.
/// </summary>
public sealed class DarlingMcpPvsSecondaryNoteLiveTests
{
    private const string BaseSkip = "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pvs_stats secondary note test.";
    private static int ServerId => FinOpsRecommendationsGoldenLiveTests.ServerIdA;
    private static string ServerName => FinOpsRecommendationsGoldenLiveTests.ServerNameA;

    private static DateTime Naive(TimeSpan age) => DateTime.SpecifyKind(DateTime.UtcNow - age, DateTimeKind.Unspecified);

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> OpenAsync(string baseConnectionString, CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await FinOpsRecommendationsGoldenLiveTests.SeedAsync(connection, ct);
        return (scratch, connection);
    }

    private static Task SeedPvsAsync(NpgsqlConnection connection, string database, TimeSpan age, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pvs_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES ($1,$2,$3,$4,$5,9,TRUE,10,1000)",
            CollectionIdGenerator.Next(), Naive(age), ServerId, ServerName, database);

    /// <summary>#10204: one logged run of the pvs_stats collector, so a read that finds no row reads as a collector that ran and had none to write.</summary>
    private static Task LogPvsRunAsync(NpgsqlConnection connection, TimeSpan age, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,'pvs_stats',$4,12,'SUCCESS',0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, Naive(age));

    /// <summary>One AG snapshot taken <paramref name="age"/> ago: the local replica has <paramref name="localRole"/> and holds <paramref name="databases"/>.</summary>
    private static async Task SeedAgAsync(NpgsqlConnection connection, string localRole, TimeSpan age, CancellationToken ct, params string[] databases)
    {
        var at = Naive(age);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'AG1','NODE1',$5,TRUE)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, localRole);
        foreach (var database in databases)
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,'AG1',$5,'NODE1',TRUE)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, database);
    }

    private static string? NoteOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.TryGetProperty(PvsSecondaryNote.Key, out var note) && note.ValueKind == JsonValueKind.String ? note.GetString() : null;
    }

    private static string StatusOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.TryGetProperty("status", out var status) ? status.GetString() ?? "" : "rows";
    }

    [Fact]
    public async Task ASecondaryCopyWithNoPvsRow_CarriesTheNoteOnTheRowsReplyAndOnTheEmptyReplyAFilterGets()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedPvsAsync(connection, "master", TimeSpan.FromMinutes(1), ct);

        /* A primary-only server (no availability group snapshot): no key on the rows reply, and none on the empty reply a filter gets. */
        Assert.Null(NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)));
        var plainEmpty = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "AgDb", cancellationToken: ct);
        Assert.Equal("empty", StatusOf(plainEmpty));
        Assert.Null(NoteOf(plainEmpty));

        /* A fresh snapshot that holds AgDb as a secondary copy here, with no PVS row for it. */
        await SeedAgAsync(connection, "SECONDARY", TimeSpan.FromMinutes(2), ct, "AgDb");
        var expected = PvsSecondaryNote.WithoutRow(new[] { "AgDb" }, new[] { "master" });
        Assert.StartsWith("1 database has no row here:", expected, StringComparison.Ordinal);

        var rowsReply = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct);
        Assert.Equal("rows", StatusOf(rowsReply));
        Assert.Equal(expected, NoteOf(rowsReply));

        /* The filter picked only the secondary copy: no rows, an empty reply, and the note that explains the missing row. */
        var emptyReply = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "AgDb", cancellationToken: ct);
        Assert.Equal("empty", StatusOf(emptyReply));
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "AgDb" }, Array.Empty<string>(), new[] { "AgDb" }), NoteOf(emptyReply));

        /* A filter that leaves the secondary copy out says nothing about it. */
        Assert.Null(NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "master", cancellationToken: ct)));
    }

    [Fact]
    public async Task TheReplicaRolesAreJudgedAtTheSnapshotsOwnTime_NotTodays()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* The newest PVS snapshot is five hours old. AgDb was a secondary copy then, and the node has since become its primary (a newer
           snapshot with the local replica PRIMARY), so judged at today's roles it is no secondary copy and the note would vanish. */
        await SeedPvsAsync(connection, "master", TimeSpan.FromHours(5), ct);
        await SeedAgAsync(connection, "SECONDARY", TimeSpan.FromHours(5) + TimeSpan.FromMinutes(1), ct, "AgDb");
        await SeedAgAsync(connection, "PRIMARY", TimeSpan.FromMinutes(1), ct, "AgDb");

        var expected = PvsSecondaryNote.WithoutRow(new[] { "AgDb" }, new[] { "master" });
        Assert.Equal(expected, NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)));

        /* The empty reply a filter gets is anchored on the same snapshot. */
        Assert.Equal(
            PvsSecondaryNote.WithoutRow(new[] { "AgDb" }, Array.Empty<string>(), new[] { "AgDb" }),
            NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "AgDb", cancellationToken: ct)));
    }

    private static Task SetMajorVersionAsync(NpgsqlConnection connection, int major, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET sql_major_version = $1 WHERE server_id = $2", major, ServerId);

    [Fact]
    public async Task ASql2017Secondary_SaysTheVersionHasNoPvs_AndNeverTellsYouToCheckThePrimary()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* #7822: SQL Server 2017 has no persistent version store, so no database has a row and the primary has none either. */
        await SetMajorVersionAsync(connection, 14, ct);
        await SeedAgAsync(connection, "SECONDARY", TimeSpan.FromMinutes(2), ct, "AgDb");

        foreach (var database in new string?[] { null, "AgDb" })
        {
            var reply = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, database, cancellationToken: ct);
            Assert.Equal("not_collected", StatusOf(reply));
            using var doc = JsonDocument.Parse(reply);
            var message = doc.RootElement.GetProperty("message").GetString();
            Assert.Contains("SQL Server 2017", message, StringComparison.Ordinal);
            Assert.Contains("SQL Server 2019 or later", message, StringComparison.Ordinal);
            Assert.DoesNotContain("primary", message, StringComparison.OrdinalIgnoreCase);
            Assert.Null(NoteOf(reply));
        }
    }

    [Fact]
    public async Task ASql2019SecondaryWithNoPvsRowsAtAll_KeepsTheNoteOnTheNoRowsReply()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        await SetMajorVersionAsync(connection, 15, ct);
        await SeedAgAsync(connection, "SECONDARY", TimeSpan.FromMinutes(2), ct, "AgDb");
        /* #10204: the collector ran on the secondary and had no row to write, so the store holds a run of it. */
        await LogPvsRunAsync(connection, TimeSpan.FromMinutes(2), ct);

        var reply = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct);
        Assert.Equal("empty", StatusOf(reply));
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "AgDb" }, Array.Empty<string>()), NoteOf(reply));
    }

    /// <summary>One distributed group snapshot: the local group AG1 has <paramref name="role"/> in it.</summary>
    internal static Task SeedDagLinkAsync(NpgsqlConnection connection, string role, TimeSpan age, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'DAG1','AG1',$5,TRUE)",
            CollectionIdGenerator.Next(), Naive(age), ServerId, ServerName, role);

    private static string MessageOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.GetProperty("message").GetString() ?? "";
    }

    [Fact]
    public async Task ADistributedGroupsForwarder_CarriesTheNote_UntilItIsTheGlobalPrimary()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedPvsAsync(connection, "master", TimeSpan.FromMinutes(1), ct);
        await SeedAgAsync(connection, "PRIMARY", TimeSpan.FromMinutes(20), ct, "AgDb", "AgDb2");

        /* #13738: a group's own primary with no distributed group holds no secondary copy. */
        Assert.Null(NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)));

        /* The same local role, but the group is the SECONDARY member of a distributed one. */
        await SeedDagLinkAsync(connection, "SECONDARY", TimeSpan.FromMinutes(20), ct);
        Assert.StartsWith("2 databases", NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)), StringComparison.Ordinal);

        var empty = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "AgDb", cancellationToken: ct);
        Assert.Equal("empty", StatusOf(empty));
        Assert.StartsWith("1 database", NoteOf(empty), StringComparison.Ordinal);
        Assert.Contains("global primary", NoteOf(empty), StringComparison.Ordinal);
        Assert.DoesNotContain("primary replica", NoteOf(empty), StringComparison.Ordinal);
        Assert.DoesNotContain("Check the database", MessageOf(empty), StringComparison.Ordinal);

        var misspelled = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "AgDbb", cancellationToken: ct);
        Assert.Contains("Check the database name", MessageOf(misspelled), StringComparison.Ordinal);
        Assert.Null(NoteOf(misspelled));

        /* After a failover of the distributed group the newest snapshot decides. */
        await SeedDagLinkAsync(connection, "PRIMARY", TimeSpan.FromMinutes(15), ct);
        Assert.Null(NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)));

        /* A forwarder that is also a plain secondary of a second group: each copy's sentence names its own server. */
        await SeedDagLinkAsync(connection, "SECONDARY", TimeSpan.FromMinutes(10), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) SELECT $1, MAX(collection_time), $2, $3, 'AG2', 'NODE1', 'SECONDARY', TRUE FROM ag_replica_states WHERE server_id = $2",
            CollectionIdGenerator.Next(), ServerId, ServerName);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) SELECT $1, MAX(collection_time), $2, $3, 'AG2', 'PlainDb', 'NODE1', TRUE FROM ag_database_replica_states WHERE server_id = $2",
            CollectionIdGenerator.Next(), ServerId, ServerName);
        var both = NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct));
        Assert.Contains("1 database has", both, StringComparison.Ordinal);
        Assert.Contains("2 databases have", both, StringComparison.Ordinal);
        var plain = NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, "PlainDb", cancellationToken: ct));
        Assert.Contains("primary replica", plain, StringComparison.Ordinal);
        Assert.DoesNotContain("global primary", plain, StringComparison.Ordinal);
    }

    private static Task LogLinkRunAsync(NpgsqlConnection connection, string status, int rows, TimeSpan age, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1,$2,$3,'dag_link_states',$4,900,$5,$6)",
            CollectionIdGenerator.Next(), ServerId, ServerName, Naive(age), status, rows);

    /// <summary>#13879: the first empty link run after the newest link row ends the note. A failed run and the run that wrote the rows do not.</summary>
    [Fact]
    public async Task ARemovedDistributedGroup_LosesTheNote_WithTheNextEmptyLinkRun()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedPvsAsync(connection, "master", TimeSpan.FromMinutes(1), ct);
        await SeedAgAsync(connection, "PRIMARY", TimeSpan.FromMinutes(20), ct, "AgDb");
        await LogLinkRunAsync(connection, "SUCCESS", 0, TimeSpan.FromMinutes(21), ct);
        await SeedDagLinkAsync(connection, "SECONDARY", TimeSpan.FromMinutes(20), ct);
        await LogLinkRunAsync(connection, "SUCCESS", 2, TimeSpan.FromMinutes(19.9), ct);
        await LogLinkRunAsync(connection, "ERROR", 0, TimeSpan.FromMinutes(19), ct);
        Assert.NotNull(NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)));

        await LogLinkRunAsync(connection, "SUCCESS", 0, TimeSpan.FromMinutes(18), ct);
        Assert.Null(NoteOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, null, cancellationToken: ct)));
    }

    [Fact]
    public async Task AChosenDatabaseOnTheNewestList_IsNotQuestioned_AndOneThatLeftItIs()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), BaseSkip);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection) = await OpenAsync(baseConnectionString!, ct);
        await using var _s = scratch;
        await using var _c = connection;
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedPvsAsync(connection, "master", TimeSpan.FromMinutes(1), ct);
        var now = Naive(TimeSpan.Zero);
        foreach (var (database, adr, age) in new (string, bool?, int)[] { ("GoneDb", true, 120), ("AdrOffDb", false, 60), ("AdrOnDb", true, 60), ("UnknownAdrDb", null, 60), ("OfflineDb", false, 60) })
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, state_desc, is_accelerated_database_recovery_on) VALUES ($1,$2,$3,$4,$5,CASE WHEN $5 = 'OfflineDb' THEN 'OFFLINE' ELSE 'ONLINE' END,$6::boolean)",
                CollectionIdGenerator.Next(), now.AddMinutes(-age), ServerId, ServerName, database, (object?)adr ?? DBNull.Value);

        async Task<string> AskAsync(string database)
        {
            var reply = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, database, cancellationToken: ct);
            Assert.Equal("empty", StatusOf(reply));
            Assert.Null(NoteOf(reply));
            return MessageOf(reply);
        }

        foreach (var database in new[] { "AdrOffDb", "AdrOnDb", "UnknownAdrDb", "OfflineDb" })
        {
            var message = await AskAsync(database);
            Assert.DoesNotContain("Check the database", message, StringComparison.Ordinal);
            Assert.Equal(database == "AdrOffDb", message.Contains("recovery is off", StringComparison.Ordinal));
            Assert.Equal(database == "OfflineDb", message.Contains("OFFLINE", StringComparison.Ordinal));
        }

        foreach (var database in new[] { "GoneDb", "adronDB" })
            Assert.Contains("Check the database name", await AskAsync(database), StringComparison.Ordinal);

        /* A filter of several names questions only the one that is not on the list. */
        var several = MessageOf(await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, DatabaseFilter.Of(["AdrOnDb", "GoneDb"]), cancellationToken: ct));
        Assert.Contains("Check the database name 'GoneDb'", several, StringComparison.Ordinal);

        /* At a time before the newest list, the list of that time answers. */
        await SeedPvsAsync(connection, "master", TimeSpan.FromMinutes(100), ct);
        var asOf = now.AddMinutes(-90).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        foreach (var (database, questioned) in new[] { ("GoneDb", false), ("AdrOnDb", true) })
        {
            var past = await DarlingMcpPvsTools.GetPvsStats(postgres, ServerName, 0, database, as_of: asOf, cancellationToken: ct);
            Assert.Equal("empty", StatusOf(past));
            Assert.Equal(questioned, MessageOf(past).Contains("Check the database name", StringComparison.Ordinal));
        }
    }
}
