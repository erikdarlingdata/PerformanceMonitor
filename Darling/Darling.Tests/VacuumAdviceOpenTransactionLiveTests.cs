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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */
/// <summary>#14569: the vacuum advice reads the open transactions of the stored sessions and gives no trigger change for dead rows one of them can keep.</summary>
[Collection("live-postgres")]
public sealed class VacuumAdviceOpenTransactionLiveTests
{
    private const int ServerId = -914569;
    private const string ServerName = "pg-vacuum-open-transaction";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly DateTime End = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Unspecified);

    /// <summary>One transaction over three samples gets no statement for its own database, and the same table of another database keeps its own.</summary>
    [Fact]
    public async Task OneTransactionOpenSinceBeforeTheRun_TakesTheStatementAway_InItsOwnDatabaseOnly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live open transaction test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await SeedTableAsync(connection, "appdb", ct);
        await SeedTableAsync(connection, "otherdb", ct);
        foreach (var minutes in new[] { 45, 25, 5 })
        {
            await SeedSessionAsync(connection, minutes, pid: 101, openMinutes: 60 - minutes, horizonAge: 3, ct);
            /* Older, but it holds nothing. */
            await SeedSessionAsync(connection, minutes, pid: 102, openMinutes: 600, horizonAge: -1, ct);
        }

        var items = await ReadAsync(scratch.ConnectionString, ct);

        var held = Assert.Single(items, i => i.Database == "appdb");
        Assert.Equal("per_table_open_transaction", held.Kind);
        Assert.Null(held.Sql);
        Assert.Contains("pid 101", held.Summary, StringComparison.Ordinal);
        Assert.DoesNotContain("app_user", held.Summary, StringComparison.Ordinal);
        Assert.Equal(55 * 60_000, held.Numbers["open_transaction_ms"]);
        Assert.Equal("per_table_trigger", Assert.Single(items, i => i.Database == "otherdb").Kind);
    }

    /// <summary>Two short transactions of one application and pid cover the run together, but neither was open for all of it.</summary>
    [Fact]
    public async Task TwoShortTransactionsThatTogetherCoverTheRun_AreNotOneHold()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live open transaction test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await SeedTableAsync(connection, "appdb", ct);
        await SeedSessionAsync(connection, 30, pid: 101, openMinutes: 30, horizonAge: 3, ct);
        await SeedSessionAsync(connection, 5, pid: 101, openMinutes: 24, horizonAge: 3, ct);

        var item = Assert.Single(await ReadAsync(scratch.ConnectionString, ct));

        Assert.Equal("per_table_trigger", item.Kind);
        Assert.NotNull(item.Sql);
    }

    /// <summary>The holder was sampled 8 minutes before the end and is gone from the newer run, which stored other sessions or none.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ATransactionMissingFromTheNewestRun_ChangesNothing(bool newestRunHasRows)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live open transaction test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await SeedTableAsync(connection, "appdb", ct);
        await SeedSessionAsync(connection, 8, pid: 101, openMinutes: 60, horizonAge: 3, ct);
        if (newestRunHasRows)
        {
            await SeedSessionAsync(connection, 6, pid: 202, openMinutes: 2, horizonAge: 3, ct);
        }
        else
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'pg_session_states', $4, 5, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, End.AddMinutes(-6));
        }

        var item = Assert.Single(await ReadAsync(scratch.ConnectionString, ct));

        Assert.Equal("per_table_trigger", item.Kind);
        Assert.NotNull(item.Sql);
    }

    /// <summary>A table that autovacuum brings back under its line is past it again for two samples only, so a short transaction open now does not explain it.</summary>
    [Fact]
    public async Task ATransactionOlderThanARunOfTwoSamples_ChangesNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live open transaction test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await SeedTableAsync(connection, "appdb", ct, [(70, 300_000L), (60, 100L), (50, 300_000L), (35, 100L), (20, 300_000L), (5, 300_000L)]);
        await SeedSessionAsync(connection, 5, pid: 101, openMinutes: 16, horizonAge: 3, ct);

        var item = Assert.Single(await ReadAsync(scratch.ConnectionString, ct));

        Assert.Equal("per_table_trigger", item.Kind);
        Assert.NotNull(item.Sql);
    }

    /// <summary>#14612: a transaction that began between two runs of dead rows explains the newer one. Only a capture that read the
    /// table's database and found no work there ends the older run: a missed or a partly failed one proves nothing.</summary>
    [Theory]
    [InlineData("same database", true)]
    [InlineData("partitioned parent", true)]
    [InlineData("empty run", true)]
    [InlineData("no capture", false)]
    [InlineData("other database", false)]
    [InlineData("partly failed run", false)]
    public async Task ATransactionThatBeganBetweenTwoRuns_IsNamedOnlyWhenACaptureShowsTheTableCleanBetweenThem(string between, bool named)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live open transaction test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await SeedTableAsync(connection, "appdb", ct,
            [(110, 300_000L), (95, 300_000L), (80, 300_000L), (50, 300_000L), (35, 300_000L), (20, 300_000L), (5, 300_000L)]);
        await SeedSessionAsync(connection, 5, pid: 101, openMinutes: 50, horizonAge: 3, ct);
        switch (between)
        {
            case "same database":
                await SeedTableAsync(connection, "appdb", ct, [(65, 100L)], "customers");
                break;
            case "partitioned parent":
                await SeedTableAsync(connection, "appdb", ct, [(65, 0L)], "events", partitionedParent: true);
                break;
            case "other database":
                await SeedTableAsync(connection, "otherdb", ct, [(65, 100L)]);
                break;
            case "empty run":
                await SeedEmptyVacuumRunAsync(connection, 65, note: null, ct);
                break;
            case "partly failed run":
                await SeedEmptyVacuumRunAsync(connection, 65, $"1 of 2 {PartialDatabaseFailureNote.Marker}: appdb", ct);
                break;
        }

        var item = Assert.Single(await ReadAsync(scratch.ConnectionString, ct));

        Assert.Equal(named ? "per_table_open_transaction" : "per_table_trigger", item.Kind);
        Assert.Equal(named, item.Sql is null);
        Assert.Equal(7, item.Numbers["samples_past_trigger"]);
    }

    private static async Task SeedEmptyVacuumRunAsync(NpgsqlConnection connection, int minutesBeforeEnd, string? note, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES ($1, $2, $3, 'pg_autovacuum_stats', $4, 5, 'SUCCESS', 0, nullif($5, ''))",
            CollectionIdGenerator.Next(), ServerId, ServerName, End.AddMinutes(-minutesBeforeEnd), note ?? string.Empty);

    private static async Task<IReadOnlyList<PgVacuumRecommendations.Recommendation>> ReadAsync(string connectionString, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var section = await DarlingPgVacuumAdvice.ReadAsync(
            dataSource, ServerId, End.AddHours(-4), End, _ => Task.FromResult(new DarlingPgVacuumAdvice.EngineFacts(null, AwsRdsKind.None)), null, ct);
        return section.Result.Items;
    }

    /// <summary>By default under its line 60 minutes before the end, and past it in the four samples from 50 minutes on.</summary>
    private static async Task SeedTableAsync(
        NpgsqlConnection connection, string database, CancellationToken ct, (int Minutes, long Dead)[]? samples = null,
        string table = "orders", bool partitionedParent = false)
    {
        foreach (var (minutes, dead) in samples ?? [(70, 300_000L), (60, 100L), (50, 300_000L), (35, 300_000L), (20, 300_000L), (5, 300_000L)])
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, vacuum_threshold, mods_since_analyze, analyze_threshold,
     inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled, total_bytes, autovacuum_count, is_partitioned_parent)
VALUES ($1, $2, $3, $4, $5, 'public', $7, 1000000, $6, 200050, 0, 500, 0, 200000, FALSE, 1000000, 1, $8)",
                CollectionIdGenerator.Next(), End.AddMinutes(-minutes), ServerId, ServerName, database, dead, table, partitionedParent);
        }
    }

    private static async Task SeedSessionAsync(
        NpgsqlConnection connection, int minutesBeforeEnd, int pid, int openMinutes, long horizonAge, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_session_states
    (collection_id, collection_time, server_id, server_name, backend_id, pid, database_name, username, application_name, state,
     xact_duration_ms, state_duration_ms, query_duration_ms, backend_duration_ms, horizon_age, is_idle_in_transaction, is_horizon_holder,
     state_is_redacted, total_sessions, active_sessions, idle_in_transaction_sessions, reportable_sessions)
VALUES ($1, $2, $3, $4, $5, $6, 'appdb', 'app_user', 'billing', 'active', $7, 1000, 1000, 7200000, $8, FALSE, FALSE, FALSE, 10, 2, 0, 2)",
            CollectionIdGenerator.Next(), End.AddMinutes(-minutesBeforeEnd), ServerId, ServerName, (long)pid, pid, openMinutes * 60_000L, horizonAge);
}
