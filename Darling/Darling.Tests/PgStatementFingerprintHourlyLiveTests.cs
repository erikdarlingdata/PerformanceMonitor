/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12050: the hourly rollup of <c>pg_statement_stats</c> keyed by the statement fingerprint, and the PostgreSQL arm of
/// <c>get_query_fleet_summary</c> that reads it. The text rows go in through the real batch write
/// (<see cref="PgStatementText.WriteFetchAsync"/>), the hours through the real builder.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementFingerprintHourlyLiveTests
{
    private static readonly DateTime H = new(2026, 11, 18, 3, 0, 0, DateTimeKind.Unspecified);

    private const string Shared = "SELECT a FROM t WHERE id = $1";

    private static string Sha256(string text) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant();

    private static long _collectionId;

    private static async Task SeedServersAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await ExecAsync(c, @"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (1, 'pg-a', 'Alpha', TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC'),
       (2, 'pg-b', 'Beta',  TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
    }

    private static Task WriteTextAsync(NpgsqlDataSource postgres, int serverId, long[] ids, string[] texts, DateTime at, CancellationToken ct) =>
        PgStatementText.WriteFetchAsync(postgres, serverId, ids, texts, new string?[ids.Length], new string?[ids.Length], at, 120, ct);

    /// <summary>One stored sample: the cumulative calls, and the delta the collector stored for the interval that ended at it.</summary>
    private static Task StatAsync(NpgsqlConnection c, int serverId, long queryId, long databaseId, string databaseName, DateTime at, long calls, long deltaCalls, long deltaMs, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows, database_name)
VALUES ({System.Threading.Interlocked.Increment(ref _collectionId)}, '{at:yyyy-MM-dd HH:mm:ss}', {serverId}, 'pg-{serverId}', {queryId}, {databaseId}, 10, TRUE, {calls}, {deltaMs}, {deltaCalls},
        {deltaCalls}, {deltaMs}, {deltaCalls}, '{databaseName}')"), ct);

    private static Task BuildAsync(NpgsqlConnection c, int serverId, DateTime hour, CancellationToken ct) =>
        PgStatementFingerprintHourlyBuilder.BuildHoursAsync(c, serverId, [hour], hour, hour.AddHours(1), ct);

    private static async Task<JsonElement> FleetAsync(NpgsqlDataSource postgres, string fingerprint, string asOf, CancellationToken ct)
    {
        var json = await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, fingerprint, 24, asOf, 50, null, ct);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    [Fact]
    public async Task TheSameStatementOnTwoDatabasesAndTwoServers_GroupsToOneFingerprint_AndAnUnbuiltHourIsReadFromRawRows()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* Server 1 runs the statement under two query ids (databases 5 and 6), server 2 under a third. Another statement runs beside them. */
        await WriteTextAsync(postgres, 1, [101, 102, 103], [Shared, Shared, "SELECT b FROM t WHERE id = $1"], H, ct);
        await WriteTextAsync(postgres, 2, [201], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(40), 25, 15, 150, ct);
        await StatAsync(store, 1, 102, 6, "tenant_b", H.AddMinutes(20), 7, 7, 70, ct);
        await StatAsync(store, 1, 103, 5, "tenant_a", H.AddMinutes(20), 99, 99, 990, ct);
        await StatAsync(store, 2, 201, 5, "tenant_a", H.AddMinutes(30), 4, 4, 40, ct);
        await BuildAsync(store, 1, H, ct);
        await BuildAsync(store, 2, H, ct);

        /* An hour the tick has not built: its rows are read from the raw table. */
        await StatAsync(store, 2, 201, 5, "tenant_a", H.AddHours(1).AddMinutes(20), 9, 5, 50, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        Assert.Equal(2, answer.GetProperty("server_count").GetInt32());
        Assert.Equal(3, answer.GetProperty("database_count").GetInt32());
        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        Assert.Equal(3, entries.Count);
        long Calls(string server, string database) =>
            entries.Single(e => e.GetProperty("server_name").GetString() == server && e.GetProperty("database_name").GetString() == database).GetProperty("execution_count").GetInt64();
        Assert.Equal(25, Calls("pg-a", "tenant_a"));
        Assert.Equal(7, Calls("pg-a", "tenant_b"));
        Assert.Equal(9, Calls("pg-b", "tenant_a"));
        Assert.Equal(250, entries.Single(e => e.GetProperty("server_name").GetString() == "pg-a" && e.GetProperty("database_name").GetString() == "tenant_a").GetProperty("cpu_ms").GetInt64());
        Assert.Equal(0, answer.GetProperty("withheld").GetProperty("execution_count").GetInt64());
    }

    [Fact]
    public async Task AWithheldStatement_IsNotAnEntry_AndIsCountedInTheWithheldTotal()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        /* 301 is the shared placeholder text, 302 has no stored text yet. Neither has a fingerprint. */
        await WriteTextAsync(postgres, 1, [101, 301], [Shared, PgSensitiveStatementFilter.PlaceholderText], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        await StatAsync(store, 1, 301, 5, "tenant_a", H.AddMinutes(11), 6, 6, 60, ct);
        await StatAsync(store, 1, 302, 6, "tenant_b", H.AddMinutes(12), 3, 3, 30, ct);
        await BuildAsync(store, 1, H, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        Assert.Single(entries);
        Assert.Equal(10, entries[0].GetProperty("execution_count").GetInt64());
        Assert.Equal(9, answer.GetProperty("withheld").GetProperty("execution_count").GetInt64());
        Assert.Equal(90, answer.GetProperty("withheld").GetProperty("total_exec_time_ms").GetInt64());

        /* A fingerprint nothing ran under is empty, and still says what the window holds without one. */
        var none = JsonDocument.Parse(await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Sha256("SELECT 1"), 24, "2026-11-18T04:30:00Z", 50, null, ct)).RootElement;
        Assert.Equal("empty", none.GetProperty("status").GetString());
        Assert.Contains("9 execution(s)", none.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// #12050: the first fill builds one server at a time, oldest hour first. A server with no state row is read from its raw rows for the whole
    /// window, so a statement that runs on it is not missing from the answer, and the answer counts the servers not built yet.
    /// </summary>
    [Fact]
    public async Task AServerTheFirstFillHasNotReached_IsReadFromItsRawRows_AndCounted()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await WriteTextAsync(postgres, 2, [201], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        await StatAsync(store, 2, 201, 5, "tenant_b", H.AddMinutes(20), 6, 6, 60, ct);
        await StatAsync(store, 2, 201, 5, "tenant_b", H.AddHours(1).AddMinutes(20), 9, 3, 30, ct);
        /* Server 1 is built. Server 2 has no state row yet. */
        await BuildAsync(store, 1, H, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        Assert.Equal(2, answer.GetProperty("server_count").GetInt32());
        var entries = answer.GetProperty("servers").EnumerateArray().ToList();
        Assert.Equal(10, entries.Single(e => e.GetProperty("server_name").GetString() == "pg-a").GetProperty("execution_count").GetInt64());
        Assert.Equal(9, entries.Single(e => e.GetProperty("server_name").GetString() == "pg-b").GetProperty("execution_count").GetInt64());
        Assert.Equal(1, answer.GetProperty("servers_rollup_not_built").GetInt32());

        /* Once its first hour is built the count is 0 and the entry is the same. */
        await BuildAsync(store, 2, H, ct);
        var built = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);
        Assert.Equal(0, built.GetProperty("servers_rollup_not_built").GetInt32());
        Assert.Equal(9, built.GetProperty("servers").EnumerateArray().Single(e => e.GetProperty("server_name").GetString() == "pg-b").GetProperty("execution_count").GetInt64());
    }

    /// <summary>#12050: with no hour built anywhere nothing was read from the rollup, so an unknown fingerprint is not a true negative: unavailable, not empty.</summary>
    [Fact]
    public async Task AnUnknownFingerprint_WithNoHourBuiltYet_IsUnavailable_NotEmpty()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);

        var answer = await FleetAsync(postgres, Sha256("SELECT 1"), "2026-11-18T04:30:00Z", ct);

        Assert.Equal("unavailable", answer.GetProperty("status").GetString());
    }

    [Fact]
    public async Task ACounterReset_AddsOnlyTheDeltaTheCollectorStored()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await WriteTextAsync(postgres, 1, [101], [Shared], H, ct);
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 1000, 20, 200, ct);
        /* The statistics were reset: the cumulative count fell from 1000 to 12. The collector dated the reset and credited the whole accrual (delta = calls). */
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(20), 12, 12, 120, ct);
        /* An interval it could not measure is stored with a delta of 0 and adds nothing, whatever its cumulative figure says. */
        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(30), 900, 0, 0, ct);
        await BuildAsync(store, 1, H, ct);

        var answer = await FleetAsync(postgres, Sha256(Shared), "2026-11-18T04:30:00Z", ct);

        var entry = answer.GetProperty("servers").EnumerateArray().Single();
        Assert.Equal(32, entry.GetProperty("execution_count").GetInt64());
        Assert.Equal(320, entry.GetProperty("cpu_ms").GetInt64());
    }

    [Fact]
    public async Task ATextThatArrivesAfterTheHourWasBuilt_MovesItsRowsFromWithheldToTheFingerprint_AtTheNextTick()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, ct);

        await StatAsync(store, 1, 101, 5, "tenant_a", H.AddMinutes(10), 10, 10, 100, ct);
        var tickOne = H.AddHours(2).AddMinutes(10);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, tickOne, NullLogger.Instance, ct);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NOT NULL", ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));

        /* The hourly text fetch stores the text, and the next tick rebuilds the hours it still covers. */
        await WriteTextAsync(postgres, 1, [101], [Shared], tickOne, ct);
        await PgStatementFingerprintHourlyBuilder.RunTickAsync(postgres, tickOne.AddHours(1), NullLogger.Instance, ct);

        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint IS NULL", ct));
        Assert.Equal(1, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_fingerprint_hourly WHERE statement_fingerprint = '" + Sha256(Shared) + "'", ct));
    }
}
