/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12050 (V367): the statement fingerprint, the md5 of the normalized text, that makes one statement match across databases and servers
/// (the <c>queryid</c> differs per database and per server through PostgreSQL 17). Driven through the real batch write
/// (<see cref="PgStatementText.WriteFetchAsync"/>).
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementFingerprintLiveTests
{
    private static readonly DateTime T0 = new(2026, 11, 18, 4, 0, 0, DateTimeKind.Unspecified);

    private const string Shared = "SELECT a FROM t WHERE id = $1";

    private static string Md5(string text) => Convert.ToHexString(MD5.HashData(Encoding.UTF8.GetBytes(text))).ToLowerInvariant();

    private static Task<int> WriteAsync(NpgsqlDataSource postgres, int serverId, long[] ids, string[] texts, DateTime at, CancellationToken ct) =>
        PgStatementText.WriteFetchAsync(postgres, serverId, ids, texts, new string?[ids.Length], new string?[ids.Length], at, 120, ct);

    private static async Task<string?> FingerprintAsync(NpgsqlConnection c, int serverId, long queryId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT statement_fingerprint FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", c);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        var value = await command.ExecuteScalarAsync(ct);
        return value is DBNull ? null : (string?)value;
    }

    [Fact]
    public async Task TheSameTextUnderDifferentQueryIdsAndServers_SharesOneFingerprint_AndWithheldTextHasNone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Server 1 holds the statement under two query ids (two databases), server 2 under a third. A different statement and a withheld one sit beside them. */
        await WriteAsync(postgres, 1, [101, 102, 103, 104], [Shared, Shared, "SELECT b FROM t WHERE id = $1", PgSensitiveStatementFilter.PlaceholderText], T0, ct);
        await WriteAsync(postgres, 2, [201, 202], [Shared, PgSensitiveStatementFilter.PlaceholderText], T0, ct);

        var expected = Md5(Shared);
        Assert.Equal(expected, await FingerprintAsync(store, 1, 101, ct));
        Assert.Equal(expected, await FingerprintAsync(store, 1, 102, ct));
        Assert.Equal(expected, await FingerprintAsync(store, 2, 201, ct));
        Assert.Equal(Md5("SELECT b FROM t WHERE id = $1"), await FingerprintAsync(store, 1, 103, ct));
        Assert.NotEqual(expected, await FingerprintAsync(store, 1, 103, ct));
        Assert.Null(await FingerprintAsync(store, 1, 104, ct));
        Assert.Null(await FingerprintAsync(store, 2, 202, ct));
        Assert.Equal(3, await CountAsync(store, "SELECT count(*) FROM collect.pg_statement_text WHERE statement_fingerprint = '" + expected + "'", ct));
    }

    [Fact]
    public async Task ARowStoredBeforeTheColumn_GetsItsFingerprintFromTheNextFetch_AndTheFetchAfterThatWritesNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        await WriteAsync(postgres, 1, [101, 102], [Shared, PgSensitiveStatementFilter.PlaceholderText], T0, ct);

        /* The state of a row an older build stored: a real text with no fingerprint yet. */
        await using (var clear = new NpgsqlCommand("UPDATE collect.pg_statement_text SET statement_fingerprint = NULL", store))
        {
            await clear.ExecuteNonQueryAsync(ct);
        }

        /* One hour on, inside the refresh guard, with unchanged text: only the missing fingerprint makes the row differ. */
        var second = await WriteAsync(postgres, 1, [101, 102], [Shared, PgSensitiveStatementFilter.PlaceholderText], T0.AddHours(1), ct);
        Assert.Equal(1, second);
        Assert.Equal(Md5(Shared), await FingerprintAsync(store, 1, 101, ct));
        Assert.Null(await FingerprintAsync(store, 1, 102, ct));

        /* Filled, and the withheld row's NULL is its right answer, so a further fetch inside the window writes nothing. */
        var third = await WriteAsync(postgres, 1, [101, 102], [Shared, PgSensitiveStatementFilter.PlaceholderText], T0.AddHours(2), ct);
        Assert.Equal(0, third);
    }

    [Fact]
    public async Task ATextThatChanges_ChangesItsFingerprintWithIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        await WriteAsync(postgres, 1, [101], [Shared], T0, ct);
        await WriteAsync(postgres, 1, [101], ["SELECT c FROM t WHERE id = $1"], T0.AddHours(1), ct);

        Assert.Equal(Md5("SELECT c FROM t WHERE id = $1"), await FingerprintAsync(store, 1, 101, ct));
    }
}
