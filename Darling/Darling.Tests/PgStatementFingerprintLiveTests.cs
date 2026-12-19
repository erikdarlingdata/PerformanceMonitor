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
/// #12050 (V371): the statement fingerprint, the sha256 of the text with comments removed, that makes one statement match across databases and servers
/// (the <c>queryid</c> differs per database and per server through PostgreSQL 17). Driven through the real batch write
/// (<see cref="PgStatementText.WriteFetchAsync"/>).
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementFingerprintLiveTests
{
    private static readonly DateTime T0 = new(2026, 11, 18, 4, 0, 0, DateTimeKind.Unspecified);

    private const string Shared = "SELECT a FROM t WHERE id = $1";

    private static string Sha256(string text) => Fingerprints.Uuid(text);

    private static Task<int> WriteAsync(NpgsqlDataSource postgres, int serverId, long[] ids, string[] texts, DateTime at, CancellationToken ct) =>
        PgStatementText.WriteFetchAsync(postgres, serverId, ids, texts, new string?[ids.Length], new string?[ids.Length], at, 120, ct);

    private static async Task<string?> FingerprintAsync(NpgsqlConnection c, int serverId, long queryId, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT statement_fingerprint::text FROM collect.pg_statement_text WHERE server_id = $1 AND queryid = $2", c);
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

        var expected = Sha256(Shared);
        Assert.Equal(expected, await FingerprintAsync(store, 1, 101, ct));
        Assert.Equal(expected, await FingerprintAsync(store, 1, 102, ct));
        Assert.Equal(expected, await FingerprintAsync(store, 2, 201, ct));
        Assert.Equal(Sha256("SELECT b FROM t WHERE id = $1"), await FingerprintAsync(store, 1, 103, ct));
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
        Assert.Equal(Sha256(Shared), await FingerprintAsync(store, 1, 101, ct));
        Assert.Null(await FingerprintAsync(store, 1, 102, ct));

        /* Filled, and the withheld row's NULL is its right answer, so a further fetch inside the window writes nothing. */
        var third = await WriteAsync(postgres, 1, [101, 102], [Shared, PgSensitiveStatementFilter.PlaceholderText], T0.AddHours(2), ct);
        Assert.Equal(0, third);
    }

    /// <summary>
    /// #12050: a sqlcommenter tag, a trailing line comment, a leading block comment and a different run of whitespace are not a different statement, so
    /// they share one fingerprint. A comment marker INSIDE a string literal is part of the statement and stays in what is hashed.
    /// </summary>
    [Fact]
    public async Task CommentsAndWhitespace_DoNotChangeTheFingerprint_ButAMarkerInsideAStringLiteralDoes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string Literal = "SELECT '-- not a comment /* nor this */' FROM t WHERE id = $1";
        await WriteAsync(postgres, 1,
            [101, 102, 103, 104, 105, 106],
            [
                Shared,
                Shared + " /*traceparent='trace-x',app='x * y'*/",
                "SELECT a  FROM t\n\tWHERE id = $1 -- caller one\n",
                "/* lead */ SELECT a FROM t WHERE id = $1",
                Literal,
                "SELECT '-- not a comment /* nor this */' FROM t WHERE id = $1 /* tag */",
            ], T0, ct);

        var expected = Sha256(Shared);
        for (var queryId = 101L; queryId <= 104; queryId++)
        {
            Assert.Equal(expected, await FingerprintAsync(store, 1, queryId, ct));
        }

        /* The literal keeps its markers, so what is hashed is the text itself, and a tag after it is still removed. */
        Assert.Equal(Sha256(Literal), await FingerprintAsync(store, 1, 105, ct));
        Assert.Equal(Sha256(Literal), await FingerprintAsync(store, 1, 106, ct));
        Assert.NotEqual(expected, Sha256(Literal));
    }

    /// <summary>
    /// #12121: PostgreSQL nests block comments, so <c>/* a /* b */ c */</c> is ONE comment. The first cut ended a comment at the first
    /// <c>*/</c>, which left <c> c */</c> in the hashed text. A comment that never closes runs to the end of the text, and a marker inside a
    /// string literal or a dollar-quoted body is not a comment.
    /// </summary>
    [Fact]
    public async Task NestedAndUnterminatedBlockComments_AreRemoved_ButMarkersInLiteralsAndDollarBodiesAreKept()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string Literal = "SELECT '/* a /* b */ c */' FROM t WHERE id = $1";
        const string Anonymous = "DO $$ BEGIN /* keep /* this */ */ END $$";
        const string Tagged = "DO $body$ x /* keep */ y $body$";
        var tooDeep = new string('x', 0);
        for (var i = 0; i < 40; i++)
        {
            tooDeep += "/* " + i + " ";
        }

        await WriteAsync(postgres, 1,
            [201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212, 213],
            [
                "/* a /* b */ c */ " + Shared,
                "/* a /* b /* c */ */ */ " + Shared,
                Shared + " /* tag /* nested */ more */",
                Shared + " /* never closed",
                Shared + " /* a /* b */ still open",
                "/* x */ /* y /* z */ */ " + Shared,
                Literal,
                Anonymous,
                Anonymous + " /* tag /* nested */ */",
                Tagged + " /* tag /* nested */ */",
                Shared + " /* ends with a star *",
                "/* " + new string('p', 3000) + " /* q */ " + new string('r', 3000) + " */ " + Shared,
                tooDeep + Shared,
            ], T0, ct);

        var expected = Sha256(Shared);
        foreach (var queryId in new long[] { 201, 202, 203, 204, 205, 206, 211, 212 })
        {
            Assert.Equal(expected, await FingerprintAsync(store, 1, queryId, ct));
        }

        Assert.Equal(Sha256(Literal), await FingerprintAsync(store, 1, 207, ct));
        Assert.Equal(Sha256(Anonymous), await FingerprintAsync(store, 1, 208, ct));
        Assert.Equal(Sha256(Anonymous), await FingerprintAsync(store, 1, 209, ct));
        Assert.Equal(Sha256(Tagged), await FingerprintAsync(store, 1, 210, ct));

        /* Nesting beyond what the pattern follows is not an error: the text stores, with a fingerprint. */
        Assert.NotNull(await FingerprintAsync(store, 1, 213, ct));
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

        Assert.Equal(Sha256("SELECT c FROM t WHERE id = $1"), await FingerprintAsync(store, 1, 101, ct));
    }
}
