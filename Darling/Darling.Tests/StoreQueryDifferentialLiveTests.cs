/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test takes its own scratch database, and the queries read no table, so nothing here shares rows with another test. */
/// <summary>
/// #10206 (gated, DARLING_TEST_PG): the self-tests of <see cref="StoreQueryDifferential"/> on PostgreSQL. A helper that never fails proves
/// nothing, so each rule it states is shown here on a pair that breaks it: the same query twice passes, and a pair that differs only in NULL
/// order, only by a microsecond, only in a NULL against an empty string or a zero, only in column names, or only in row count fails with a
/// diff that names the first differing row. The tolerance and the unordered mode each pass where they should and fail where they should.
/// </summary>
public sealed class StoreQueryDifferentialLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the PostgreSQL differential helper self-tests.";

    private const string Keyed = "SELECT * FROM (VALUES (1, 'a'), (NULL::int, 'b'), (3, NULL::text), (3, 'c')) AS t(k, v)";

    private static readonly object?[] NoParameters = [];

    private static async Task RunAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await body(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<string> FailureOfAsync(
        NpgsqlConnection connection, string oldSql, string newSql, CancellationToken ct, StoreDifferentialOptions? options = null)
    {
        var (difference, _) = await StoreQueryDifferential.CompareAsync(connection, oldSql, newSql, NoParameters, options, ct);
        Assert.NotNull(difference);
        return difference;
    }

    [Fact]
    public Task TheSameQueryTwice_Passes() => RunAsync(async (connection, ct) =>
    {
        var query = Keyed + " ORDER BY k DESC, v";
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(connection, query, query, NoParameters, cancellationToken: ct);
        Assert.Equal(4, rows);
    });

    [Fact]
    public Task AParameterSet_ReachesBothQueries() => RunAsync(async (connection, ct) =>
    {
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection,
            "SELECT x FROM generate_series(1, 5) AS g(x) WHERE x > $1 ORDER BY x",
            "SELECT x FROM generate_series(1, 5) AS g(x) WHERE $1 < x ORDER BY x",
            [2], cancellationToken: ct);
        Assert.Equal(3, rows);
    });

    [Fact]
    public Task APairThatDiffersOnlyInNullOrder_Fails_NamingTheFirstDifferingRow() => RunAsync(async (connection, ct) =>
    {
        /* PostgreSQL puts NULLs first in a descending sort, so the second query moves the NULL key from row 0 to the last row. */
        const string descending = Keyed + " ORDER BY k DESC, v";
        const string nullsLast = Keyed + " ORDER BY k DESC NULLS LAST, v";
        var message = await FailureOfAsync(connection, descending, nullsLast, ct);
        Assert.Contains("row index 0", message);
        Assert.Contains("column \"k\"", message);
        Assert.Contains("old: NULL", message);
        Assert.Contains("new: 3", message);
        Assert.Contains("old 4, new 4", message);

        var failure = await Assert.ThrowsAnyAsync<Exception>(() => StoreQueryDifferential.AssertSameRowsAsync(
            connection, descending, nullsLast, NoParameters, cancellationToken: ct));
        Assert.Contains("row index 0", failure.Message);
    });

    [Fact]
    public Task APairThatDiffersByOneMicrosecond_Fails() => RunAsync(async (connection, ct) =>
    {
        var message = await FailureOfAsync(
            connection, "SELECT TIMESTAMP '2026-01-01 00:00:00.000001' AS t", "SELECT TIMESTAMP '2026-01-01 00:00:00.000002' AS t", ct);
        Assert.Contains("row index 0", message);
        Assert.Contains("column \"t\"", message);
        Assert.Contains("2026-01-01T00:00:00.0000010", message);
        Assert.Contains("2026-01-01T00:00:00.0000020", message);
    });

    [Fact]
    public Task ANullIsNeverAnEmptyStringOrAZero_AndANumberOfAnotherTypeIsADifference() => RunAsync(async (connection, ct) =>
    {
        Assert.Contains("old: NULL", await FailureOfAsync(connection, "SELECT NULL::text AS v", "SELECT '' AS v", ct));
        Assert.Contains("old: NULL", await FailureOfAsync(connection, "SELECT NULL::int AS n", "SELECT 0 AS n", ct));
        Assert.Contains("new: NULL", await FailureOfAsync(connection, "SELECT 0 AS n", "SELECT NULL::int AS n", ct));
        Assert.Contains("(Int32)", await FailureOfAsync(connection, "SELECT 1::int AS n", "SELECT 1::bigint AS n", ct));
    });

    [Fact]
    public Task DifferentColumnsOrRowCounts_Fail_NamingBoth() => RunAsync(async (connection, ct) =>
    {
        var columns = await FailureOfAsync(connection, "SELECT 1 AS a", "SELECT 1 AS b", ct);
        Assert.Contains("different columns", columns);
        Assert.Contains("Old (1): a", columns);
        Assert.Contains("New (1): b", columns);

        var counts = await FailureOfAsync(connection, "SELECT x FROM generate_series(1, 3) AS g(x)", "SELECT x FROM generate_series(1, 2) AS g(x)", ct);
        Assert.Contains("old 3, new 2", counts);
        Assert.Contains("row index 2", counts);
    });

    [Fact]
    public Task ATolerance_LetsANamedFloatColumnDiffer_AndNothingElse() => RunAsync(async (connection, ct) =>
    {
        const string summed = "SELECT 0.1::float8 + 0.2::float8 AS total, 7 AS n";
        const string direct = "SELECT 0.3::float8 AS total, 7 AS n";
        Assert.Contains("column \"total\"", await FailureOfAsync(connection, summed, direct, ct));

        var options = new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("total", 1e-9, "the self-test sums the same doubles in a different order")] };
        await StoreQueryDifferential.AssertSameRowsAsync(connection, summed, direct, NoParameters, options, ct);

        var other = await FailureOfAsync(connection, summed, "SELECT 0.3::float8 AS total, 8 AS n", ct, options);
        Assert.Contains("column \"n\"", other);

        var tight = new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("total", 1e-9, "a tolerance too tight for a 1 percent gap")] };
        Assert.Contains("column \"total\"", await FailureOfAsync(connection, summed, "SELECT 0.303::float8 AS total, 7 AS n", ct, tight));

        await Assert.ThrowsAsync<InvalidOperationException>(() => StoreQueryDifferential.CompareAsync(
            connection, direct, direct, NoParameters,
            new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("n", 0.5, "an integer column is not allowed a tolerance")] }, ct));
        await Assert.ThrowsAsync<ArgumentException>(() => StoreQueryDifferential.CompareAsync(
            connection, summed, direct, NoParameters,
            new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("total", 1e-9, " ")] }, ct));
    });

    [Fact]
    public Task TheUnorderedMode_ComparesAMultiset() => RunAsync(async (connection, ct) =>
    {
        const string ascending = "SELECT * FROM (VALUES (1), (2), (2)) AS t(k) ORDER BY k";
        const string descending = "SELECT * FROM (VALUES (1), (2), (2)) AS t(k) ORDER BY k DESC";
        var unordered = new StoreDifferentialOptions { Unordered = true };

        Assert.Contains("row index 0", await FailureOfAsync(connection, ascending, descending, ct));
        await StoreQueryDifferential.AssertSameRowsAsync(connection, ascending, descending, NoParameters, unordered, ct);

        var message = await FailureOfAsync(connection, ascending, "SELECT * FROM (VALUES (1), (1), (2)) AS t(k)", ct, unordered);
        Assert.Contains("multiset", message);
        Assert.Contains("appears 1 time(s) in old and 2 in new", message);
    });
}
