/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10206: the self-tests of <see cref="StoreQueryDifferential"/> on DuckDB, on a temp database file. A helper that never fails proves
/// nothing, so each rule it states is shown here on a pair that breaks it: the same query twice passes, and a pair that differs only in NULL
/// order, only by a microsecond, only in a NULL against an empty string or a zero, only in column names, or only in row count fails with a
/// diff that names the first differing row. The tolerance and the unordered mode each pass where they should and fail where they should.
/// </summary>
public sealed class StoreQueryDifferentialTests : IDisposable
{
    private const string Keyed = "SELECT * FROM (VALUES (1, 'a'), (NULL::INTEGER, 'b'), (3, NULL::VARCHAR), (3, 'c')) AS t(k, v)";

    private static readonly object?[] NoParameters = [];

    private readonly string _tempDir;
    private readonly string _dbPath;

    public StoreQueryDifferentialTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "differential.duckdb");
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* Best-effort cleanup */ }
    }

    private async Task<DuckDBConnection> OpenAsync()
    {
        var connection = new DuckDBConnection($"Data Source={_dbPath}");
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        return connection;
    }

    private async Task<string> FailureOfAsync(DuckDBConnection connection, string oldSql, string newSql, StoreDifferentialOptions? options = null)
    {
        var (difference, _) = await StoreQueryDifferential.CompareAsync(
            connection, oldSql, newSql, NoParameters, options, TestContext.Current.CancellationToken);
        Assert.NotNull(difference);
        return difference;
    }

    [Fact]
    public async Task TheSameQueryTwice_Passes()
    {
        using var connection = await OpenAsync();
        const string query = Keyed + " ORDER BY k DESC NULLS FIRST, v";
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection, query, query, NoParameters, cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(4, rows);
    }

    [Fact]
    public async Task AParameterSet_ReachesBothQueries()
    {
        using var connection = await OpenAsync();
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection,
            "SELECT x FROM range(1, 6) AS g(x) WHERE x > $1 ORDER BY x",
            "SELECT x FROM range(1, 6) AS g(x) WHERE $1 < x ORDER BY x",
            [2], cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(3, rows);
    }

    [Fact]
    public async Task APairThatDiffersOnlyInNullOrder_Fails_NamingTheFirstDifferingRow()
    {
        using var connection = await OpenAsync();
        /* DuckDB's default puts NULLs last in both directions, so the pair names the placement on both sides: the NULL key moves from row 0 to the last row. */
        const string nullsFirst = Keyed + " ORDER BY k DESC NULLS FIRST, v";
        const string nullsLast = Keyed + " ORDER BY k DESC NULLS LAST, v";
        var message = await FailureOfAsync(connection, nullsFirst, nullsLast);
        Assert.Contains("row index 0", message);
        Assert.Contains("column \"k\"", message);
        Assert.Contains("old: NULL", message);
        Assert.Contains("new: 3", message);
        Assert.Contains("old 4, new 4", message);

        var failure = await Assert.ThrowsAnyAsync<Exception>(() => StoreQueryDifferential.AssertSameRowsAsync(
            connection, nullsFirst, nullsLast, NoParameters, cancellationToken: TestContext.Current.CancellationToken));
        Assert.Contains("row index 0", failure.Message);
    }

    [Fact]
    public async Task APairThatDiffersByOneMicrosecond_Fails()
    {
        using var connection = await OpenAsync();
        var message = await FailureOfAsync(
            connection, "SELECT TIMESTAMP '2026-01-01 00:00:00.000001' AS t", "SELECT TIMESTAMP '2026-01-01 00:00:00.000002' AS t");
        Assert.Contains("row index 0", message);
        Assert.Contains("column \"t\"", message);
        Assert.Contains("2026-01-01T00:00:00.0000010", message);
        Assert.Contains("2026-01-01T00:00:00.0000020", message);
    }

    [Fact]
    public async Task ANullIsNeverAnEmptyStringOrAZero_AndANumberOfAnotherTypeIsADifference()
    {
        using var connection = await OpenAsync();
        Assert.Contains("old: NULL", await FailureOfAsync(connection, "SELECT NULL::VARCHAR AS v", "SELECT '' AS v"));
        Assert.Contains("old: NULL", await FailureOfAsync(connection, "SELECT NULL::INTEGER AS n", "SELECT 0 AS n"));
        Assert.Contains("new: NULL", await FailureOfAsync(connection, "SELECT 0 AS n", "SELECT NULL::INTEGER AS n"));
        Assert.Contains("(Int32)", await FailureOfAsync(connection, "SELECT 1::INTEGER AS n", "SELECT 1::BIGINT AS n"));
    }

    [Fact]
    public async Task DifferentColumnsOrRowCounts_Fail_NamingBoth()
    {
        using var connection = await OpenAsync();
        var columns = await FailureOfAsync(connection, "SELECT 1 AS a", "SELECT 1 AS b");
        Assert.Contains("different columns", columns);
        Assert.Contains("Old (1): a", columns);
        Assert.Contains("New (1): b", columns);

        var counts = await FailureOfAsync(connection, "SELECT x FROM range(1, 4) AS g(x)", "SELECT x FROM range(1, 3) AS g(x)");
        Assert.Contains("old 3, new 2", counts);
        Assert.Contains("row index 2", counts);
    }

    [Fact]
    public async Task ATolerance_LetsANamedFloatColumnDiffer_AndNothingElse()
    {
        using var connection = await OpenAsync();
        var ct = TestContext.Current.CancellationToken;
        const string summed = "SELECT 0.1::DOUBLE + 0.2::DOUBLE AS total, 7 AS n";
        const string direct = "SELECT 0.3::DOUBLE AS total, 7 AS n";
        Assert.Contains("column \"total\"", await FailureOfAsync(connection, summed, direct));

        var options = new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("total", 1e-9, "the self-test sums the same doubles in a different order")] };
        await StoreQueryDifferential.AssertSameRowsAsync(connection, summed, direct, NoParameters, options, ct);

        var other = await FailureOfAsync(connection, summed, "SELECT 0.3::DOUBLE AS total, 8 AS n", options);
        Assert.Contains("column \"n\"", other);

        var tight = new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("total", 1e-9, "a tolerance too tight for a 1 percent gap")] };
        Assert.Contains("column \"total\"", await FailureOfAsync(connection, summed, "SELECT 0.303::DOUBLE AS total, 7 AS n", tight));

        await Assert.ThrowsAsync<InvalidOperationException>(() => StoreQueryDifferential.CompareAsync(
            connection, direct, direct, NoParameters,
            new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("n", 0.5, "an integer column is not allowed a tolerance")] }, ct));
        await Assert.ThrowsAsync<ArgumentException>(() => StoreQueryDifferential.CompareAsync(
            connection, summed, direct, NoParameters,
            new StoreDifferentialOptions { FloatTolerances = [new StoreFloatTolerance("total", 1e-9, " ")] }, ct));
    }

    [Fact]
    public async Task TheUnorderedMode_ComparesAMultiset()
    {
        using var connection = await OpenAsync();
        const string ascending = "SELECT * FROM (VALUES (1), (2), (2)) AS t(k) ORDER BY k";
        const string descending = "SELECT * FROM (VALUES (1), (2), (2)) AS t(k) ORDER BY k DESC";
        var unordered = new StoreDifferentialOptions { Unordered = true };

        Assert.Contains("row index 0", await FailureOfAsync(connection, ascending, descending));
        await StoreQueryDifferential.AssertSameRowsAsync(
            connection, ascending, descending, NoParameters, unordered, TestContext.Current.CancellationToken);

        var message = await FailureOfAsync(connection, ascending, "SELECT * FROM (VALUES (1), (1), (2)) AS t(k)", unordered);
        Assert.Contains("multiset", message);
        Assert.Contains("appears 1 time(s) in old and 2 in new", message);
    }
}
