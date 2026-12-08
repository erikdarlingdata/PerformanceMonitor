/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11061: a background <c>CREATE INDEX CONCURRENTLY</c> that fails part way leaves an INVALID index that every insert maintains and no
/// read uses. The build's own failure path drops it at once, on the plain tables and on a day-partitioned table's leaves, and a build that
/// ends because the service is stopping leaves it for the next start's check, since <c>DROP INDEX CONCURRENTLY</c> waits on other
/// transactions and would hold the stop up.
///
/// <para>The failure is made deterministic by an open transaction on a second connection. A concurrent build creates its index INVALID,
/// then waits for every older transaction to end before it validates, so the build is parked in that wait until its statement timeout
/// (or a cancel) ends it, with its INVALID index in the catalog. The holder touches no table, so it takes no lock the drop waits on.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its own
   database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStoreBackgroundIndexFailedBuildLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string InvalidIndexesNamedSql =
        "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE NOT i.indisvalid AND c.relname LIKE @pattern";

    /// <summary>Invalid indexes whose name matches <paramref name="pattern"/> (a LIKE pattern).</summary>
    private static async Task<long> InvalidCountAsync(NpgsqlConnection connection, string pattern, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(InvalidIndexesNamedSql, connection);
        command.Parameters.AddWithValue("pattern", pattern);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A second session whose open transaction holds an xid and a snapshot but no table lock.</summary>
    private static async Task<NpgsqlConnection> OpenHolderAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var holder = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await holder.OpenAsync(ct);
            await ExecAsync(holder, "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT txid_current()", ct);
            return holder;
        }
        catch
        {
            /* The caller never receives the connection when BEGIN throws, so nothing else would dispose it. */
            await holder.DisposeAsync();
            throw;
        }
    }

    private static string ShortName(QueryStoreBackgroundIndexes.IndexSpec spec) => spec.IndexName[(spec.IndexName.IndexOf('.', StringComparison.Ordinal) + 1)..];

    [Fact]
    public async Task AFailedBuild_DropsItsInvalidLeftoverAtOnce_OnEveryPlainTableSpec()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;

        foreach (var spec in new[] { QueryStoreBackgroundIndexes.StatementTextServerLastSeen, QueryStoreBackgroundIndexes.GridDailyRanking })
        {
            await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var holder = await OpenHolderAsync(scratch, ct);

            await ExecAsync(connection, "SET statement_timeout = '2s'", ct);
            var failure = await Assert.ThrowsAnyAsync<PostgresException>(() =>
                QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct));
            Assert.Equal(PostgresErrorCodes.QueryCanceled, failure.SqlState);

            Assert.Equal(0, await InvalidCountAsync(connection, ShortName(spec), ct));

            /* The next ensure, with the holder gone, builds it valid: the cleanup did not cost the retry anything. */
            await ExecAsync(holder, "ROLLBACK", ct);
            await ExecAsync(connection, "RESET statement_timeout", ct);
            await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct);
            Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, spec, 30, ct), spec.IndexName);
        }
    }

    [Fact]
    public async Task AFailedLeafBuild_OnADayPartitionedTable_DropsItsInvalidChildAtOnce()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;
        var spec = QueryStoreBackgroundIndexes.WideServerFirstExec;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var holder = await OpenHolderAsync(scratch, ct);

        /* The parent's ON ONLY index is INVALID by design until every leaf attaches, and its name has no suffix, so the pattern is the leaves'. */
        var leafPattern = ShortName(spec).Replace("_", "\\_", StringComparison.Ordinal) + "\\_%";

        await using var reader = new NpgsqlConnection(scratch.ConnectionString);
        await reader.OpenAsync(ct);

        /* The statement timeout is long enough for the reader below to see the parked build's INVALID child before the timeout ends it. */
        await ExecAsync(connection, "SET statement_timeout = '6s'", ct);
        var ensure = Assert.ThrowsAnyAsync<PostgresException>(() =>
            QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct));

        /* A leaf's build is parked with its INVALID child in the catalog. Without this, a failure before any child exists would pass the check below for nothing. */
        await TestWait.UntilAsync(
            async () => await InvalidCountAsync(reader, leafPattern, ct) == 1,
            "the parked leaf build's INVALID child to appear in the catalog", TimeSpan.FromSeconds(5), ct);

        var failure = await ensure;
        Assert.Equal(PostgresErrorCodes.QueryCanceled, failure.SqlState);

        Assert.Equal(0, await InvalidCountAsync(reader, leafPattern, ct));

        /* The next ensure, with the holder gone, builds every leaf valid: the cleanup did not cost the retry anything. */
        await ExecAsync(holder, "ROLLBACK", ct);
        await ExecAsync(connection, "RESET statement_timeout", ct);
        await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, spec, 30, ct), spec.IndexName);
    }

    [Fact]
    public async Task ABuildCutShortByTheServiceStopping_LeavesItsInvalidIndexForTheNextStart_WhichDropsAndRebuildsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;
        var spec = QueryStoreBackgroundIndexes.GridDailyRanking;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var holder = await OpenHolderAsync(scratch, ct);

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(ct);
        stopping.CancelAfter(TimeSpan.FromSeconds(2));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, stopping.Token));

        await using var reader = new NpgsqlConnection(scratch.ConnectionString);
        await reader.OpenAsync(ct);
        Assert.Equal(1, await InvalidCountAsync(reader, ShortName(spec), ct));

        await ExecAsync(holder, "ROLLBACK", ct);
        await QueryStoreBackgroundIndexes.EnsureAsync(connection, spec, NullLogger.Instance, ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, spec, 30, ct));
    }
}
