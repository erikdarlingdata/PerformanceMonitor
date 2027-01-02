/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>Which statement texts the hourly fetch takes from a target, in what order, and which it withholds.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgStatementTextFetchRowsLiveTests
{
    /* Statement 4 has two entries whose order differs by column, and statement 3 ran nested. */
    private const string LayoutRows = """
        (1, 'one', true, 90, 10), (2, 'two', true, 10, 90), (3, 'nested', false, 100, 100),
        (4, 'four by the new time', true, 50, 60), (4, 'four by the old time', true, 60, 50)
        """;

    [Theory]
    [InlineData(12, null, "nested", "one", "four by the old time")]
    [InlineData(16, "1.7", "nested", "one", "four by the old time")]
    [InlineData(13, null, "nested", "two", "four by the new time")]
    [InlineData(14, null, "two", "four by the new time", "one")]
    [InlineData(12, "1.9", "two", "four by the new time", "one")]
    public async Task TheFetch_RanksByTheTimeColumnOfTheExtensionVersion_AndLeavesNestedStatementsOutWhereTheyAreMarked(
        int major, string? extensionVersion, params string[] costliest)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await SeedAsync(connection, LayoutRows, ct);

        var rows = await FetchAsync(connection, isAurora: false, major, extensionVersion, limit: 3, ct);

        Assert.Equal(costliest, rows.Select(r => r[1]));
    }

    /// <summary>The text of a statement that carries a secret never leaves the target, in any column (#4348).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStatementThatCarriesASecret_IsWithheldOnTheTarget_AndItsNeighbourIsNot(bool isAurora)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        var role = "pm14673_" + System.Guid.NewGuid().ToString("N")[..8];
        await SeedAsync(connection, $"(1, 'ALTER ROLE {role} PASSWORD ''hunter2''', true, 2, 2), (2, 'SELECT count(*) FROM orders', true, 1, 1)", ct);

        var rows = await FetchAsync(connection, isAurora, 17, extensionVersion: null, limit: 10, ct);

        Assert.Equal([PgSensitiveStatementFilter.PlaceholderText, "SELECT count(*) FROM orders"], rows.Select(r => r[1]));
        Assert.DoesNotContain("hunter2", string.Join('\n', rows.SelectMany(r => r)), System.StringComparison.Ordinal);
    }

    private static Task SeedAsync(NpgsqlConnection connection, string rows, CancellationToken ct) => ExecuteAsync(connection, $"""
        CREATE SCHEMA pm_pgss;
        CREATE TABLE pm_pgss.pg_stat_statements (
            queryid bigint, query text, toplevel boolean, total_time double precision, total_exec_time double precision,
            userid oid DEFAULT 0, dbid oid DEFAULT 1);
        INSERT INTO pm_pgss.pg_stat_statements VALUES {rows};
        UPDATE pm_pgss.pg_stat_statements SET userid = (SELECT r.oid FROM pg_catalog.pg_roles AS r WHERE r.rolname = current_user);
        CREATE FUNCTION pm_pgss.aurora_stat_statements(showtext boolean) RETURNS SETOF pm_pgss.pg_stat_statements
            LANGUAGE sql AS 'SELECT * FROM pm_pgss.pg_stat_statements';
        """, ct);

    private static async Task<List<string[]>> FetchAsync(
        NpgsqlConnection connection, bool isAurora, int major, string? extensionVersion, int limit, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = LiveClock.Now(),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, IsAurora = isAurora },
            PgExtensionSchemas = new Dictionary<string, string> { ["pg_stat_statements"] = "pm_pgss" },
            PgFunctionSchemas = new Dictionary<string, string> { ["aurora_stat_statements"] = "pm_pgss" },
            PgExtensionVersions = extensionVersion is null ? null : new Dictionary<string, string> { ["pg_stat_statements"] = extensionVersion },
        };
        await using var command = new NpgsqlCommand(PgStatementText.FetchSqlFor(isAurora, major, context), connection);
        command.Parameters.AddWithValue(limit);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string[]>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(Enumerable.Range(0, reader.FieldCount).Select(i => reader.GetValue(i).ToString()!).ToArray());
        }

        return rows;
    }
}
