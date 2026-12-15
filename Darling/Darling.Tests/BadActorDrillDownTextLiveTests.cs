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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11735: which query text a bad actor finding shows when one hash carries several texts in the window. The text is the greatest among the
/// pair's rows at its newest collection_time (what Lite shows since #11246), and a tie at that time goes to the greatest text in code point
/// order, not the order of the database's collation. Live because the claim is which string the engine's <c>MAX</c> returns.
/// </summary>
[Collection("live-postgres")]
public sealed class BadActorDrillDownTextLiveTests
{
    private const int TestServerId = -1173500;
    private const string TestServerName = "BadActorTextSrv";

    private static DateTime TruncateToSeconds(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static async Task<NpgsqlConnection> OpenWithSearchPathAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection);
        await setPath.ExecuteNonQueryAsync(ct);
        return connection;
    }

    private static async Task SeedAsync(NpgsqlConnection c, string hash, string planHash, DateTime collectionTime, string text, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     sql_handle, plan_handle, creation_time, query_text, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, min_dop, max_dop)
VALUES
    ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)", c);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(TestServerId);
        command.Parameters.AddWithValue(TestServerName);
        command.Parameters.AddWithValue("TextDb");
        command.Parameters.AddWithValue(hash);
        command.Parameters.AddWithValue(planHash);
        command.Parameters.AddWithValue("0x11735SQLH");
        command.Parameters.AddWithValue(planHash + "H");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTime.AddDays(-1), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(text);
        command.Parameters.AddWithValue(100L);
        command.Parameters.AddWithValue(100L * 5_000L);
        command.Parameters.AddWithValue(100L * 10_000L);
        command.Parameters.AddWithValue(100L * 1_000L);
        command.Parameters.AddWithValue(0L);
        command.Parameters.AddWithValue(1);
        command.Parameters.AddWithValue(1);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteTestRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("DELETE FROM query_stats WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(TestServerId);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>Seeds <paramref name="rows"/> (plan, minutes before <paramref name="periodEnd"/>, text) for one hash.</summary>
    private static async Task SeedRowsAsync(
        string connectionString, string hash, DateTime periodEnd, (string Plan, int MinutesBeforeEnd, string Text)[] rows, CancellationToken ct)
    {
        await using var connection = await OpenWithSearchPathAsync(connectionString, ct);
        foreach (var (plan, minutes, text) in rows)
            await SeedAsync(connection, hash, plan, periodEnd.AddMinutes(-minutes), text, ct);
    }

    /// <summary>The query text the bad actor drill-down shows for <paramref name="hash"/>, in the window that ends at <paramref name="periodEnd"/>.</summary>
    private static async Task<string> ReadShownTextAsync(string connectionString, string hash, DateTime periodEnd, CancellationToken ct)
    {
        var context = new AnalysisContext
        {
            ServerId = TestServerId,
            ServerName = TestServerName,
            TimeRangeStart = periodEnd.AddHours(-4),
            TimeRangeEnd = periodEnd,
            ServerUtcOffset = TimeSpan.Zero,
        };
        var factKey = "BAD_ACTOR_" + hash;
        var finding = new AnalysisFinding { RootFactKey = factKey, StoryPath = factKey, PathKeys = [factKey], Severity = 1.0, DatabaseName = "TextDb" };
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);
        Assert.NotNull(finding.DrillDown);
        Assert.True(finding.DrillDown.TryGetValue("bad_actor_query", out var raw), "bad_actor_query was not collected");
        return JsonSerializer.SerializeToElement(raw).GetProperty("query_text").GetString()!;
    }

    /// <summary>Seeds <paramref name="rows"/> (plan, minutes before the window end, text) for one hash on the shared store and returns the text the bad actor drill-down shows.</summary>
    private static async Task<string> ShownTextAsync(string hash, params (string Plan, int MinutesBeforeEnd, string Text)[] rows)
    {
        var connectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #11735 bad-actor text test.");

        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;

        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using (var connection = await OpenWithSearchPathAsync(connectionString!, ct))
        {
            await DeleteTestRowsAsync(connection, ct);
        }

        try
        {
            var periodEnd = TruncateToSeconds(DateTime.UtcNow);
            await SeedRowsAsync(connectionString!, hash, periodEnd, rows, ct);
            var shown = await ReadShownTextAsync(connectionString!, hash, periodEnd, ct);
            bodySucceeded = true;
            return shown;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, DeleteTestRowsAsync);
        }
    }

    /// <summary>
    /// The locale part of a <c>CREATE DATABASE</c> whose default text order is linguistic (not byte order), found on this cluster: ICU's root
    /// collation when the server has ICU, else a libc <c>en_US</c> UTF-8 collation. A cluster with neither fails the test here, with the reason,
    /// because without one the tie test below could not tell <c>COLLATE "C"</c> from its absence.
    /// </summary>
    private static async Task<string> LinguisticLocaleClauseAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using (var icu = new NpgsqlCommand("SELECT 1 FROM pg_collation WHERE collname = 'und-x-icu' AND collprovider = 'i'", connection))
        {
            if (await icu.ExecuteScalarAsync(ct) is not null)
                return "LOCALE_PROVIDER icu ICU_LOCALE 'und' LC_COLLATE 'C' LC_CTYPE 'C'";
        }

        await using var libc = new NpgsqlCommand(
            "SELECT collname FROM pg_collation WHERE collprovider = 'c' AND lower(collname) IN ('en_us.utf8', 'en_us.utf-8') ORDER BY collname LIMIT 1", connection);
        if (await libc.ExecuteScalarAsync(ct) is string name)
            return $"LC_COLLATE '{name}' LC_CTYPE '{name}'";

        Assert.Fail("DARLING_TEST_PG's cluster has no linguistic collation (no ICU 'und-x-icu', no libc en_US UTF-8 in pg_collation), "
            + "so the #11735 tie test cannot make a database whose text order differs from code point order.");
        return "";
    }

    [Fact]
    public async Task TheTextShown_IsTheNewestRowsText_NotTheGreatestOfTheWindow()
    {
        /* The older text sorts after the newer one under any collation, and it is the one the whole-window MAX returned before #11735. */
        var shown = await ShownTextAsync("0x11735NEWEST",
            ("0x11735PLANOLD", 180, "SELECT zzz_older_variant"),
            ("0x11735PLANNEW", 30, "SELECT aaa_newer_variant"));
        Assert.Equal("SELECT aaa_newer_variant", shown);
    }

    [Fact]
    public async Task ATieOfTextsAtTheNewestTime_GoesToTheGreatestCodePoint_NotTheDatabaseCollation()
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #11735 bad-actor text test.");
        var ct = TestContext.Current.CancellationToken;

        /* A store of its own whose default text order is linguistic, so the greatest text by the database's collation is not the greatest by
           code point. The shared test store orders by code point already, and a pick that never named its collation would pass there. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, localeClause: await LinguisticLocaleClauseAsync(baseConnectionString!, ct));
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var periodEnd = TruncateToSeconds(DateTime.UtcNow);

        /* One time, two texts, a lower case letter and a capital: this store's order puts "B_variant" after "a_variant", code point order puts
           "a_variant" after "B_variant". The pick is "a_variant", the same string Lite's DuckDB read shows for the same rows. */
        const string caseHash = "0x11735TIE";
        await SeedRowsAsync(scratch.ConnectionString, caseHash, periodEnd,
            [("0x11735PLANA", 30, "SELECT a_variant"), ("0x11735PLANB", 30, "SELECT B_variant")], ct);

        /* The premise: on this store the plain MAX over the same rows is the other one. Without it a passing read proves nothing. */
        await using (var connection = await OpenWithSearchPathAsync(scratch.ConnectionString, ct))
        await using (var plainMax = new NpgsqlCommand("SELECT MAX(query_text) FROM v_query_stats WHERE query_hash = $1", connection))
        {
            plainMax.Parameters.AddWithValue(caseHash);
            Assert.Equal("SELECT B_variant", (string?)await plainMax.ExecuteScalarAsync(ct));
        }

        Assert.Equal("SELECT a_variant", await ReadShownTextAsync(scratch.ConnectionString, caseHash, periodEnd, ct));

        /* A character from U+E000 to U+FFFF beside a supplementary one: the supplementary has the greater code point, which a comparison by
           UTF-16 code unit would put first. */
        const string planeHash = "0x11735PLANE";
        await SeedRowsAsync(scratch.ConnectionString, planeHash, periodEnd,
            [("0x11735PLANC", 30, "tie \uFFFD"), ("0x11735PLAND", 30, "tie \U0001F600")], ct);
        Assert.Equal("tie \U0001F600", await ReadShownTextAsync(scratch.ConnectionString, planeHash, periodEnd, ct));
    }
}
