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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database. */
/// <summary>The statement scrub and the reader functions (#3904), run against an extension schema whose name needs quoting.</summary>
public sealed class StoreStatementScrubLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string OddSchema = "ext\"odd";

    [Fact]
    public async Task TheScrub_ResetsOnlyThisDatabasesSensitiveStatements_AndNeverQueryIdZero()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            /* Stand-ins for the extension's view and its reset, which records what it was asked to reset. */
            await ExecAsync(store, """
                CREATE SCHEMA "ext""odd";
                CREATE TABLE "ext""odd".pg_stat_statements (userid oid, dbid oid, queryid bigint, query text);
                CREATE TABLE public.reset_calls (userid oid, dbid oid, queryid bigint);
                CREATE FUNCTION "ext""odd".pg_stat_statements_reset(u oid, d oid, q bigint) RETURNS void
                LANGUAGE sql AS $$ INSERT INTO public.reset_calls VALUES (u, d, q) $$;
                INSERT INTO "ext""odd".pg_stat_statements
                SELECT 10, d.oid, v.queryid, v.query
                FROM pg_database AS d
                CROSS JOIN (VALUES (1::bigint, 'ALTER SUBSCRIPTION sub CONNECTION $p$password=plain$p$'), (0, 'ALTER SUBSCRIPTION sub CONNECTION $p$password=plain$p$'), (2, 'SELECT $1')) AS v(queryid, query)
                WHERE d.datname = current_database();
                INSERT INTO "ext""odd".pg_stat_statements
                SELECT 10, d.oid, 3, 'ALTER SUBSCRIPTION sub CONNECTION $p$password=plain$p$' FROM pg_database AS d WHERE d.datname = 'template1';
                """, ct);

            Assert.Equal(1L, await ScalarAsync(store, StoreStatementStats.BuildScrubSql(OddSchema), ct));

            Assert.Equal("10/1/true", await ScalarAsync(store,
                "SELECT string_agg(r.userid || '/' || r.queryid || '/' || (d.datname = current_database())::text, ',' ORDER BY r.queryid) FROM public.reset_calls AS r JOIN pg_database AS d ON d.oid = r.dbid", ct));
        });
    }

    [Fact]
    public async Task TheReaderFunctions_AreCreated_OverAnExtensionSchemaThatNeedsQuoting()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, """
                DROP EXTENSION IF EXISTS pg_stat_statements CASCADE;
                CREATE SCHEMA "ext""odd";
                CREATE EXTENSION pg_stat_statements SCHEMA "ext""odd";
                """, ct);

            await ExecAsync(store, StoreStatementStats.BuildFunctionSql("config", OddSchema), ct);

            foreach (var function in new[] { StoreStatementStats.FunctionName, StoreStatementStats.InfoFunctionName })
            {
                /* 55000 is the extension's own "must be loaded" error, so the name resolved. */
                try
                {
                    await ExecAsync(store, $"SELECT * FROM config.{function}()", ct);
                }
                catch (PostgresException ex)
                {
                    Assert.Equal("55000", ex.SqlState);
                }
            }
        });
    }

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        var bodySucceeded = false;
        try
        {
            await body(store, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
