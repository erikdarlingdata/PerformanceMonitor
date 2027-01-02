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
/// <summary>The statement history's ready check, and which statements its cap keeps on a tie (#5097).</summary>
public sealed class StoreStatementHistorySnapshotLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static readonly DateTime T0 = new(2026, 3, 1, 10, 0, 0, DateTimeKind.Unspecified);

    private const string Stats = "role_name text, queryid bigint, calls bigint, total_exec_ms double precision, max_exec_ms double precision, "
        + "rows_returned bigint, shared_blks_hit bigint, shared_blks_read bigint, temp_blks_written bigint, "
        + "shared_blks_dirtied bigint, shared_blks_written bigint, wal_bytes numeric, wal_fpi bigint";

    /* The reader functions, and a pg_settings that says the extension is loaded: the test server may not preload it. */
    private const string Fakes = "CREATE TABLE public.fake_stats (" + Stats + """
        );
        CREATE FUNCTION config.store_statement_stats_v2() RETURNS SETOF public.fake_stats LANGUAGE sql AS $$ SELECT * FROM public.fake_stats $$;
        CREATE FUNCTION config.store_statement_stats_info() RETURNS TABLE (stats_reset timestamptz, dealloc bigint)
        LANGUAGE sql AS $$ SELECT NULL::timestamptz, 0::bigint $$;
        CREATE SCHEMA fakeset;
        CREATE TABLE fakeset.pg_settings (name text, setting text);
        INSERT INTO fakeset.pg_settings VALUES ('pg_stat_statements.max', '5000');
        SET search_path = fakeset, pg_catalog, public;
        """;

    [Fact]
    public async Task TheReadyCheck_IsFalse_WithoutTheTempPrivilegeOrTheLoadedExtension()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, Fakes, ct);
            var role = "hist_" + Guid.NewGuid().ToString("N")[..12];
            await ExecAsync(store, $"CREATE ROLE {role}", ct);
            try
            {
                var database = (string)(await ScalarAsync(store, "SELECT quote_ident(current_database())", ct))!;
                await ExecAsync(store, $"GRANT USAGE ON SCHEMA config, fakeset TO {role}; GRANT SELECT ON fakeset.pg_settings TO {role}; "
                    + $"REVOKE TEMP ON DATABASE {database} FROM PUBLIC; GRANT TEMP ON DATABASE {database} TO {role}", ct);

                await ExecAsync(store, $"SET ROLE {role}", ct);
                Assert.Equal(true, await ScalarAsync(store, StoreStatementHistory.ReaderReadySql, ct));

                await ExecAsync(store, $"RESET ROLE; REVOKE TEMP ON DATABASE {database} FROM {role}; SET ROLE {role}", ct);
                Assert.Equal(false, await ScalarAsync(store, StoreStatementHistory.ReaderReadySql, ct));

                await ExecAsync(store, $"RESET ROLE; GRANT TEMP ON DATABASE {database} TO {role}; DELETE FROM fakeset.pg_settings; SET ROLE {role}", ct);
                Assert.Equal(false, await ScalarAsync(store, StoreStatementHistory.ReaderReadySql, ct));
            }
            finally
            {
                await ExecAsync(store, $"RESET ROLE; DROP OWNED BY {role}; DROP ROLE {role}", CancellationToken.None);
            }
        });
    }

    [Fact]
    public async Task OnATie_TheCapKeepsTheLowestQueryIds_ThenTheFirstRoleName()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, Fakes, ct);
            await StoreStatementHistory.SnapshotAsync(store, T0, null, ct);

            /* Every statement took the same time. The last place in the cap is a tie on the query id too. */
            var cap = StoreStatementHistory.TopStatements;
            await ExecAsync(store, $"INSERT INTO public.fake_stats SELECT 'zeta', g, 1, 100, 100, 1, 0, 0, 0 FROM generate_series({cap + 5}, {cap}, -1) AS g", ct);
            await ExecAsync(store, $"INSERT INTO public.fake_stats SELECT 'owner', g, 1, 100, 100, 1, 0, 0, 0 FROM generate_series({cap}, 1, -1) AS g", ct);
            var result = await StoreStatementHistory.SnapshotAsync(store, T0.AddHours(1), null, ct);

            Assert.Equal(cap, result.StatementsKept);
            Assert.Equal((long)cap, await ScalarAsync(store, $"SELECT count(*) FROM collect.store_statement_history WHERE role_name = 'owner' AND queryid BETWEEN 1 AND {cap}", ct));
            Assert.Equal(3600, await ScalarAsync(store, "SELECT DISTINCT interval_seconds FROM collect.store_statement_history", ct));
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
