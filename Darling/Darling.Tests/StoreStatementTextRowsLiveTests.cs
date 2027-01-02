/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database. */
/// <summary>The store's own statement texts, read through a reader function that filters nothing (#5097).</summary>
public sealed class StoreStatementTextRowsLiveTests
{
    private const string Secret = "COPY t FROM PROGRAM 'PGPASSWORD=hunter2 psql -c x'";

    /// <summary>Runs the statements themselves: the tools mask a second time after the read, which would hide a text the SQL let through.</summary>
    [Fact]
    public async Task AReaderFunctionWithoutTheFilter_StillGivesNoPasswordText_InTheRankingOrTheHistory()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        var bodySucceeded = false;
        try
        {
            await using (var stub = new NpgsqlCommand($"""
                DROP FUNCTION IF EXISTS config.store_statement_stats();
                CREATE FUNCTION config.store_statement_stats()
                RETURNS TABLE (role_name text, queryid bigint, calls bigint, total_exec_ms double precision, mean_exec_ms double precision, max_exec_ms double precision, total_plan_ms double precision, rows_returned bigint, shared_blks_hit bigint, shared_blks_read bigint, temp_blks_written bigint, query text)
                LANGUAGE sql
                AS $stub$
                    SELECT 'owner'::text, v.queryid, 1::bigint, v.ms, v.ms, v.ms, 0::double precision, 0::bigint, 0::bigint, 0::bigint, 0::bigint, v.query
                    FROM (VALUES (1::bigint, 2::double precision, $q${Secret}$q$), (2::bigint, 1::double precision, 'SELECT 1')) AS v (queryid, ms, query)
                $stub$;
                """, store))
            {
                await stub.ExecuteNonQueryAsync(ct);
            }

            await using (var ranked = new NpgsqlCommand(DarlingMcpStoreQueryStatsTools.BuildStatementsSql("total_exec_ms"), store))
            {
                ranked.Parameters.Add(new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlDbType.Text });
                ranked.Parameters.AddWithValue(10);
                AssertOnlyTheSecretIsWithheld(await ReadAsync(ranked, 1, 10, ct));
            }

            await using (var history = new NpgsqlCommand(DarlingMcpStoreQueryHistoryTools.TextSql, store))
            {
                history.Parameters.Add(new NpgsqlParameter { Value = new[] { 1L, 2L }, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
                AssertOnlyTheSecretIsWithheld(await ReadAsync(history, 0, 1, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static void AssertOnlyTheSecretIsWithheld(Dictionary<long, string> texts)
    {
        Assert.Equal(2, texts.Count);
        Assert.DoesNotContain("hunter2", texts[1], StringComparison.Ordinal);
        Assert.Equal("SELECT 1", texts[2]);
    }

    private static async Task<Dictionary<long, string>> ReadAsync(NpgsqlCommand command, int idOrdinal, int textOrdinal, CancellationToken ct)
    {
        var texts = new Dictionary<long, string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            texts.Add(reader.GetInt64(idOrdinal), reader.GetString(textOrdinal));
        }

        return texts;
    }
}
