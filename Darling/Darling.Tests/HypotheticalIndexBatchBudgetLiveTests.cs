/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12330: the batch's time budget is checked before every statement, not once per candidate. The clock is a fake that advances a fixed step each
/// time it is read (the batch reads it once before each statement), so the run is the same every time and takes no waiting. The planner, the
/// savepoints, the read-only transaction and the cleanup are real; hypopg is a stand-in function pair like the one in the batch's own live test,
/// and the reset stand-in logs the call that runs after the rollback, which is the cleanup this test proves still happens.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class HypotheticalIndexBatchBudgetLiveTests
{
    /// <summary>A clock whose reading goes up by a fixed step every time it is read. The first reading is zero.</summary>
    private sealed class SteppingClock(TimeSpan step) : TimeProvider
    {
        private long _next;

        public override long TimestampFrequency => 1000;

        public override long GetTimestamp()
        {
            var value = _next;
            _next += (long)step.TotalMilliseconds;
            return value;
        }
    }

    private static async Task ExecAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ACandidateThatWouldStartAStatementPastTheBudget_StopsThereAsBudget_AndTheCleanupStillRuns()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the hypothetical index budget live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var app = scratch.ConnectionString;

        await using (var probe = new NpgsqlConnection(app))
        {
            await probe.OpenAsync(ct);
            await using var version = new NpgsqlCommand(
                "SELECT pg_catalog.current_setting('server_version_num')::int / 10000, (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user)", probe);
            await using var reader = await version.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            Assert.SkipWhen(reader.GetInt32(0) < HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan, "EXPLAIN (GENERIC_PLAN) needs PostgreSQL 16.");
            Assert.SkipWhen(!reader.GetBoolean(1), "The hypopg stand-in is created in pg_catalog, which needs a superuser.");
        }

        await ExecAsync(app, """
            CREATE SCHEMA app;
            CREATE TABLE app.orders (id integer PRIMARY KEY, amount integer NOT NULL);
            INSERT INTO app.orders SELECT g, g FROM pg_catalog.generate_series(1, 2000) AS g;
            ANALYZE app.orders;
            CREATE TABLE app.reset_log (at timestamptz NOT NULL DEFAULT now());
            SET allow_system_table_mods = on;
            CREATE FUNCTION pg_catalog.hypopg_create_index(text, OUT indexrelid oid, OUT indexname text) RETURNS SETOF record LANGUAGE plpgsql AS $$
            BEGIN
              indexrelid := 0;
              indexname := 'hypo_budget_idx';
              RETURN NEXT;
            END $$;
            CREATE FUNCTION pg_catalog.hypopg_reset() RETURNS void LANGUAGE plpgsql AS $$
            BEGIN
              /* The reset after each candidate runs inside the read-only transaction and writes nothing. The one after the rollback is logged. */
              IF pg_catalog.current_setting('transaction_read_only') = 'off' THEN
                INSERT INTO app.reset_log DEFAULT VALUES;
              END IF;
            END $$;
            """, ct);

        /* A statement may start while the time used is under (budget - one client deadline). Five readings fit and the sixth does not:
           the reading before candidate A, its two plans today, the creation and its first plan with the index. The second plan with the
           index is the statement that would start past the budget. Candidate B is then never started. */
        var usable = HypotheticalIndexBatch.TimeBudgetSeconds - HypotheticalIndexExperiment.ForwardCommandTimeoutSeconds;
        var clock = new SteppingClock(TimeSpan.FromSeconds(usable / 5.5));

        HypotheticalIndexBatch.StatementInput Stmt(string id, string text) => new(id, text);
        var statements = new[]
        {
            Stmt("21", "SELECT id FROM app.orders WHERE amount = $1"),
            Stmt("22", "SELECT id FROM app.orders WHERE id = $1"),
        };
        var candidates = new List<HypotheticalIndexBatch.CandidateInput>
        {
            new("CREATE INDEX CONCURRENTLY ON \"app\".\"orders\" (\"amount\")", "CREATE INDEX ON \"app\".\"orders\" (\"amount\")", null, statements),
            new("CREATE INDEX CONCURRENTLY ON \"app\".\"orders\" (\"id\", \"amount\")", "CREATE INDEX ON \"app\".\"orders\" (\"id\", \"amount\")", null, statements),
        };

        IReadOnlyList<HypotheticalIndexBatch.CandidateResult> results;
        await using (var connection = new NpgsqlConnection(app))
        {
            await connection.OpenAsync(ct);
            results = await HypotheticalIndexBatch.RunAsync(connection, candidates, 16, clock, cancellationToken: ct);
        }

        Assert.Equal(2, results.Count);

        var cut = results[0];
        Assert.Equal(HypotheticalIndexBatch.OverBudget, cut.Status);
        Assert.Contains("with the index", cut.Reason, StringComparison.Ordinal);
        Assert.Null(cut.CostBefore);
        Assert.Null(cut.SavingPct);
        /* The statement it finished is listed, and the one that would have started past the budget is not. */
        var line = Assert.Single(cut.Statements);
        Assert.Equal("21", line.QueryId);
        Assert.Equal("planned", line.Status);

        var never = results[1];
        Assert.Equal(HypotheticalIndexBatch.OverBudget, never.Status);
        Assert.Empty(never.Statements);

        await using var logged = new NpgsqlConnection(app);
        await logged.OpenAsync(ct);
        await using var count = new NpgsqlCommand("SELECT count(*) FROM app.reset_log", logged);
        Assert.Equal(1L, Convert.ToInt64(await count.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
    }
}
