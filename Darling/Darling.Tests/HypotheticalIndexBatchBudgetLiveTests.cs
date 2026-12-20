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
public sealed class HypotheticalIndexBatchBudgetLiveTests : IClassFixture<ScramTlsCluster>
{
    private readonly ScramTlsCluster cluster;

    public HypotheticalIndexBatchBudgetLiveTests(ScramTlsCluster cluster) => this.cluster = cluster;

    private const string Database = "pm12330_app";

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
        await using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task ACandidateThatWouldStartAStatementPastTheBudget_StopsThereAsBudget_AndTheCleanupStillRuns()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);

        var ct = TestContext.Current.CancellationToken;
        var admin = cluster.SuperuserConnectionString;
        var app = new NpgsqlConnectionStringBuilder(admin) { Database = Database, Pooling = false }.ConnectionString;

        try
        {
            await using (var probe = PostgresTlsChainPolicy.CreateConnection(admin))
            {
                await probe.OpenAsync(ct);
                await using var version = new NpgsqlCommand("SELECT pg_catalog.current_setting('server_version_num')::int / 10000", probe);
                var major = Convert.ToInt32(await version.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
                Assert.SkipWhen(major < HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan, "EXPLAIN (GENERIC_PLAN) needs PostgreSQL 16.");
            }

            await ExecAsync(admin, $"CREATE DATABASE {Database}", ct);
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
            await using (var connection = PostgresTlsChainPolicy.CreateConnection(app))
            {
                await connection.OpenAsync(ct);
                results = await HypotheticalIndexBatch.RunAsync(connection, candidates, 16, clock, ct);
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

            await using var logged = PostgresTlsChainPolicy.CreateConnection(app);
            await logged.OpenAsync(ct);
            await using var count = new NpgsqlCommand("SELECT count(*) FROM app.reset_log", logged);
            Assert.Equal(1L, Convert.ToInt64(await count.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            /* No TimescaleDB job worker is left running in the database when the drop goes ahead (#5480). */
            await ScratchPostgres.QuiesceTimescaleJobsAsync(admin, Database);
            foreach (var sql in new[]
            {
                $"SELECT pg_catalog.pg_terminate_backend(pid) FROM pg_catalog.pg_stat_activity WHERE datname = '{Database}'",
                $"DROP DATABASE IF EXISTS {Database}",
            })
            {
                try
                {
                    await ExecAsync(admin, sql, CancellationToken.None);
                }
                catch (PostgresException)
                {
                    /* Best effort: the cluster is deleted when the class ends. */
                }
            }
        }
    }
}

/// <summary>
/// #12330: the write cost note of a hypothetical index candidate reads its counters by column name. The note reads <c>PgTableCountersSql</c>, which the
/// table pages share, so a column added there must not move the inserts, updates and deletes it reports.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class HypotheticalIndexWriteCostLiveTests
{
    private const int ServerId = 912330;
    private const string ServerName = "idxwrite-srv";

    [Fact]
    public async Task TheWriteCostNote_ReportsEachSeededCounterOnItsOwn_AndNullsForATableWithNoSamples()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the write cost note live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

        /* Every counter moves by a different amount, so a column read from the wrong position shows as a wrong figure. The first sample carries
           none of them (a row from before the counters existed), which must not start the series. */
        async Task CountersAsync(DateTime at, long? ins, long? upd, long? del, long? hot) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes, heap_pages, toast_bytes,
     index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages, fillfactor,
     bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available, n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 1000000000, 122070, 0, 0, 1000, 0, 0, $2, 100, 100, 100, 1000000, 50.00, false, 8, false, $5, $6, $7, $8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, ins, upd, del, hot);
        await CountersAsync(now.AddDays(-3), null, null, null, null);
        await CountersAsync(now.AddDays(-2), 1_000, 400, 100, 300);
        await CountersAsync(now.AddDays(-1), 2_000, 900, 800, 550);

        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
            new ReadLatencyAccumulator())
        {
            StoreForTests = source,
        };

        var notes = await worker.ReadWriteCostNotesAsync(
            ServerId, "app", [("public", "orders"), null, ("public", "no_samples")], ct);

        Assert.Equal(3, notes.Count);
        using var seeded = JsonDocument.Parse(JsonSerializer.Serialize(notes[0]));
        Assert.Equal(1_000, seeded.RootElement.GetProperty("inserts").GetInt64());
        Assert.Equal(500, seeded.RootElement.GetProperty("updates").GetInt64());
        Assert.Equal(700, seeded.RootElement.GetProperty("deletes").GetInt64());
        Assert.Equal(250, seeded.RootElement.GetProperty("hot_updates").GetInt64());

        Assert.Null(notes[1]);

        using var none = JsonDocument.Parse(JsonSerializer.Serialize(notes[2]));
        Assert.Equal(JsonValueKind.Null, none.RootElement.GetProperty("inserts").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, none.RootElement.GetProperty("reason").ValueKind);
    }
}
