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
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12362 part A: <c>get_pg_autovacuum_health</c> returns the <c>recommendations</c> section for a seeded table that fell behind, through the store's
/// own reads. A mixed-case table proves the statement is quoted, and a table behind in only two samples proves it gets none.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingPgVacuumRecommendationsLiveTests
{
    private const int ServerId = -853923;
    private const string ServerName = "pg-vacuum-advice-e2e";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ATableBehindInThreeSamples_ComesBackWithItsAlterTable_AndAnotherBehindInTwoDoesNot()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* behind: dead tuples over the 200,050 trigger at every one of four samples. */
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "OrderLines", deadTuples: 300_000 + i * 1_000, vacuumThreshold: 200_050);
            }

            /* twice: over the trigger in two samples and under it in two. */
            await SeedAsync(connection, ct, MinutesAgo(40), "twice", deadTuples: 300_000, vacuumThreshold: 200_050);
            await SeedAsync(connection, ct, MinutesAgo(30), "twice", deadTuples: 300_000, vacuumThreshold: 200_050);
            await SeedAsync(connection, ct, MinutesAgo(20), "twice", deadTuples: 100, vacuumThreshold: 200_050);
            await SeedAsync(connection, ct, MinutesAgo(10), "twice", deadTuples: 100, vacuumThreshold: 200_050);

            var payload = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement;

            var section = payload.GetProperty("recommendations");
            Assert.Equal("statistics views only", section.GetProperty("basis").GetString()!.Split(',', '.')[0]);
            Assert.Contains("very large tables", section.GetProperty("large_table_note").GetString(), StringComparison.Ordinal);

            var item = Assert.Single(section.GetProperty("items").EnumerateArray());
            Assert.Equal("per_table_trigger", item.GetProperty("kind").GetString());
            Assert.Equal(
                "ALTER TABLE \"public\".\"OrderLines\" SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);",
                item.GetProperty("sql").GetString());
            Assert.Equal(4, item.GetProperty("numbers").GetProperty("samples_past_trigger").GetInt32());
            Assert.False(section.GetProperty("tables_truncated").GetBoolean());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>#12362 part C: the Viewer reads the advice through <see cref="DarlingPgVacuumAdvice"/>, and the tool (which the web page serves) is built on it: one seeded store gives both the same items.</summary>
    [Fact]
    public async Task TheSharedRead_GivesTheItemsTheToolServes_ForOneSeededStore()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "OrderLines", deadTuples: 300_000 + i * 1_000, vacuumThreshold: 200_050);
            }

            var served = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");
            var now = DateTime.UtcNow;
            var shared = await DarlingPgVacuumAdvice.ReadAsync(
                dataSource, ServerId, now.AddHours(-4), now, c => DarlingPgVacuumAdvice.ReadEngineAsync(dataSource, ServerId, c), null, ct);

            var servedItems = served.GetProperty("items").EnumerateArray()
                .Select(i => (i.GetProperty("kind").GetString(), i.GetProperty("target").GetString(), i.GetProperty("sql").GetString())).ToArray();
            var sharedItems = shared.Result.Items.Select(i => ((string?)i.Kind, i.Target, i.Sql)).ToArray();

            Assert.NotEmpty(servedItems);
            Assert.Equal(servedItems, sharedItems);
            Assert.Equal(served.GetProperty("tables_truncated").GetBoolean(), shared.TablesTruncated);
            Assert.Equal(served.GetProperty("basis").GetString(), shared.Result.Basis);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12362 part B: stored autovacuum log runs reach the MCP section. A table behind in four samples with 20 logged runs that each removed few
    /// tuples gets the raised trigger, and the basis counts the log runs. A second table with no logged run stays on the lowering and the statistics views.
    /// </summary>
    [Fact]
    public async Task StoredAutovacuumLogRuns_ReachTheSection_AsTheLogBasisAndTheRaiseAdvice()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "OrderLines", deadTuples: 70_000 + i * 1_000, vacuumThreshold: 50_050);
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "quiet", deadTuples: 300_000 + i * 1_000, vacuumThreshold: 200_050);
            }

            /* 20 completed automatic vacuums of public.OrderLines, a few minutes apart, each removing 5,000 tuples. */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_log_events
    (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, raw_line_hash,
     database_name, relation_name, is_analyze, duration_ms, tuples_removed, wal_bytes)
SELECT $1::bigint + g, $4::timestamp, $2::int, $3::text, $4::timestamp - g * INTERVAL '1 minute',
       'autovacuum', 'LOG', 'automatic vacuum of table ""appdb.public.OrderLines""', 'pg-vacuum-advice-run-' || g,
       'appdb', 'public.OrderLines', false, 4000, 5000, 2000000
FROM generate_series(1, 20) AS g",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)));

            var section = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");

            Assert.StartsWith("statistics views plus 20 automatic vacuum runs from the server log", section.GetProperty("basis").GetString(), StringComparison.Ordinal);
            var items = section.GetProperty("items").EnumerateArray().ToDictionary(i => i.GetProperty("target").GetString()!);
            var raised = items["\"public\".\"OrderLines\""];
            Assert.Equal("per_table_trigger_raise", raised.GetProperty("kind").GetString());
            Assert.Equal(
                "ALTER TABLE \"public\".\"OrderLines\" SET (autovacuum_vacuum_scale_factor = 0.0991, autovacuum_vacuum_threshold = 1000);",
                raised.GetProperty("sql").GetString());
            Assert.Equal(20, raised.GetProperty("numbers").GetProperty("log_vacuum_runs").GetInt32());
            Assert.Equal("per_table_trigger", items["\"public\".\"quiet\""].GetProperty("kind").GetString());
            Assert.False(items["\"public\".\"quiet\""].GetProperty("numbers").TryGetProperty("log_vacuum_runs", out _));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12680: PostgreSQL 18 caps the trigger line at <c>autovacuum_vacuum_max_threshold</c>. An often-vacuumed table whose line is the cap is told to
    /// raise the cap, and one below the cap keeps the scale factor advice and is told of a cap of its own. Without the setting (before 18) neither happens.
    /// </summary>
    [Fact]
    public async Task AnOftenVacuumedTableAtTheCap_IsToldToRaiseTheCap_AndOneBelowItKeepsTheScaleFactor()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "capped", deadTuples: 70_000 + i * 1_000, vacuumThreshold: 60_050);
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "below", deadTuples: 70_000 + i * 1_000, vacuumThreshold: 55_050);
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "above", deadTuples: 70_000 + i * 1_000, vacuumThreshold: 65_050);
            }

            foreach (var table in new[] { "capped", "below", "above" })
            {
                await SeedLogRunsAsync(connection, ct, table, isAnalyze: false, fromMinute: 1, toMinute: 20);
            }

            async Task<Dictionary<string, JsonElement>> ItemsAsync() =>
                JsonDocument.Parse(await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4))
                    .RootElement.GetProperty("recommendations").GetProperty("items").EnumerateArray()
                    .ToDictionary(i => i.GetProperty("target").GetString()!);

            const string OwnCap = "its own autovacuum_vacuum_max_threshold";
            var before18 = await ItemsAsync();
            Assert.All(before18.Values, i => Assert.DoesNotContain(OwnCap, i.GetProperty("summary").GetString(), StringComparison.Ordinal));

            await SeedConfigAsync(connection, ct, MinutesAgo(5), "autovacuum_vacuum_max_threshold", "60050");
            var items = await ItemsAsync();
            var capped = items["\"public\".\"capped\""];
            Assert.Equal("per_table_trigger_raise", capped.GetProperty("kind").GetString());
            Assert.Equal("ALTER TABLE \"public\".\"capped\" SET (autovacuum_vacuum_max_threshold = 120100);", capped.GetProperty("sql").GetString());
            Assert.Equal(
                "ALTER TABLE \"public\".\"below\" SET (autovacuum_vacuum_scale_factor = 0.1091, autovacuum_vacuum_threshold = 1000);",
                items["\"public\".\"below\""].GetProperty("sql").GetString());
            Assert.Contains(OwnCap, items["\"public\".\"below\""].GetProperty("summary").GetString(), StringComparison.Ordinal);
            /* Twice its line would pass the server cap, so the figure stops at the cap. */
            Assert.Contains("Raise the trigger to about 60,050 dead rows instead of 55,050. The server's autovacuum_vacuum_max_threshold stops it there.",
                items["\"public\".\"below\""].GetProperty("summary").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain(OwnCap, items["\"public\".\"capped\""].GetProperty("summary").GetString(), StringComparison.Ordinal);
            /* A line above the server cap comes from a higher cap of the table's own, so the server cap does not stop it. */
            Assert.Contains("Raise the trigger to about 130,100 dead rows instead of 65,050. Cost:",
                items["\"public\".\"above\""].GetProperty("summary").GetString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12362 part B: analyze runs do not count toward the per-table cap of 100. A table with 110 vacuum runs and 40 newer analyze runs reads as
    /// "at least 100" vacuum runs (on a read that ranked all 150 runs it held only 60 vacuum runs and printed that as exact). A table with 60 vacuum
    /// and 40 analyze runs reads exactly 60.
    /// </summary>
    [Fact]
    public async Task AnalyzeRuns_DoNotUseUpTheVacuumRunCap_ThePrintedCountIsAtLeastOnlyPastTheCap()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "OrderLines", deadTuples: 70_000 + i * 1_000, vacuumThreshold: 50_050);
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "Invoices", deadTuples: 70_000 + i * 1_000, vacuumThreshold: 50_050);
            }

            /* The analyze runs are the newest, so a read that ranks every run keeps them and cuts the vacuum runs short. */
            await SeedLogRunsAsync(connection, ct, "OrderLines", isAnalyze: true, fromMinute: 1, toMinute: 40);
            await SeedLogRunsAsync(connection, ct, "OrderLines", isAnalyze: false, fromMinute: 41, toMinute: 150);
            await SeedLogRunsAsync(connection, ct, "Invoices", isAnalyze: true, fromMinute: 1, toMinute: 40);
            await SeedLogRunsAsync(connection, ct, "Invoices", isAnalyze: false, fromMinute: 41, toMinute: 100);

            var section = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");
            var items = section.GetProperty("items").EnumerateArray().ToDictionary(i => i.GetProperty("target").GetString()!);

            var capped = items["\"public\".\"OrderLines\""];
            Assert.Equal(100, capped.GetProperty("numbers").GetProperty("log_vacuum_runs").GetInt32());
            Assert.Contains("holds at least 100 automatic vacuum runs", capped.GetProperty("summary").GetString(), StringComparison.Ordinal);

            var exact = items["\"public\".\"Invoices\""];
            Assert.Equal(60, exact.GetProperty("numbers").GetProperty("log_vacuum_runs").GetInt32());
            var exactSummary = exact.GetProperty("summary").GetString()!;
            Assert.Contains("holds 60 automatic vacuum runs", exactSummary, StringComparison.Ordinal);
            Assert.DoesNotContain("at least", exactSummary, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12485: autovacuum log runs are stored and no table meets the bar for table advice. The page carries the runs, and the basis names the bar
    /// and names neither a log that is not read nor a logging threshold no run reached.
    /// </summary>
    [Fact]
    public async Task NoTableBehind_WithStoredLogRuns_TheBasisBlamesNeitherTheLogNorItsThreshold()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            for (var i = 0; i < 4; i++)
            {
                await SeedAsync(connection, ct, MinutesAgo(40 - i * 10), "OrderLines", deadTuples: 100, vacuumThreshold: 200_050);
            }

            await SeedLogRunsAsync(connection, ct, "OrderLines", isAnalyze: false, fromMinute: 1, toMinute: 20);

            var payload = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement;
            var section = payload.GetProperty("recommendations");
            var basis = section.GetProperty("basis").GetString()!;

            /* The page shows the log is read: the table carries its stored runs. */
            var page = payload.GetProperty("tables").EnumerateArray().Single(t => t.GetProperty("table_name").GetString() == "public.OrderLines");
            Assert.NotEqual(JsonValueKind.Null, page.GetProperty("recent_runs").ValueKind);

            Assert.DoesNotContain(section.GetProperty("items").EnumerateArray(), i => i.GetProperty("scope").GetString() == "table");
            Assert.Contains(PgVacuumRecommendations.NoBehindTablesNote, basis, StringComparison.Ordinal);
            Assert.DoesNotContain(PgVacuumRecommendations.NoLogRunsReason, basis, StringComparison.Ordinal);
            Assert.DoesNotContain("log_autovacuum_min_duration", basis, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>One run of public.<paramref name="table"/> per minute from <paramref name="fromMinute"/> to <paramref name="toMinute"/> before five minutes ago, each removing 5,000 tuples (an analyze run carries none).</summary>
    private static async Task SeedLogRunsAsync(
        NpgsqlConnection connection, CancellationToken ct, string table, bool isAnalyze, int fromMinute, int toMinute) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_log_events
    (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, raw_line_hash,
     database_name, relation_name, is_analyze, duration_ms, tuples_removed, wal_bytes)
SELECT $1::bigint + g, $4::timestamp, $2::int, $3::text, $4::timestamp - g * INTERVAL '1 minute',
       'autovacuum', 'LOG', 'automatic run of table ""appdb.public.' || $5::text || '""', 'pg-vacuum-advice-' || $5::text || '-' || $6::boolean::text || '-' || g,
       'appdb', 'public.' || $5::text, $6::boolean, 4000, CASE WHEN $6::boolean THEN NULL ELSE 5000 END, 2000000
FROM generate_series($7::int, $8::int) AS g",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5)),
            table, isAnalyze, fromMinute, toMinute);

    /// <summary>
    /// #12362: 51 tables behind reports <c>tables_truncated</c> and names 50. The table with autovacuum off is projected from the stored sample,
    /// gets the switch-back advice and no trigger sizing, and ranks first because it is the furthest past its trigger.
    /// </summary>
    [Fact]
    public async Task FiftyOneTablesBehind_ReportTruncation_AndATableWithAutovacuumOff_GetsTheSwitchBackAdvice()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            for (var table = 0; table < 51; table++)
            {
                for (var i = 0; i < 3; i++)
                {
                    await SeedAsync(connection, ct, MinutesAgo(30 - i * 10), $"t{table:D2}",
                        deadTuples: table == 0 ? 900_000 : 300_000 + table, vacuumThreshold: 200_050, autovacuumDisabled: table == 0);
                }
            }

            var section = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");

            Assert.True(section.GetProperty("tables_truncated").GetBoolean());
            Assert.Equal(50, section.GetProperty("count").GetInt32());
            var first = section.GetProperty("items").EnumerateArray().First();
            Assert.Equal("autovacuum_disabled", first.GetProperty("kind").GetString());
            Assert.Equal("ALTER TABLE \"public\".\"t00\" SET (autovacuum_enabled = true);", first.GetProperty("sql").GetString());
            Assert.False(first.GetProperty("numbers").TryGetProperty("scale_factor", out _));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12362: a PostgreSQL target whose config snapshot holds rds.* settings is RDS for PostgreSQL, where ALTER SYSTEM is refused. Saturated workers
    /// give the server advice, which carries the ALTER SYSTEM line before the rds.* setting is stored and the parameter group wording after.
    /// </summary>
    [Fact]
    public async Task AnRdsPostgresTarget_GetsTheParameterGroupWording_AndNoAlterSystem()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* The page returns only when some table has pending maintenance, so the server advice rides on one. */
            await SeedAsync(connection, ct, MinutesAgo(20), "orders", deadTuples: 300_000, vacuumThreshold: 200_050);

            for (var i = 0; i < 12; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_workers
    (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase, workers_running, max_workers, autovacuum_on, readable)
VALUES ($1, $2, $3, $4, 4242, 'appdb', 16400, 'public.orders', false, 'scanning heap', 3, 3, true, true)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(MinutesAgo(50 - i * 4)), ServerId, ServerName);
            }

            var snapshot = DarlingMcpTestData.Naive(MinutesAgo(5));
            await SeedConfigAsync(connection, ct, snapshot, "autovacuum_max_workers", "3");
            await SeedConfigAsync(connection, ct, snapshot, "autovacuum_vacuum_cost_limit", "-1");
            await SeedConfigAsync(connection, ct, snapshot, "vacuum_cost_limit", "200");

            var self = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");
            var selfManaged = self.GetProperty("items").EnumerateArray().Where(i => i.GetProperty("scope").GetString() == "server").ToList();
            Assert.Equal(2, selfManaged.Count);
            Assert.All(selfManaged, i => Assert.Contains("ALTER SYSTEM", i.GetProperty("sql").GetString(), StringComparison.Ordinal));

            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'cloudsql-postgres' WHERE server_id = $1", ServerId);
            var google = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");
            var googleItems = google.GetProperty("items").EnumerateArray().Where(i => i.GetProperty("scope").GetString() == "server").ToList();
            Assert.Equal(2, googleItems.Count);
            Assert.All(googleItems, i => Assert.Equal(JsonValueKind.Null, i.GetProperty("sql").ValueKind));
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", ServerId);

            await SeedConfigAsync(connection, ct, snapshot, "rds.extensions", "pg_stat_statements");

            var rds = JsonDocument.Parse(
                await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4)).RootElement.GetProperty("recommendations");
            var managed = rds.GetProperty("items").EnumerateArray().Where(i => i.GetProperty("scope").GetString() == "server").ToList();
            Assert.Equal(2, managed.Count);
            Assert.All(managed, i =>
            {
                Assert.Equal(JsonValueKind.Null, i.GetProperty("sql").ValueKind);
                Assert.Contains("parameter group", i.GetProperty("summary").GetString(), StringComparison.Ordinal);
            });

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* #13420: -1 follows vacuum_cost_limit, so that value decides. #13482: twelve busy samples with an idle one between each are no run. */
    [Theory]
    [InlineData(false, "200", true, true)]
    [InlineData(false, "5000", false, false)]
    [InlineData(false, null, true, false)]
    [InlineData(true, "200", false, false)]
    public async Task ServerAdvice_NeedsAnUnbrokenBusyRun_AndACostLimitInForceBelowTheTarget(
        bool idleBetween, string? vacuumCostLimit, bool costItem, bool costCommand)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await SeedAsync(connection, ct, MinutesAgo(20), "orders", deadTuples: 300_000, vacuumThreshold: 200_050);

            for (var i = 0; i < 24; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_workers
    (collection_id, collection_time, server_id, server_name, pid, datname, relid, relation, is_analyze, phase, workers_running, max_workers, autovacuum_on, readable)
VALUES ($1, $2, $3, $4, 4242, 'appdb', 16400, 'public.orders', false, 'scanning heap', $5, 3, true, true)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(MinutesAgo(60 - i)), ServerId, ServerName, idleBetween && i % 2 == 1 ? 1 : 3);
            }

            var snapshot = DarlingMcpTestData.Naive(MinutesAgo(5));
            await SeedConfigAsync(connection, ct, snapshot, "autovacuum_max_workers", "3");
            await SeedConfigAsync(connection, ct, snapshot, "autovacuum_vacuum_cost_limit", "-1");
            if (vacuumCostLimit is not null)
                await SeedConfigAsync(connection, ct, snapshot, "vacuum_cost_limit", vacuumCostLimit);

            var items = JsonDocument.Parse(await DarlingMcpPgAutovacuumTools.GetPgAutovacuumHealth(dataSource, ServerName, 4))
                .RootElement.GetProperty("recommendations").GetProperty("items").EnumerateArray().ToList();

            Assert.Equal(!idleBetween, items.Any(i => i.GetProperty("kind").GetString() == "workers"));
            var cost = items.Where(i => i.GetProperty("kind").GetString() == "cost_limit").ToList();
            Assert.Equal(costItem ? 1 : 0, cost.Count);
            Assert.All(cost, i => Assert.Equal(costCommand, i.GetProperty("sql").ValueKind == JsonValueKind.String));
            if (costCommand)
                Assert.Contains(vacuumCostLimit!, cost[0].GetProperty("summary").GetString(), StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task SeedConfigAsync(NpgsqlConnection connection, CancellationToken ct, DateTime collectionTime, string name, string setting) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
     source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Autovacuum', 'sighup', 'integer', 'default', $6, $6, NULL, 0, false, NULL)",
            CollectionIdGenerator.Next(), collectionTime, ServerId, ServerName, name, setting);

    private static DateTime MinutesAgo(int minutes) =>
        DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-minutes));

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string tableName, long deadTuples, long vacuumThreshold,
        bool autovacuumDisabled = false) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, vacuum_threshold, mods_since_analyze, analyze_threshold,
     inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled, total_bytes, autovacuum_count)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc),
            ServerId, ServerName, "appdb", "public", tableName,
            1_000_000L, deadTuples, vacuumThreshold, 0L, 500L,
            0L, 200_000L, autovacuumDisabled, 1_000_000L, 1L);

    /// <summary>
    /// #12430: a due table autovacuum vacuumed after the list was captured gets no freeze item, one vacuumed before it does, and a database whose age is
    /// past the due point while the list holds no relation of it gets the one-sentence note.
    /// </summary>
    [Fact]
    public async Task AFreezeItem_IsSkippedForATableVacuumedAfterTheSample_AndADatabaseOutsideTheListIsNamed()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live vacuum recommendations test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            foreach (var database in new[] { "appdb", "otherdb" })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_wraparound_stats
    (collection_id, collection_time, server_id, server_name, database_name, frozen_xid_age, min_multixid_age, autovacuum_freeze_max_age, autovacuum_multixact_freeze_max_age,
     pct_toward_emergency_vacuum, pct_toward_wraparound, pct_toward_multixact_emergency, pct_toward_multixact_wraparound, xids_remaining, multixids_remaining, allows_connections)
VALUES ($1, $2, $3, $4, $5, 230000000, 1000, 200000000, 400000000, 0, 0, 0, 0, 2000000000, 2147482648, TRUE)",
                    CollectionIdGenerator.Next(), MinutesAgo(5), ServerId, ServerName, database);
            }

            /* The list was captured 30 minutes ago: two tables past the 200,000,000 due point, in the one database it holds. */
            foreach (var (relation, age) in new[] { ("events", 230_000_000L), ("logs", 215_000_000L) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_wraparound_tables
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, relation_name, relkind, owner_schema, owner_table, xid_age, multixid_age, relpages, is_temp)
VALUES ($1, $2, $3, $4, 'appdb', 'public', $5, 'r', NULL, NULL, $6, 10, 10, false)",
                    CollectionIdGenerator.Next(), MinutesAgo(30), ServerId, ServerName, relation, age);
            }

            /* Autovacuum finished events 10 minutes ago (after the capture) and logs 45 minutes ago (before it). */
            foreach (var (relation, ago) in new[] { ("public.events", 10), ("public.logs", 45) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_log_events
    (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, raw_line_hash,
     database_name, relation_name, is_analyze, duration_ms, tuples_removed, wal_bytes)
VALUES ($1, $2, $3, $4, $5, 'autovacuum', 'LOG', 'automatic vacuum', $6, 'appdb', $7, false, 4000, 5000, 2000000)",
                    CollectionIdGenerator.Next(), MinutesAgo(5), ServerId, ServerName, MinutesAgo(ago), "pg-freeze-skip-" + relation, relation);
            }

            var now = DateTime.UtcNow;
            var section = await DarlingPgVacuumAdvice.ReadAsync(
                dataSource, ServerId, now.AddHours(-4), now, c => DarlingPgVacuumAdvice.ReadEngineAsync(dataSource, ServerId, c), null, ct);

            var item = Assert.Single(section.Result.Items, i => i.Kind == "freeze_now");
            Assert.Equal("\"public\".\"logs\"", item.Target);
            Assert.NotNull(section.Result.FreezeListNote);
            Assert.Contains("otherdb", section.Result.FreezeListNote, StringComparison.Ordinal);
            Assert.DoesNotContain("appdb", section.Result.FreezeListNote, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_autovacuum_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_autovacuum_workers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_log_events WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_wraparound_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_wraparound_tables WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_server_config WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
