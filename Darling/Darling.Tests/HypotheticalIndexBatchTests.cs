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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12277 part B: <c>test_hypothetical_indexes</c>, the batch form of the hypothetical index check. The request side (the candidate text is
/// parsed strictly, the count is bounded) needs no server.
/// </summary>
public sealed class HypotheticalIndexBatchRequestTests
{
    [Theory]
    [InlineData("CREATE INDEX CONCURRENTLY ON \"app\".\"orders\" (\"amount\", \"Note\")", "CREATE INDEX ON \"app\".\"orders\" (\"amount\", \"Note\")")]
    [InlineData("CREATE INDEX ON app.orders (amount);", "CREATE INDEX ON \"app\".\"orders\" (\"amount\")")]
    [InlineData("create index concurrently on App.Orders (Amount)", "CREATE INDEX ON \"app\".\"orders\" (\"amount\")")]
    [InlineData("CREATE INDEX ON \"a\"\"b\".\"t\" (\"c\"\"d\")", "CREATE INDEX ON \"a\"\"b\".\"t\" (\"c\"\"d\")")]
    public void ACandidateText_IsComposedAgainFromItsQuotedNames(string text, string expected)
    {
        Assert.True(HypotheticalIndexBatchRequest.TryComposeStatement(text, out var statement, out _, out _, out var reason), reason);
        Assert.Equal(expected, statement);
    }

    [Theory]
    [InlineData("")]
    [InlineData("DROP TABLE app.orders")]
    [InlineData("CREATE INDEX ON app.orders USING gin (note)")]
    [InlineData("CREATE INDEX named ON app.orders (amount)")]
    [InlineData("CREATE INDEX ON app.orders (lower(note))")]
    [InlineData("CREATE INDEX ON app.orders (amount) WHERE amount > 1")]
    [InlineData("CREATE INDEX ON app.orders (amount DESC)")]
    [InlineData("CREATE INDEX ON app.orders (amount); DROP TABLE app.orders")]
    [InlineData("CREATE INDEX ON orders (amount)")]
    [InlineData("CREATE INDEX ON app.orders (a, b, c, d, e, f, g, h, i)")]
    public void AnythingButAPlainColumnList_IsRefusedForThatCandidate(string text)
    {
        Assert.False(HypotheticalIndexBatchRequest.TryComposeStatement(text, out var statement, out _, out _, out var reason));
        Assert.Equal(string.Empty, statement);
        Assert.False(string.IsNullOrWhiteSpace(reason));
    }

    private static HypotheticalIndexBatchRequest Request(int count) => new(
        "app",
        Enumerable.Range(0, count)
            .Select(i => new HypotheticalIndexBatchCandidate($"CREATE INDEX ON app.t (c{i})", ["1"]))
            .ToList());

    [Fact]
    public void TenCandidatesAreAccepted_AndMoreThanTenAreRefusedWithTheBound()
    {
        Assert.Null(Request(HypotheticalIndexBatchRequest.MaxCandidates).Refusal);
        Assert.Equal(5, HypotheticalIndexBatchRequest.DefaultCandidates);

        var refusal = Request(HypotheticalIndexBatchRequest.MaxCandidates + 1).Refusal;
        Assert.NotNull(refusal);
        Assert.Contains("at most 10 candidates", refusal, StringComparison.Ordinal);
        Assert.NotNull(Request(0).Refusal);
    }

    [Fact]
    public void ACandidateWithNoQueryIds_RefusesTheRequest_AndTheArgumentsParse()
    {
        Assert.True(HypotheticalIndexBatchRequest.TryParse(
            """{"databaseName":"app","candidates":[{"createStatement":"CREATE INDEX ON app.t (a)","queryIds":["7"]}]}""", out var parsed));
        Assert.Null(parsed.Refusal);
        Assert.Equal("7", parsed.Candidates![0].QueryIds![0]);

        Assert.True(HypotheticalIndexBatchRequest.TryParse(
            """{"candidates":[{"createStatement":"CREATE INDEX ON app.t (a)","queryIds":[]}]}""", out var empty));
        Assert.NotNull(empty.Refusal);
        Assert.False(HypotheticalIndexBatchRequest.TryParse("not json", out _));
    }

    [Fact]
    public async Task WithNoLoginSetUp_TheBatchIsRefusedBeforeAnythingIsSentToAServer()
    {
        var config = new MonitoredServer { Name = "pg-12277-nologin", Host = "unroutable.invalid", Engine = "postgresql" };
        var runtime = new ServerRuntime
        {
            Config = config,
            ConnectionString = "Host=unroutable.invalid;Port=1;Database=postgres;Username=monitor;Password=unused;Timeout=1",
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
            StorageName = config.StorageName,
            ServerId = config.ServerId,
        };
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
            new ReadLatencyAccumulator());

        var outcome = await worker.RunHypotheticalIndexBatchCheckAsync(
            config, runtime, "pg-12277-nologin", "app", [], [], null, TestContext.Current.CancellationToken);

        Assert.False(outcome.Success);
        Assert.Equal("hypothetical-index login not set up", outcome.ResultStatus);
    }

    [Fact]
    public async Task MoreThanTenCandidates_AreRefusedByTheWorker_BeforeAStatementIsLookedUp()
    {
        var config = new MonitoredServer { Name = "pg-12277-many", Host = "unroutable.invalid", Engine = "postgresql" };
        var state = new DarlingWorker.ServerLoopState
        {
            Config = config,
            Runtime = new ServerRuntime
            {
                Config = config,
                ConnectionString = "Host=unroutable.invalid;Port=1;Database=postgres;Username=monitor;Password=unused;Timeout=1",
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql },
                StorageName = config.StorageName,
                ServerId = config.ServerId,
            },
        };
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
            new ReadLatencyAccumulator());

        var outcome = await worker.RunTestHypotheticalIndexesAsync(
            [state], config.ServerId, Request(HypotheticalIndexBatchRequest.MaxCandidates + 1), TestContext.Current.CancellationToken);

        Assert.False(outcome.Success);
        Assert.Equal("invalid candidates", outcome.ResultStatus);
        Assert.Contains("at most 10 candidates", outcome.ResultJson, StringComparison.Ordinal);
    }
}

/// <summary>
/// #12277 part B, against a real cluster. hypopg is not in the test runtime, so a stand-in answers its two calls from
/// <c>pg_catalog</c>, where the experiment looks when no hypopg extension is installed: for a candidate on <c>amount</c> it switches index scans on
/// for the transaction (the check login's role has them off, so the plan before is a sequential scan) and names the real index; for any other
/// candidate it names an index that no plan contains. The planner, the EXPLAIN SQL, the savepoints, the read-only transaction and the costs are the
/// real ones, and the check signs in as its own SCRAM login over TLS like the single check.
/// </summary>
[Collection("darling-owned-secrets")]
public sealed class HypotheticalIndexBatchLiveTests : IClassFixture<ScramTlsCluster>, IDisposable
{
    private readonly ScramTlsCluster cluster;
    private readonly DarlingOwnedSet _ownedBefore = DarlingOwnedSecrets.Current;

    public HypotheticalIndexBatchLiveTests(ScramTlsCluster cluster)
    {
        this.cluster = cluster;
        DarlingOwnedSecrets.Set(new DarlingOwnedSet(Array.Empty<string>(), Array.Empty<string>()));
    }

    public void Dispose() => DarlingOwnedSecrets.Set(_ownedBefore);

    private const string Database = "pm12277_app";
    private const string PasswordVariable = "PM12277_CHECK_PASSWORD";
    private readonly string _tag = Guid.NewGuid().ToString("N")[..10];
    private string Check => "pm12277_check_" + _tag;

    private static async Task ExecAsync(string connectionString, string sql, System.Threading.CancellationToken ct)
    {
        await using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheBatch_ReportsASavingForAUsedIndex_NotUsedForAnIgnoredOne_AndEachStatementThatCannotBePlanned()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);

        var ct = TestContext.Current.CancellationToken;
        var admin = cluster.SuperuserConnectionString;
        var checkPassword = "Aa1" + Guid.NewGuid().ToString("N");
        var app = new NpgsqlConnectionStringBuilder(admin) { Database = Database }.ConnectionString;

        try
        {
            await using (var probe = PostgresTlsChainPolicy.CreateConnection(admin))
            {
                await probe.OpenAsync(ct);
                await using var version = new NpgsqlCommand("SELECT pg_catalog.current_setting('server_version_num')::int / 10000", probe);
                var major = Convert.ToInt32(await version.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
                Assert.SkipWhen(major < HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan, "EXPLAIN (GENERIC_PLAN) needs PostgreSQL 16.");
            }

            await ExecAsync(admin, $"CREATE ROLE \"{Check}\" LOGIN PASSWORD '{checkPassword}'", ct);
            await ExecAsync(admin, $"CREATE DATABASE {Database}", ct);
            /* The role's own settings keep index scans off, so the plan before is a sequential scan whatever the planner would pick. */
            await ExecAsync(admin, $"""
                ALTER ROLE "{Check}" SET enable_indexscan = off;
                ALTER ROLE "{Check}" SET enable_bitmapscan = off;
                ALTER ROLE "{Check}" SET enable_indexonlyscan = off;
                """, ct);
            await ExecAsync(app, $"""
                CREATE SCHEMA app;
                CREATE TABLE app.orders (id integer PRIMARY KEY, amount integer NOT NULL, note text);
                INSERT INTO app.orders SELECT g, g, 'n' || g FROM pg_catalog.generate_series(1, 20000) AS g;
                CREATE INDEX orders_amount_idx ON app.orders (amount);
                ANALYZE app.orders;
                GRANT USAGE ON SCHEMA app TO "{Check}";
                GRANT SELECT ON app.orders TO "{Check}";
                REVOKE CONNECT ON DATABASE {Database} FROM PUBLIC;
                GRANT CONNECT ON DATABASE {Database} TO "{Check}";
                SET allow_system_table_mods = on;
                CREATE FUNCTION pg_catalog.hypopg_create_index(text, OUT indexrelid oid, OUT indexname text) RETURNS SETOF record LANGUAGE plpgsql AS $$
                BEGIN
                  indexrelid := 0;
                  IF $1 LIKE '%"amount"%' THEN
                    PERFORM pg_catalog.set_config('enable_indexscan', 'on', true);
                    PERFORM pg_catalog.set_config('enable_bitmapscan', 'on', true);
                    indexname := 'orders_amount_idx';
                  ELSE
                    indexname := 'hypo_ignored_idx';
                  END IF;
                  RETURN NEXT;
                END $$;
                CREATE FUNCTION pg_catalog.hypopg_reset() RETURNS void LANGUAGE plpgsql AS $$
                BEGIN
                  PERFORM pg_catalog.set_config('enable_indexscan', 'off', true);
                  PERFORM pg_catalog.set_config('enable_bitmapscan', 'off', true);
                END $$;
                """, ct);

            Environment.SetEnvironmentVariable(PasswordVariable, checkPassword);
            var config = new MonitoredServer
            {
                Name = "pg-12277",
                Host = "127.0.0.1",
                Auth = "sql",
                Username = "monitoring",
                Engine = "postgresql",
                HypotheticalIndexUsername = Check,
                HypotheticalIndexEncryptedPassword = "env:" + PasswordVariable,
            };
            var monitoring = new NpgsqlConnectionStringBuilder(cluster.SuperuserConnectionString) { Database = Database, Pooling = false }.ConnectionString;
            var major2 = (int)Convert.ToInt64(await ScalarAsync(admin, ct), System.Globalization.CultureInfo.InvariantCulture);
            var runtime = new ServerRuntime
            {
                Config = config,
                ConnectionString = monitoring,
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major2 },
                StorageName = config.StorageName,
                ServerId = config.ServerId,
            };
            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
                new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
                new ReadLatencyAccumulator());

            const string Lookup = "SELECT id FROM app.orders WHERE amount = $1";
            HypotheticalIndexBatch.StatementInput Stmt(string id, string? text) => new(id, text);
            var candidates = new List<HypotheticalIndexBatch.CandidateInput>
            {
                /* Used: the plan before is a sequential scan, the plan with the index is an index scan. The second statement has parameters whose types cannot be resolved, so it cannot be planned. */
                new("CREATE INDEX CONCURRENTLY ON \"app\".\"orders\" (\"amount\")", "CREATE INDEX ON \"app\".\"orders\" (\"amount\")", null,
                    [Stmt("11", Lookup), Stmt("12", "SELECT id FROM app.orders WHERE amount = $1 AND $2 + $3 > 0")]),
                /* Ignored: the planner is given an index no plan contains. */
                new("CREATE INDEX CONCURRENTLY ON \"app\".\"orders\" (\"note\")", "CREATE INDEX ON \"app\".\"orders\" (\"note\")", null,
                    [Stmt("11", Lookup)]),
                /* Not a plain column list: refused for this candidate, the others are still checked. */
                new("CREATE INDEX ON app.orders USING gin (note)", null, "only a plain column list is tested", [Stmt("11", Lookup)]),
                /* Nothing to plan: a write, and a queryid with no stored text. */
                new("CREATE INDEX CONCURRENTLY ON \"app\".\"orders\" (\"amount\")", "CREATE INDEX ON \"app\".\"orders\" (\"amount\")", null,
                    [Stmt("13", "UPDATE app.orders SET note = $1"), Stmt("14", null)]),
            };

            var outcome = await worker.RunHypotheticalIndexBatchCheckAsync(
                config, runtime, "pg-12277", Database, candidates, [null, null, null, null], null, ct);

            Assert.True(outcome.Success, outcome.ResultJson);
            using var json = JsonDocument.Parse(outcome.ResultJson!);
            var results = json.RootElement.GetProperty("candidates").EnumerateArray().ToList();
            Assert.Equal(4, results.Count);

            var used = results[0];
            Assert.Equal("checked", used.GetProperty("status").GetString());
            Assert.Equal("orders_amount_idx", used.GetProperty("hypothetical_index_name").GetString());
            var before = used.GetProperty("cost_before").GetDouble();
            var after = used.GetProperty("cost_after").GetDouble();
            Assert.True(after < before, $"cost went {before} -> {after}");
            Assert.True(used.GetProperty("saving_pct").GetDouble() > 0);
            var usedLines = used.GetProperty("statements").EnumerateArray().ToList();
            Assert.Equal("planned", usedLines[0].GetProperty("status").GetString());
            Assert.True(usedLines[0].GetProperty("uses_index").GetBoolean());
            Assert.Equal("unplannable", usedLines[1].GetProperty("status").GetString());
            Assert.Contains("42725", usedLines[1].GetProperty("reason").GetString(), StringComparison.Ordinal);

            var ignored = results[1];
            Assert.Equal("not_used", ignored.GetProperty("status").GetString());
            Assert.Equal(0, ignored.GetProperty("saving_pct").GetDouble());
            Assert.Equal(ignored.GetProperty("cost_before").GetDouble(), ignored.GetProperty("cost_after").GetDouble());
            /* The plan before is read once per statement and shared by every candidate that serves it. */
            Assert.Equal(usedLines[0].GetProperty("cost_before").GetDouble(), ignored.GetProperty("cost_before").GetDouble());

            Assert.Equal("refused", results[2].GetProperty("status").GetString());
            Assert.Contains("plain column list", results[2].GetProperty("reason").GetString(), StringComparison.Ordinal);

            var nothing = results[3];
            Assert.Equal("unplannable", nothing.GetProperty("status").GetString());
            var nothingLines = nothing.GetProperty("statements").EnumerateArray().ToList();
            Assert.Contains("SELECT", nothingLines[0].GetProperty("reason").GetString(), StringComparison.Ordinal);
            Assert.Contains("no statement text", nothingLines[1].GetProperty("reason").GetString(), StringComparison.Ordinal);
        }
        finally
        {
            Environment.SetEnvironmentVariable(PasswordVariable, null);
            NpgsqlConnection.ClearAllPools();
            PostgresTargetProvider.ClearPools();
            /* No TimescaleDB job worker is left running in the database when the drop goes ahead (#5480). */
            await ScratchPostgres.QuiesceTimescaleJobsAsync(admin, Database);
            foreach (var sql in new[]
            {
                $"SELECT pg_catalog.pg_terminate_backend(pid) FROM pg_catalog.pg_stat_activity WHERE datname = '{Database}'",
                $"DROP DATABASE IF EXISTS {Database}",
                $"DROP ROLE IF EXISTS \"{Check}\"",
            })
            {
                try
                {
                    await ExecAsync(admin, sql, System.Threading.CancellationToken.None);
                }
                catch (PostgresException)
                {
                    /* Best effort: the cluster is deleted when the class ends. */
                }
            }
        }
    }

    /// <summary>
    /// The server's configuration names the search_path and no role or database does. The statement names its table without a schema, so it is
    /// planned only under the server's path. A login that may hold one connection cannot read that path, and the answer says so.
    /// </summary>
    [Fact]
    public async Task TheServersOwnSearchPath_IsUsedForPlanning_AndALoginWithOneConnectionIsToldItCouldNotBeRead()
    {
        Assert.SkipWhen(cluster.SkipReason is not null, cluster.SkipReason ?? string.Empty);

        var ct = TestContext.Current.CancellationToken;
        var admin = cluster.SuperuserConnectionString;
        var major = Convert.ToInt32(await ScalarAsync(admin, ct), System.Globalization.CultureInfo.InvariantCulture);
        Assert.SkipWhen(major < HypotheticalIndexExperiment.MinimumPostgresMajorForGenericPlan, "EXPLAIN (GENERIC_PLAN) needs PostgreSQL 16.");

        const string database = "pm14315_app";
        var check = "pm14315_check_" + _tag;
        var checkPassword = "Aa1" + Guid.NewGuid().ToString("N");
        var app = new NpgsqlConnectionStringBuilder(admin) { Database = database }.ConnectionString;

        try
        {
            await ExecAsync(admin, $"CREATE ROLE \"{check}\" LOGIN PASSWORD '{checkPassword}'", ct);
            await ExecAsync(admin, $"CREATE DATABASE {database}", ct);
            await ExecAsync(app, $"""
                CREATE SCHEMA sales;
                CREATE TABLE sales.orders (id integer PRIMARY KEY, amount integer NOT NULL);
                GRANT USAGE ON SCHEMA sales TO "{check}";
                GRANT SELECT ON sales.orders TO "{check}";
                SET allow_system_table_mods = on;
                CREATE FUNCTION pg_catalog.hypopg_create_index(text, OUT indexrelid oid, OUT indexname text) RETURNS SETOF record LANGUAGE sql AS
                $$ SELECT 0::oid, 'hypo_ignored_idx'::text $$;
                CREATE FUNCTION pg_catalog.hypopg_reset() RETURNS void LANGUAGE sql AS $$ SELECT $$;
                """, ct);
            /* The superuser connection pins search_path, so the wait reads the server's value without the pin. */
            var unpinned = new NpgsqlConnectionStringBuilder(app) { Options = null }.ConnectionString;
            await ExecAsync(admin, "ALTER SYSTEM SET search_path = 'sales'", ct);
            await ExecAsync(admin, "SELECT pg_catalog.pg_reload_conf()", ct);
            TestWait.WaitUntil(() => ServerPathIsSales(unpinned), TimeSpan.FromSeconds(30), conditionName: "the server's search_path did not reload");

            Environment.SetEnvironmentVariable(PasswordVariable, checkPassword);
            var config = new MonitoredServer
            {
                Name = "pg-14315",
                Host = "127.0.0.1",
                Auth = "sql",
                Username = "monitoring",
                Engine = "postgresql",
                HypotheticalIndexUsername = check,
                HypotheticalIndexEncryptedPassword = "env:" + PasswordVariable,
            };
            var runtime = new ServerRuntime
            {
                Config = config,
                ConnectionString = new NpgsqlConnectionStringBuilder(admin)
                {
                    Database = database,
                    Pooling = false,
                    Options = MonitoredServerConnection.PinnedSearchPathOption,
                }.ConnectionString,
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
                StorageName = config.StorageName,
                ServerId = config.ServerId,
            };
            var worker = new DarlingWorker(
                NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
                new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
                new ReadLatencyAccumulator());
            var candidates = new List<HypotheticalIndexBatch.CandidateInput>
            {
                new("CREATE INDEX ON sales.orders (amount)", "CREATE INDEX ON \"sales\".\"orders\" (\"amount\")", null,
                    [new HypotheticalIndexBatch.StatementInput("11", "SELECT id FROM orders WHERE amount = $1")]),
            };

            async Task<JsonElement> CheckAsync()
            {
                var outcome = await worker.RunHypotheticalIndexBatchCheckAsync(config, runtime, "pg-14315", database, candidates, [null], null, ct);
                Assert.True(outcome.Success, outcome.ResultJson);
                using var json = JsonDocument.Parse(outcome.ResultJson!);
                return json.RootElement.GetProperty("candidates")[0].Clone();
            }

            var planned = await CheckAsync();
            Assert.Equal("not_used", planned.GetProperty("status").GetString());
            Assert.DoesNotContain("search_path", planned.GetProperty("reason").GetString() ?? string.Empty, StringComparison.Ordinal);

            await ExecAsync(admin, $"ALTER ROLE \"{check}\" CONNECTION LIMIT 1", ct);
            var limited = await CheckAsync();
            Assert.Equal("unplannable", limited.GetProperty("status").GetString());
            Assert.Contains("search_path", limited.GetProperty("reason").GetString(), StringComparison.Ordinal);
        }
        finally
        {
            Environment.SetEnvironmentVariable(PasswordVariable, null);
            NpgsqlConnection.ClearAllPools();
            PostgresTargetProvider.ClearPools();
            await ExecAsync(admin, "ALTER SYSTEM RESET search_path", System.Threading.CancellationToken.None);
            await ExecAsync(admin, "SELECT pg_catalog.pg_reload_conf()", System.Threading.CancellationToken.None);
            await ScratchPostgres.QuiesceTimescaleJobsAsync(admin, database);
            await ExecAsync(admin, $"DROP DATABASE IF EXISTS {database} WITH (FORCE)", System.Threading.CancellationToken.None);
            await ExecAsync(admin, $"DROP ROLE IF EXISTS \"{check}\"", System.Threading.CancellationToken.None);
        }
    }

    private static bool ServerPathIsSales(string connectionString)
    {
        using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        connection.Open();
        using var command = new NpgsqlCommand("SELECT pg_catalog.current_setting('search_path')", connection);
        return command.ExecuteScalar() is "sales";
    }

    private static async Task<object?> ScalarAsync(string connectionString, System.Threading.CancellationToken ct)
    {
        await using var connection = PostgresTlsChainPolicy.CreateConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand("SELECT pg_catalog.current_setting('server_version_num')::int / 10000", connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
