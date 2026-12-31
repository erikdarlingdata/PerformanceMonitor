/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// Every web GET route answers on a real migrated store (#14151). The routes come from the endpoint table, so a new route is
/// covered without an edit here. The login holds the managed <c>web</c> role's grants, with the admin arm beside it, as on a managed
/// install, so a missing grant fails too. Most tables are empty: a statement that runs only when an earlier one found rows needs those rows in the seed.
/// </summary>
public sealed class EveryWebGetRouteLiveTests
{
    private const int SqlServerId = 7_590_401;
    private const int PostgresServerId = 7_590_402;
    private const string SqlServerName = "LcEveryRouteSql";
    private const string PostgresServerName = "LcEveryRoutePg";
    private const string RolePassword = "every-route-live-pw";
    private const string ReadPrefix = "/api/read/";
    private const long SweepId = 900_001;
    private const int FewestRoutes = 200;

    /* This host has no store owner login, and the token list answers 404 without one. */
    private const string TokensRoute = "/api/mcp-tokens";
    private static readonly TimeSpan s_callLimit = TimeSpan.FromSeconds(30);
    private static readonly Regex s_errorStatus = new("\"status\"\\s*:\\s*\"error\"", RegexOptions.CultureInvariant);
    private static readonly Regex s_routePart = new("\\{[^}]+\\}", RegexOptions.CultureInvariant);

    /* A read that answers "parameter X is missing" is called again with X from here, so its statement runs too. */
    private static readonly Dictionary<string, string> s_parameterValues = new(StringComparer.Ordinal)
    {
        ["area"] = "tempdb",
        ["alert_time"] = "2026-01-02T03:04:05",
        ["blocked_spid"] = "61",
        ["blocking_spid"] = "62",
        ["captured_at"] = "2026-01-02T03:04:05",
        ["collection_time"] = "2026-01-02T03:04:05",
        ["counter_name"] = "Batch Requests/sec",
        ["database_name"] = "Sales",
        ["deadlock_time"] = "2026-01-02T03:04:05",
        ["end_utc"] = HoursAgo(1) + "Z",
        ["event_time"] = "2026-01-02T03:04:05",
        ["metric_name"] = "Blocking",
        ["plan_hash_a"] = "a1b2c3d4",
        ["plan_hash_b"] = "d4c3b2a1",
        ["plan_id"] = "3",
        ["query_hash"] = "0x0102030405060708",
        ["query_id"] = "9",
        ["queryid"] = "9",
        ["server_id"] = SqlServerId.ToString(CultureInfo.InvariantCulture),
        ["session_id"] = "61",
        ["sql_handle"] = "0x0200",
        ["start_utc"] = HoursAgo(2) + "Z",
        ["table"] = "collect.store_metrics",
        ["wait_type"] = "CXPACKET",
        ["window_end"] = HoursAgo(1),
        ["window_start"] = HoursAgo(2),
    };

    /* The reads whose one parameter picks the statement: each value is a call of its own. */
    private static readonly Dictionary<string, (string Parameter, string[] Values)> s_statementChoices = new(StringComparer.Ordinal)
    {
        ["get_finops"] = ("view", ["utilization", "index_analysis", "high_impact", "database_resources", "application_connections",
            "optimization", "storage_growth", "database_sizes"]),
        ["get_finops_inventory"] = ("view", ["server_inventory"]),
        ["get_pg_connections"] = ("group_by", [.. DarlingPgConnectionStatsReader.GroupByWords]),
        ["get_query_repro_script"] = ("kind", ["query_hash", "query_store", "active_snapshot"]),
        ["get_server_trend"] = ("metric", ["total_waits", "cpu_scheduler", "memory_clerks", "plan_cache", "latch", "spinlock", "session_stats",
            "collector_duration", "tempdb_file_io", "tempdb_size", "file_io_throughput"]),
        ["get_query_store_top"] = ("with_window_end", ["false", "true"]),
        ["get_top_procedures_by_cpu"] = ("with_window_end", ["false", "true"]),
        ["get_top_queries_by_cpu"] = ("with_window_end", ["false", "true"]),
    };

    private sealed record Seed(Guid RequestId, Guid ProposalId, string ViewId, string RuleId, string TagRuleId, string TagId,
        string SnapshotCommandId, string QueriesCommandId, string AnalyzeCommandId);

    private sealed record Answer(string Address, int? Status, string Text, string? Error);

    private sealed class WebUnderTest(NpgsqlDataSource login, WebApplication app, TestServer server) : IAsyncDisposable
    {
        public WebApplication App => app;

        public TestServer Server => server;

        public static async Task<WebUnderTest> StartAsync(string connectionString, CapturingTestLogger log, WebAdminArm? adminArm, CancellationToken ct)
        {
            var login = NpgsqlDataSource.Create(connectionString);
            var builder = WebApplication.CreateBuilder(new WebApplicationOptions
            {
                ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
                WebRootPath = "wwwroot",
            });
            builder.WebHost.UseTestServer();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton(login);
            var app = builder.Build();
            app.Use(async (http, next) =>
            {
                http.Items[DarlingWebSeat.HttpContextItemKey] = new DarlingWebSeat(null, true);
                await next(http);
            });
            DarlingWebEndpoints.MapAll(app, login, new CollectorRuntimeState(), log, adminArm: adminArm);
            await app.StartAsync(ct);
            return new WebUnderTest(login, app, app.GetTestServer());
        }

        public async ValueTask DisposeAsync()
        {
            server.Dispose();
            await app.DisposeAsync();
            await login.DisposeAsync();
        }
    }

    [Fact]
    public async Task EveryWebGetRoute_AnswersWithoutAServerError_OnAMigratedStore()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live test of every web GET route.");

        var ct = TestContext.Current.CancellationToken;
        var roleName = "every_route_" + Guid.NewGuid().ToString("N")[..8];
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var owner = await MigratedAsync(scratch, ct);
        var seed = await SeedAsync(owner, ct);

        var bodySucceeded = false;
        try
        {
            await ExecAsync(owner, $"CREATE ROLE {roleName} LOGIN NOSUPERUSER PASSWORD '{RolePassword}'", ct);
            foreach (var statement in ViewerGrantReplay.StatementsFor(roleName, scratch.DatabaseName, "web"))
            {
                await ExecAsync(owner, statement, ct);
            }

            var asWeb = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = roleName,
                Password = RolePassword,
                SearchPath = DarlingStoreConnection.StoreSearchPath,
            }.ConnectionString;
            using var oneConnection = new OneConnectionWatch(timeoutSeconds: 4);
            using var adminArm = await AdminArmLive.BuildAsync(owner, scratch, roleName, AdminArmShape.Admin, ct);
            var log = new CapturingTestLogger();
            List<string> routes = [];
            var answers = new List<Answer>();
            var askedForASecond = new List<string>();
            /* Some statements run only when no collector run is logged, others only when one is, so every address is called in both states.
               Each state has its own data source: collection health is held for a minute per data source. */
            foreach (var runsLogged in new[] { false, true })
            {
                if (runsLogged)
                {
                    await SeedCollectorRunsAsync(owner, SqlServerId, SqlServerName, CollectorTargetEngine.SqlServer, ct);
                    await SeedCollectorRunsAsync(owner, PostgresServerId, PostgresServerName, CollectorTargetEngine.PostgreSql, ct);
                }

                await using var web = await WebUnderTest.StartAsync(oneConnection.PoolOfOne(asWeb), log, adminArm, ct);
                routes = ((IEndpointRouteBuilder)web.App).DataSources
                    .SelectMany(source => source.Endpoints)
                    .OfType<RouteEndpoint>()
                    .Where(endpoint => endpoint.Metadata.GetMetadata<HttpMethodMetadata>()?.HttpMethods.Contains("GET") == true)
                    .Select(endpoint => endpoint.RoutePattern.RawText!)
                    .Distinct(StringComparer.Ordinal)
                    .Order(StringComparer.Ordinal)
                    .ToList();
                Assert.True(routes.Count >= FewestRoutes, $"Only {routes.Count} GET routes were found.");

                foreach (var address in routes.SelectMany(route => AddressesOf(route, seed)))
                {
                    /* Reads of one page that run side by side also wait for the one connection, and a slow store can fail them.
                       A read that holds it while it asks for another fails in every call. A new data source keeps no answer of the call before. */
                    var answer = await CallWithNeededParametersAsync(web.Server, log, address, ct);
                    var failed = oneConnection.TakeFailures();
                    for (var again = 0; failed.Count > 0 && again < 2; again++)
                    {
                        await using var cold = await WebUnderTest.StartAsync(oneConnection.PoolOfOne(asWeb), log, adminArm, ct);
                        answer = await CallWithNeededParametersAsync(cold.Server, log, address, ct);
                        failed = oneConnection.TakeFailures();
                    }

                    answers.Add(answer);
                    askedForASecond.AddRange(failed.Select(failure => address + ": " + failure));
                }
            }

            Assert.True(askedForASecond.Count == 0,
                $"{askedForASecond.Count} read(s) asked the store for a second connection while they held one:{Environment.NewLine}"
                + string.Join(Environment.NewLine, askedForASecond));

            var failures = answers.Where(answer => answer.Error is not null).DistinctBy(answer => answer.Address).ToList();
            var refused = answers.Where(answer => answer.Status is >= 400 and < 500 && !answer.Address.StartsWith(TokensRoute, StringComparison.Ordinal))
                .DistinctBy(answer => answer.Address).ToList();
            Assert.True(failures.Count == 0 && refused.Count == 0,
                $"{routes.Count} GET routes, {answers.Count} calls: {failures.Count} failed, {refused.Count} refused before the read ran.{Environment.NewLine}"
                + string.Join(Environment.NewLine, failures.Select(f => $"FAILED {f.Status?.ToString(CultureInfo.InvariantCulture) ?? "no answer"} {f.Address}: {OneLine(f.Error!)}")
                    .Concat(refused.Select(r => $"REFUSED {r.Status} {r.Address}: {OneLine(Shorten(r.Text))}"))));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (connection, token) =>
            {
                NpgsqlConnection.ClearAllPools();
                await using var drop = new NpgsqlCommand(AdminArmLive.DropRolesSql(roleName), connection);
                await drop.ExecuteNonQueryAsync(token);
            });
        }
    }

    /// <summary>The addresses one route is called with: its id parts filled from the seed, and one address for each query string
    /// that sends the route to another statement.</summary>
    private static IEnumerable<string> AddressesOf(string route, Seed seed)
    {
        var id = route switch
        {
            "/api/active-queries/live/{commandId:long}" => seed.QueriesCommandId,
            "/api/analyze-now/{commandId:long}" => seed.AnalyzeCommandId,
            "/api/collectors/run/{commandId:long}" => seed.SnapshotCommandId,
            "/api/admin/servers/{id:int}" => SqlServerId.ToString(CultureInfo.InvariantCulture),
            "/api/alerts/{id:long}" => seed.RuleId,
            "/api/proposals/{id:guid}" => seed.ProposalId.ToString(),
            "/api/sweeps/{id:long}" => SweepId.ToString(CultureInfo.InvariantCulture),
            "/api/views/{id:long}" => seed.ViewId,
            _ => route.Contains(":guid", StringComparison.Ordinal) ? Guid.Empty.ToString() : "1",
        };
        var path = s_routePart.Replace(route, id);
        const string sql = "server=" + SqlServerName;
        const string postgres = "server=" + PostgresServerName;
        const string blocking = "&metric=Blocking%20Detected&dedup=k1";

        string[] queries = route switch
        {
            _ when route.StartsWith(ReadPrefix, StringComparison.Ordinal) && s_statementChoices.TryGetValue(route[ReadPrefix.Length..], out var choice) =>
                [.. choice.Values.SelectMany(value => new[] { $"{sql}&{choice.Parameter}={value}", $"{postgres}&{choice.Parameter}={value}" })],
            _ when route.StartsWith(ReadPrefix, StringComparison.Ordinal) => [sql, postgres],
            "/api/agent-changes" => ["", $"request={seed.RequestId}"],
            "/api/alert-notebook" => [sql + blocking, postgres + blocking],
            "/api/analysis/ask-ai-prompt" => [sql + "&title=test", postgres + "&title=test"],
            "/api/catalog" => ["", sql, postgres],
            "/api/collector-schedules" => ["", "server_name=" + SqlServerName],
            "/api/database-states" => ["server_name=" + SqlServerName],
            "/api/investigation-export" => ["", "verdict=right&" + sql, "verdict=right&" + postgres],
            "/api/investigation-notes/pending" => ["", "all=true"],
            TokensRoute => ["", "all=1"],
            "/api/proposals" => ["", "state=pending"],
            "/api/query-tag-rules" => ["", $"server_id={SqlServerId}"],
            "/api/query-tag-rules/test" => [$"rule_id={seed.TagRuleId}", $"field=text&pattern=select&tag_id={seed.TagId}&window_hours=24"],
            "/api/server-data-start" or "/api/server-databases" => [sql, postgres],
            "/api/triage" => [sql + blocking, sql + "&metric=High%20CPU", postgres + blocking, postgres + "&metric=High%20CPU"],
            _ => [""],
        };
        return queries.Select(query => query.Length == 0 ? path : path + "?" + query);
    }

    private static async Task<Answer> CallWithNeededParametersAsync(TestServer server, CapturingTestLogger log, string address, CancellationToken ct)
    {
        var answer = await CallAsync(server, log, address, ct);
        while (answer.Status == StatusCodes.Status400BadRequest
            && RefusedParameterOf(answer.Text) is { } name
            && !answer.Address.Contains(name + "=", StringComparison.Ordinal)
            && s_parameterValues.TryGetValue(name, out var value))
        {
            if (name == "server_id" && answer.Address.Contains(PostgresServerName, StringComparison.Ordinal))
            {
                value = PostgresServerId.ToString(CultureInfo.InvariantCulture);
            }

            var separator = answer.Address.Contains('?', StringComparison.Ordinal) ? "&" : "?";
            answer = await CallAsync(server, log, answer.Address + separator + name + "=" + Uri.EscapeDataString(value), ct);
        }

        return answer;
    }

    private static string? RefusedParameterOf(string text) =>
        text.StartsWith('{') && JsonNode.Parse(text) is JsonObject body && body["hints"] is JsonObject hints
            ? hints["parameter"]?.GetValue<string>()
            : null;

    private static async Task<Answer> CallAsync(TestServer server, CapturingTestLogger log, string address, CancellationToken ct)
    {
        var linesBefore = log.Lines.Count;
        var debugBefore = log.ExceptionsAtLevel(LogLevel.Debug).Count;
        var errorsBefore = log.ExceptionsAtLevel(LogLevel.Error).Count;
        var warningsBefore = log.ExceptionsAtLevel(LogLevel.Warning).Count;
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
        limit.CancelAfter(s_callLimit);
        try
        {
            var context = await server.SendAsync(http =>
            {
                var parts = address.Split('?', 2);
                http.Request.Method = "GET";
                http.Request.Path = parts[0];
                http.Request.QueryString = parts.Length == 2 ? new QueryString("?" + parts[1]) : QueryString.Empty;
                http.Request.Headers.Host = "localhost";
            }, limit.Token);
            using var reader = new StreamReader(context.Response.Body);
            var text = await reader.ReadToEndAsync(limit.Token);
            var status = context.Response.StatusCode;
            /* A route can log a failed statement, some at Debug, and answer 200 without that part. */
            var failed = status >= StatusCodes.Status500InternalServerError || s_errorStatus.IsMatch(text)
                || LoggedExceptions().Any(e => e is PostgresException || e.InnerException is PostgresException);
            return new Answer(address, status, text, failed ? $"{Logged()} {Shorten(text)}" : null);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            return new Answer(address, null, "", $"{ex.GetType().Name}: {ex.Message} {Logged()}");
        }

        string Logged() => string.Join(" | ", log.Lines.Skip(linesBefore)
            .Where(line => line.StartsWith("Error", StringComparison.Ordinal) || line.StartsWith("Warning", StringComparison.Ordinal))
            .Concat(LoggedExceptions().Select(e => $"{e.GetType().Name}: {e.Message}")));

        IEnumerable<Exception> LoggedExceptions() => log.ExceptionsAtLevel(LogLevel.Error).Skip(errorsBefore)
            .Concat(log.ExceptionsAtLevel(LogLevel.Warning).Skip(warningsBefore))
            .Concat(log.ExceptionsAtLevel(LogLevel.Debug).Skip(debugBefore).Where(e => e is PostgresException || e.InnerException is PostgresException));
    }

    private static string HoursAgo(int hours) => DateTime.UtcNow.AddHours(-hours).ToString("s", CultureInfo.InvariantCulture);

    private static string OneLine(string text) => text.ReplaceLineEndings(" ");

    private static string Shorten(string text) => text.Length <= 300 ? text : text[..300];

    private static async Task<NpgsqlDataSource> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, SqlServerId, SqlServerName, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, PostgresServerId, PostgresServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET engine_kind = 'postgres', sql_major_version = NULL, postgres_major_version = 17 WHERE server_id = $1", PostgresServerId);
        return NpgsqlDataSource.Create(scratch.ConnectionString);
    }

    private static async Task<Seed> SeedAsync(NpgsqlDataSource owner, CancellationToken ct)
    {
        var store = new InvestigationRequestStore(owner, 30, () => DateTime.UtcNow);
        var now = DateTime.UtcNow;
        var requestId = await ProposeNoteAsync(store, now.AddHours(-3), "first note", ct);
        await ProposeNoteAsync(store, now.AddHours(-2), "second note", ct);

        await ExecAsync(owner, $"""
            INSERT INTO collect.fleet_sweep_runs (sweep_id, swept_at, span_start, span_end, alerts_enabled, servers_expected, servers_reported,
                instruments_alive, instrument_liveness_json, report_json)
            SELECT {SweepId}, t.at, t.at - interval '1 hour', t.at, true, 2, 2, true, '[]', '[]'
            FROM (SELECT now() AT TIME ZONE 'UTC' AS at) AS t
            """, ct);
        await ExecAsync(owner,
            $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({SqlServerId}, '{SqlServerName}', 'every-route-host')", ct);
        var proposalId = await ScalarAsync(owner, $$"""
            INSERT INTO config.agent_action_proposals (proposal_id, request_id, claim_no, agent, tool, server_id, target, target_key, binding, proposed_at, expires_at)
            VALUES (gen_random_uuid(), '{{requestId}}', 1, 'agent-a', 'kill_session', {{SqlServerId}}, '{}', repeat('a', 64), '{}', now(), now() + interval '1 hour')
            RETURNING proposal_id
            """, ct);
        await ExecAsync(owner, $"""
            INSERT INTO collect.pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, state, database_name,
                username, application_name, connections, new_connections, long_idle_connections, total_connections, groups_total, sessions_established,
                state_is_redacted)
            SELECT v.id, now() AT TIME ZONE 'UTC' - interval '5 minutes', {PostgresServerId}, '{PostgresServerName}', v.total, false, v.state, v.db,
                v.usr, v.app, v.n, 0, 0, v.n, 1, 10, false
            FROM (VALUES (900001, true, NULL, NULL, NULL, NULL, 3), (900002, false, 'active', 'sales', 'app', 'web', 3)) AS v (id, total, state, db, usr, app, n)
            """, ct);
        var tagId = await ScalarAsync(owner, "INSERT INTO config.query_tags (name) VALUES ('every-route') RETURNING id", ct);

        return new Seed(
            requestId,
            Guid.Parse(proposalId),
            await ScalarAsync(owner, "INSERT INTO config.custom_views (name, definition, updated_by) VALUES ('every-route', '{\"panels\":[]}', 'test') RETURNING id", ct),
            await ScalarAsync(owner, "INSERT INTO config.custom_alert_rules (name, definition, updated_by) VALUES ('every-route', '{}', 'test') RETURNING id", ct),
            await ScalarAsync(owner, $"INSERT INTO config.query_tag_rules (tag_id, match_field, pattern, created_by) VALUES ({tagId}, 'host', 'web*', 'test') RETURNING id", ct),
            tagId,
            await CommandAsync(owner, "snapshot_now", ct),
            await CommandAsync(owner, "fetch_active_queries", ct),
            await CommandAsync(owner, "analyze_now", ct));
    }

    /// <summary>One good run of every collector of the engine. The names come from the catalog, so a new collector is covered.</summary>
    private static async Task SeedCollectorRunsAsync(NpgsqlDataSource owner, int serverId, string serverName, CollectorTargetEngine engine, CancellationToken ct)
    {
        var collectors = CollectorCatalog.All.Where(c => c.TargetEngine == engine).Select(c => c.Name).Distinct(StringComparer.Ordinal).ToArray();
        Assert.NotEmpty(collectors);
        await using var command = owner.CreateCommand("""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT $1::bigint * 1000 + run.n, $1, $2, run.collector, now() AT TIME ZONE 'UTC' - interval '5 minutes', 10, 'SUCCESS', 0
            FROM unnest($3::text[]) WITH ORDINALITY AS run (collector, n)
            """);
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { Value = serverName });
        command.Parameters.Add(new NpgsqlParameter { Value = collectors });
        Assert.Equal(collectors.Length, await command.ExecuteNonQueryAsync(ct));
    }

    private static Task<string> CommandAsync(NpgsqlDataSource owner, string type, CancellationToken ct) =>
        ScalarAsync(owner, $$"""
            INSERT INTO config.config_command (requested_by, command_type, target_server_id, status, created_at, completed_at, result_json)
            VALUES ('test', '{{type}}', {{SqlServerId}}, 'succeeded', now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC', '{"rows":[]}')
            RETURNING command_id
            """, ct);

    private static async Task<Guid> ProposeNoteAsync(InvestigationRequestStore store, DateTime at, string note, CancellationToken ct)
    {
        var alert = new InvestigationAlert(1, SqlServerId, SqlServerName, "blocking", "Blocking", at, new[] { SqlServerId + ":Blocking" }, null,
            20, 100, LeaseMinutes: 15, ExpiryMinutes: 240);
        var requestId = (await store.OpenOrJoinAsync(alert, ct)).RequestId!.Value;
        var claim = await store.ClaimAsync(requestId, "agent-a", ct);
        Assert.Equal(InvestigationSubmitOutcome.Reported, await store.SubmitAsync(new InvestigationReportSubmission(
            requestId, claim.ClaimId!.Value, "agent-a", 1, "real", "root cause", true, "summary",
            "[{\"tool\":\"get_blocking\"}]", ProposedNote: note), ct));
        return requestId;
    }

    private static async Task<string> ScalarAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!;
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
