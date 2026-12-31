/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each case mints its own scratch database through ScratchPostgres and touches nothing on the shared one, so the class is
   deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// The page's three queue actions on a live store as the managed <c>web</c> role, where one server's display name is another
/// server's stored name (#14262): the id the page sends decides, a shared name alone is refused, and a grant for the other server does not reach it.
/// </summary>
public sealed class WebActionsSharedNameLiveTests
{
    private const string RolePassword = "shared-name-live-pw";
    private const string SharedName = "SQL1";
    private const int StoredId = 7;
    private const int DisplayedId = 8;

    [Theory]
    [InlineData("/api/collectors/run", "request_snapshot_now")]
    [InlineData("/api/active-queries/live", "request_active_queries_live")]
    [InlineData("/api/analyze-now", "request_analyze_now")]
    public async Task AnActionByServerId_QueuesForThePagesServer_AfterAnotherServerTakesItsNameAsStoredName(string path, string function)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the shared-name web action live tests.");

        var ct = TestContext.Current.CancellationToken;
        var roleName = "shared_name_" + Guid.NewGuid().ToString("N")[..8];
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await using var owner = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(owner, $"INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ({StoredId}, '{SharedName}', 'h7'), ({DisplayedId}, 'SQL2', 'h8')", ct);
            await ExecAsync(owner, "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) "
                + $"VALUES ({StoredId}, '{SharedName}', '{SharedName}', FALSE, 15, now(), now()), ({DisplayedId}, 'SQL2', '{SharedName}', TRUE, 15, now(), now())", ct);

            await ExecAsync(owner, DarlingManagedRoles.BuildRequestSnapshotNowFunctionSql("config"), ct);
            await ExecAsync(owner, DarlingManagedRoles.BuildRequestActiveQueriesLiveFunctionSql("config"), ct);
            await ExecAsync(owner, DarlingManagedRoles.BuildRequestAnalyzeNowFunctionSql("config"), ct);
            await ExecAsync(owner, $"CREATE ROLE {roleName} LOGIN NOSUPERUSER PASSWORD '{RolePassword}'", ct);
            foreach (var statement in ViewerGrantReplay.StatementsFor(roleName, scratch.DatabaseName, "web"))
            {
                await ExecAsync(owner, statement, ct);
            }

            var execute = ViewerGrantReplay.BatchStatements().First(s =>
                s.StartsWith("GRANT EXECUTE ON FUNCTION config." + function + "(", StringComparison.Ordinal)
                && s[s.LastIndexOf(" TO ", StringComparison.Ordinal)..].Contains("web", StringComparison.Ordinal));
            await ExecAsync(owner, execute[..execute.LastIndexOf(" TO ", StringComparison.Ordinal)] + " TO " + roleName, ct);

            await using var webLogin = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                Username = roleName,
                Password = RolePassword,
                SearchPath = PgSchemaGenerator.SearchPath,
                Pooling = false,
            }.ConnectionString);

            /* Inside a grant the lookup sees only the granted servers: the name finds the one that shows it, never the stored one. */
            Task<((int ServerId, string ServerName, string DisplayName) resolved, string? error)> LookupAsync(int granted) =>
                DarlingServerResolver.ReadWebScopeAsync(new[] { granted }, Array.Empty<int>(),
                    () => DarlingServerResolver.ResolveOrErrorAsync(webLogin, SharedName, ct, NameClash.StoredNameWins));
            Assert.Equal(DisplayedId, (await LookupAsync(DisplayedId)).resolved.ServerId);
            Assert.NotNull((await LookupAsync(999)).error);

            /* The page opens by the display name while the other server is off, and that server is enabled afterwards. */
            var opened = await DarlingServerResolver.ResolveOrErrorAsync(webLogin, SharedName, ct, NameClash.StoredNameWins);
            Assert.Equal(DisplayedId, opened.resolved.ServerId);
            await ExecAsync(owner, $"UPDATE collect.servers SET is_enabled = TRUE WHERE server_id = {StoredId}", ct);
            Assert.NotNull((await DarlingServerResolver.ReadWebScopeAsync(new[] { StoredId }, Array.Empty<int>(),
                () => DarlingServerResolver.ResolveIdOrErrorAsync(webLogin, DisplayedId, ct))).error);

            var seat = new DarlingWebSeat("other-only", false, TokenName: "other-only", AllowedTagIds: new[] { 41 });
            var builder = WebApplication.CreateBuilder(new WebApplicationOptions
            {
                ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
                WebRootPath = "wwwroot",
            });
            builder.WebHost.UseTestServer();
            builder.Logging.ClearProviders();
            builder.Services.AddSingleton(webLogin);
            await using var app = builder.Build();
            app.Use(async (context, next) =>
            {
                context.Items[DarlingWebSeat.HttpContextItemKey] = seat;
                await next(context);
            });
            DarlingWebEndpoints.MapAll(app, webLogin, new CollectorRuntimeState(), new CapturingTestLogger());
            await app.StartAsync(ct);
            using var server = app.GetTestServer();

            async Task<int> PostAsync(string body)
            {
                var context = await server.SendAsync(request =>
                {
                    request.Request.Method = "POST";
                    request.Request.Path = path;
                    request.Request.Headers.Host = "localhost";
                    request.Request.ContentType = "application/json";
                    request.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes(body));
                });
                return context.Response.StatusCode;
            }

            var byId = $$"""{"server":"{{SharedName}}","server_id":{{DisplayedId}}}""";
            Assert.Equal(StatusCodes.Status403Forbidden, await PostAsync(byId));
            Assert.Equal("", await QueuedServersAsync(owner, ct));

            seat = new DarlingWebSeat("alice", true);
            Assert.Equal(StatusCodes.Status202Accepted, await PostAsync(byId));
            Assert.Equal("8", await QueuedServersAsync(owner, ct));

            Assert.Equal(StatusCodes.Status400BadRequest, await PostAsync($$"""{"server":"{{SharedName}}"}"""));
            Assert.Equal(StatusCodes.Status404NotFound, await PostAsync($$"""{"server":"{{SharedName}}","server_id":999}"""));
            foreach (var notWhole in new[] { "\"8\"", "8.5", "true" })
            {
                Assert.Equal(StatusCodes.Status400BadRequest, await PostAsync($$"""{"server":"{{SharedName}}","server_id":{{notWhole}}}"""));
            }

            Assert.Equal("8", await QueuedServersAsync(owner, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => ExecAsync(owner, $"DROP OWNED BY {roleName}; DROP ROLE IF EXISTS {roleName};", CancellationToken.None));
        }
    }

    private static async Task<string> QueuedServersAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var command = source.CreateCommand("SELECT coalesce(string_agg(target_server_id::text, ','), '') FROM config.config_command");
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }
}
