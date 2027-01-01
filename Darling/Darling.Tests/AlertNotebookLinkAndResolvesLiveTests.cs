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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// Which row <c>/api/alert-notebook</c> opens for a link, and whether a cleared alert reads as resolved (#12627). Clear rows
/// are written by the product's own record builder and history store, so the stored context is the real one.
/// </summary>
[Collection("live-postgres")]
public sealed class AlertNotebookLinkAndResolvesLiveTests
{
    private const int Mine = -1262701;
    private const int Other = -1262702;

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the alert-notebook link and resolution live tests.");
        return connectionString!;
    }

    private sealed class Store : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required TestServer Server { get; init; }
        public required CapturingTestLogger Log { get; init; }

        public async ValueTask DisposeAsync()
        {
            Server.Dispose();
            await Connection.DisposeAsync();
            await Postgres.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static async Task<Store> OpenAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
        {
            SearchPath = PgSchemaGenerator.SearchPath,
        }.ConnectionString;
        var postgres = NpgsqlDataSource.Create(connectionString);
        var connection = await postgres.OpenConnectionAsync(ct);

        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
            WebRootPath = "wwwroot",
        });
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(postgres);
        var app = builder.Build();
        var log = new CapturingTestLogger();
        DarlingWebEndpoints.MapAll(app, postgres, new CollectorRuntimeState(), log);
        await app.StartAsync(ct);

        return new Store { Scratch = scratch, Postgres = postgres, Connection = connection, Server = app.GetTestServer(), Log = log };
    }

    private static DateTime HoursAgo(int hours) => DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddHours(-hours));

    private static string Stamp(DateTime value) => value.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);

    private static Task RegisterAsync(Store store, int serverId, string serverName, string displayName, bool enabled, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(store.Connection, ct, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
VALUES ($1, $2, $3, $4, $5, $5)",
            serverId, serverName, displayName, enabled, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));

    private static Task FireAsync(
        Store store, DateTime at, int serverId, string serverName, string metric, CancellationToken ct, string? alertKey = null) =>
        DarlingMcpTestData.ExecAsync(store.Connection, ct, @"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, send_error, muted, dismissed, detail_text, context_json, alert_key)
VALUES ($1, $2, $3, $4, 1, 1, TRUE, 'webhook', NULL, FALSE, FALSE, NULL, NULL, $5)",
            DarlingMcpTestData.Naive(at), serverId, serverName, metric, (object?)alertKey ?? DBNull.Value);

    private static Task ClearAsync(Store store, DateTime at, int serverId, string serverName, string metric, string title) =>
        new PgAlertHistoryStore(store.Postgres, 30).RecordAlertAsync(
            DarlingSelfAlertEvaluator.BuildResolutionRecord(new AlertResolution(
                serverId.ToString(CultureInfo.InvariantCulture), serverName, metric, title, "cleared"))
                with { AlertTimeUtc = at });

    private static Task<JsonDocument> OpenNotebookAsync(Store store, string server, string metric, DateTime at, CancellationToken ct) =>
        OpenLinkAsync(store, "/api/alert-notebook", server, metric, at, ct);

    private static async Task<JsonDocument> OpenLinkAsync(Store store, string path, string server, string metric, DateTime at, CancellationToken ct)
    {
        var context = await store.Server.SendAsync(ctx =>
        {
            ctx.Request.Method = "GET";
            ctx.Request.Path = path;
            ctx.Request.QueryString = new QueryString("?server=" + Uri.EscapeDataString(server)
                + "&metric=" + Uri.EscapeDataString(metric) + "&at=" + Uri.EscapeDataString(Stamp(at)));
        }, ct);

        Assert.Equal(StatusCodes.Status200OK, context.Response.StatusCode);
        using var reader = new StreamReader(context.Response.Body);
        return JsonDocument.Parse(await reader.ReadToEndAsync(ct));
    }

    private static readonly string[] LinkRoutes = ["/api/alert-notebook", "/api/triage"];

    /// <summary>The query of a link built by the product, as the page sends it to the service.</summary>
    private static string SentQuery(string server, string metric, DateTime at, int? serverId)
    {
        var link = TriageLink.Build(
            "http://box:5153", server, serverId?.ToString(CultureInfo.InvariantCulture), metric, at)!;
        return link[link.IndexOf('?', StringComparison.Ordinal)..];
    }

    private static async Task<JsonDocument> OpenSentLinkAsync(Store store, string path, string query, CancellationToken ct)
    {
        var context = await store.Server.SendAsync(ctx =>
        {
            ctx.Request.Method = "GET";
            ctx.Request.Path = path;
            ctx.Request.QueryString = new QueryString(query);
        }, ct);

        Assert.Equal(StatusCodes.Status200OK, context.Response.StatusCode);
        using var reader = new StreamReader(context.Response.Body);
        return JsonDocument.Parse(await reader.ReadToEndAsync(ct));
    }

    /// <summary>#14199: the name in the link belongs to both servers. The other server's alert is the nearer one.</summary>
    [Theory]
    [InlineData("Same Name")]
    [InlineData("box-b")]
    public async Task ASentLink_OpensTheAlertOfItsOwnServer_WhenAnotherServerHasTheName(string displayName)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        var own = anchor.AddMinutes(-5);
        await RegisterAsync(store, Mine, "box-a", displayName, true, ct);
        await RegisterAsync(store, Other, "box-b", "Same Name", true, ct);
        await FireAsync(store, own, Mine, displayName, "High CPU", ct);
        await FireAsync(store, anchor, Other, "Same Name", "High CPU", ct);

        foreach (var route in LinkRoutes)
        {
            using var sent = await OpenSentLinkAsync(store, route, SentQuery(displayName, "High CPU", anchor, Mine), ct);
            Assert.Equal(own, AlertTimeOf(sent.RootElement.GetProperty("alert")));

            /* No alert of this metric: the page still belongs to the server of the id. */
            using var quiet = await OpenSentLinkAsync(store, route, SentQuery(displayName, "Blocking Detected", anchor, Mine), ct);
            Assert.Equal(JsonValueKind.Null, quiet.RootElement.GetProperty("alert").ValueKind);
            if (route == "/api/triage")
            {
                Assert.Equal(Mine, quiet.RootElement.GetProperty("server_id").GetInt32());
            }
            else
            {
                Assert.Equal("box-a", quiet.RootElement.GetProperty("scope_server").GetString());
            }

            /* A link with no id, or with text that is no id, is read by its name. */
            foreach (var suffix in new[] { "", "&sid=", "&sid=0", "&sid=box-a" })
            {
                using var byName = await OpenSentLinkAsync(
                    store, route, SentQuery(displayName, "High CPU", anchor, null) + suffix, ct);
                var alert = byName.RootElement.GetProperty("alert");
                if (displayName == "box-b")
                {
                    Assert.Equal(anchor, AlertTimeOf(alert));
                }
                else
                {
                    Assert.Equal(JsonValueKind.Null, alert.ValueKind);
                }
            }
        }
    }

    /// <summary>#14199: a disabled server is found by its id, not taken for the monitored server that has its name, or whose display
    /// name is the text of that id. A server the store knows no more shows no alert.</summary>
    [Theory]
    [InlineData("Same Name", true)]
    [InlineData("-1262701", true)]
    [InlineData("-1262701", false)]
    public async Task ASentLink_OfADisabledServer_OpensItsOwnAlert_WhenAMonitoredServerHasTheName(string otherName, bool stored)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        var own = anchor.AddMinutes(-5);
        if (stored)
        {
            await RegisterAsync(store, Mine, "box-a", "Same Name", false, ct);
            await FireAsync(store, own, Mine, "Same Name", "High CPU", ct);
        }

        await RegisterAsync(store, Other, "box-b", otherName, true, ct);
        await FireAsync(store, anchor, Other, otherName, "High CPU", ct);

        foreach (var route in LinkRoutes)
        {
            using var sent = await OpenSentLinkAsync(store, route, SentQuery("Same Name", "High CPU", anchor, Mine), ct);
            var alert = sent.RootElement.GetProperty("alert");
            DateTime? shown = alert.ValueKind == JsonValueKind.Null ? null : AlertTimeOf(alert);
            Assert.Equal(stored ? own : (DateTime?)null, shown);
            Assert.DoesNotContain("box-b", sent.RootElement.GetRawText(), StringComparison.Ordinal);
        }
    }

    /// <summary>#14199: a login held to some servers gets the same refusal for the id of another server as for its name, also when
    /// the name beside the id is one it may read.</summary>
    [Fact]
    public async Task ASentLink_ToAServerOutsideTheLogin_IsRefused_LikeItsName()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Mine, "box-hidden", "Hidden Name", true, ct);
        await RegisterAsync(store, Other, "box-allowed", "Allowed Name", true, ct);
        await FireAsync(store, anchor, Mine, "Hidden Name", "High CPU", ct);
        await DarlingMcpTestData.ExecAsync(store.Connection, ct,
            "INSERT INTO config.server_tags (id, name) OVERRIDING SYSTEM VALUE VALUES (41, 'allowed')");
        await DarlingMcpTestData.ExecAsync(store.Connection, ct,
            "INSERT INTO config.server_tag_map (server_id, tag_id) VALUES ($1, 41)", Other);
        using var server = await DarlingWebNamedTokenTests.BuildServer(
            DarlingWebNamedTokenTests.SetFor(DarlingWebNamedTokenTests.ScopedEntry("held", DarlingWebNamedTokenTests.ReaderToken, 41)),
            dataSource: store.Postgres);
        var cookie = await DarlingWebNamedTokenTests.SignIn(server, DarlingWebNamedTokenTests.ReaderToken);
        var (ping, _) = await DarlingWebNamedTokenTests.Send(server, "GET", "/api/ping", cookie);
        Assert.Equal(StatusCodes.Status200OK, ping.Response.StatusCode);

        foreach (var route in LinkRoutes)
        {
            var (byName, nameBody) = await DarlingWebNamedTokenTests.Send(
                server, "GET", route + SentQuery("Hidden Name", "High CPU", anchor, null), cookie);
            Assert.Equal(StatusCodes.Status403Forbidden, byName.Response.StatusCode);

            foreach (var name in new[] { "Hidden Name", "Allowed Name" })
            {
                var (byId, idBody) = await DarlingWebNamedTokenTests.Send(
                    server, "GET", route + SentQuery(name, "High CPU", anchor, Mine), cookie);
                Assert.Equal(StatusCodes.Status403Forbidden, byId.Response.StatusCode);
                Assert.Equal(nameBody, idBody);
            }
        }
    }

    private static async Task<string> StatusOfAsync(Store store, string server, string metric, DateTime at, CancellationToken ct)
    {
        using var document = await OpenNotebookAsync(store, server, metric, at, ct);
        return document.RootElement.GetProperty("status").GetString()!;
    }

    private static DateTime AlertTimeOf(JsonElement alert) =>
        DateTime.Parse(alert.GetProperty("alert_time").GetString()!, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);

    /// <summary>#13417: a link's time can be cut to the second, so the snapshot that raised the alert is stored later in that second.
    /// The leader is back 5 minutes later, inside the slack of the windowed reads.</summary>
    [Fact]
    public async Task ALeaderlessCluster_ThatHealedMinutesLater_ShowsTheSnapshotOfTheAlert()
    {
        const string metric = "PostgreSQL Cluster No Leader";
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var at = HoursAgo(3);
        await RegisterAsync(store, Mine, "pg-one", "pg-one", enabled: true, ct);
        await DarlingMcpTestData.ExecAsync(store.Connection, ct,
            "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", Mine);
        await DarlingMcpTestData.ExecAsync(store.Connection, ct,
            "INSERT INTO config_monitored_servers (server_id, name, host, patroni_urls) VALUES ($1, 'pg-one', 'pg.example.test', 'https://pg1:8008')", Mine);
        await FireAsync(store, at, Mine, "pg-one", metric, ct);
        foreach (var (time, role) in new[] { (at.AddMilliseconds(400), "replica"), (at.AddMinutes(5), "leader") })
        {
            foreach (var kind in new[] { "cluster", "member" })
            {
                await DarlingMcpTestData.ExecAsync(store.Connection, ct, @"
INSERT INTO collect.pg_patroni_cluster (collection_id, collection_time, server_id, server_name, scope, system_identifier, row_kind, paused, member_name, role, state)
VALUES ($1, $2, $3, 'pg-one', 'orders', '7000000000000000001', $4, FALSE, $5, $6, 'running')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(time), Mine, kind,
                    kind == "member" ? "pg1" : DBNull.Value, kind == "member" ? role : DBNull.Value);
            }
        }

        using var triage = await OpenLinkAsync(store, "/api/triage", "pg-one", metric, at, ct);
        var section = Assert.Single(triage.RootElement.GetProperty("sections").EnumerateArray(), s => s.GetProperty("read").GetString() == "get_pg_patroni");
        Assert.Equal("replica", Assert.Single(section.GetProperty("data").GetProperty("members").EnumerateArray()).GetProperty("role").GetString());

        /* The page runs a notebook cell's read with the cell's own params. */
        using var notebook = await OpenNotebookAsync(store, "pg-one", metric, at, ct);
        var cells = notebook.RootElement.GetProperty("definition").GetProperty("cells").EnumerateArray()
            .Where(c => c.TryGetProperty("read", out _)).ToDictionary(c => c.GetProperty("read").GetString()!, c => c.GetProperty("params"));
        var context = new DefaultHttpContext { RequestAborted = ct };
        context.Request.QueryString = new QueryString("?server=pg-one&as_of=" + Uri.EscapeDataString(cells["get_pg_patroni"].GetProperty("as_of").GetString()!));
        using var answer = JsonDocument.Parse(await DarlingWebEndpoints.BuildReadDispatch()["get_pg_patroni"](context, store.Postgres, null!));
        Assert.Equal("replica", Assert.Single(answer.RootElement.GetProperty("members").EnumerateArray()).GetProperty("role").GetString());

        /* A read of a window still runs past the alert. */
        Assert.Equal(Stamp(at + DarlingTriageEndpoint.AnchorSlack), cells["get_pg_replication_stats"].GetProperty("as_of").GetString());
    }

    [Fact]
    public async Task UnresolvedServer_WithNoRowOfItsOwn_ShowsNoOtherServersAlert()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Other, "other-box", "other-box", true, ct);
        await FireAsync(store, anchor, Other, "other-box", "High CPU", ct);

        using var document = await OpenNotebookAsync(store, "gone-box", "High CPU", anchor, ct);

        Assert.Equal(JsonValueKind.Null, document.RootElement.GetProperty("alert").ValueKind);
        Assert.Contains("No matching alert-history row", document.RootElement.GetProperty("notes").GetRawText(), StringComparison.Ordinal);
        Assert.False(document.RootElement.TryGetProperty("scope_server", out _));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DisabledOrRemovedServer_ShowsItsOwnRow_NotANearerOneFromAnotherServer(bool stillRegisteredButDisabled)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Other, "other-box", "other-box", true, ct);
        if (stillRegisteredButDisabled)
        {
            await RegisterAsync(store, Mine, "gone-box", "Gone Box", false, ct);
        }

        var own = anchor.AddMinutes(-5);
        await FireAsync(store, own, Mine, "Gone Box", "High CPU", ct);
        await FireAsync(store, anchor, Other, "other-box", "High CPU", ct);

        /* A removed server has only the name its rows stored. */
        var link = stillRegisteredButDisabled ? "gone-box" : "Gone Box";
        using var document = await OpenNotebookAsync(store, link, "High CPU", anchor, ct);

        Assert.Equal(own, AlertTimeOf(document.RootElement.GetProperty("alert")));
    }

    /* #12681: SQL1 is part of SQL10's name. Only SQL10 is monitored, and every SQL10 row below is nearer or later than SQL1's. */
    private static async Task<(DateTime Anchor, DateTime Own)> SeedRemovedSql1Async(Store store, CancellationToken ct)
    {
        var anchor = HoursAgo(3);
        var own = anchor.AddMinutes(-5);
        await RegisterAsync(store, Other, "SQL10", "SQL10", true, ct);
        await FireAsync(store, own, Mine, "SQL1", "High CPU", ct);
        await FireAsync(store, anchor, Other, "SQL10", "High CPU", ct);
        await ClearAsync(store, anchor.AddMinutes(30), Other, "SQL10", "High CPU", "CPU Resolved");
        return (anchor, own);
    }

    [Fact]
    public async Task RemovedServer_WhoseNameIsPartOfAnothers_OpensItsOwnAlert_WithNoPanels()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var (anchor, own) = await SeedRemovedSql1Async(store, ct);

        using var document = await OpenNotebookAsync(store, "SQL1", "High CPU", anchor, ct);
        var root = document.RootElement;

        Assert.Equal(own, AlertTimeOf(root.GetProperty("alert")));
        Assert.StartsWith("Unknown", root.GetProperty("status").GetString(), StringComparison.Ordinal);
        Assert.False(root.TryGetProperty("scope_server", out _));
        Assert.DoesNotContain(
            root.GetProperty("definition").GetProperty("cells").EnumerateArray(),
            cell => cell.GetProperty("type").GetString() is "read" or "panel");
        Assert.DoesNotContain("SQL10", root.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task RemovedServer_WhoseNameIsPartOfAnothers_TriageReadsOnlyItsOwnRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var (anchor, own) = await SeedRemovedSql1Async(store, ct);

        using var document = await OpenLinkAsync(store, "/api/triage", "SQL1", "High CPU", anchor, ct);
        var root = document.RootElement;

        Assert.Equal(own, AlertTimeOf(root.GetProperty("alert")));
        Assert.Empty(root.GetProperty("related_alerts").EnumerateArray());
        Assert.Empty(root.GetProperty("sections").EnumerateArray());
        Assert.DoesNotContain("SQL10", root.GetRawText(), StringComparison.Ordinal);

        /* A name with no rows at all reads no history, not every server's. */
        using var none = await OpenLinkAsync(store, "/api/triage", "SQL", "High CPU", anchor, ct);
        Assert.Equal(JsonValueKind.Null, none.RootElement.GetProperty("alert").ValueKind);
        Assert.DoesNotContain("SQL10", none.RootElement.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ExternalAlert_ForAPartOfAMonitoredName_ReadsTheNoServerBucket()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        const string metric = "External:probe:disk";
        await RegisterAsync(store, Other, "SQL10", "SQL10", true, ct);
        await FireAsync(store, anchor.AddMinutes(-5), 0, "SQL1", metric, ct);
        await FireAsync(store, anchor, Other, "SQL10", metric, ct);

        using var document = await OpenNotebookAsync(store, "SQL1", metric, anchor, ct);

        Assert.Equal(anchor.AddMinutes(-5), AlertTimeOf(document.RootElement.GetProperty("alert")));
        Assert.DoesNotContain("SQL10", document.RootElement.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task FullDisplayName_AndARenamedServersOldName_ReadThatServer_AndTypedPartialNamesStillResolve()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Mine, "sql1-host", "SQL1 Prod", true, ct);
        await RegisterAsync(store, Other, "sql1-dr", "SQL1 Prod DR", true, ct);
        await FireAsync(store, anchor, Mine, "Old Name", "High CPU", ct);

        foreach (var link in new[] { "sql1 prod", "Old Name" })
        {
            using var document = await OpenNotebookAsync(store, link, "High CPU", anchor, ct);
            var root = document.RootElement;
            Assert.Equal("sql1-host", root.GetProperty("scope_server").GetString());
            var servers = root.GetProperty("definition").GetProperty("cells").EnumerateArray()
                .Where(cell => cell.GetProperty("type").GetString() == "read")
                .Select(cell => cell.GetProperty("params").GetProperty("server").GetString())
                .Distinct();
            Assert.Equal("sql1-host", Assert.Single(servers));

            using var triage = await OpenLinkAsync(store, "/api/triage", link, "High CPU", anchor, ct);
            Assert.Equal(Mine, triage.RootElement.GetProperty("server_id").GetInt32());
            Assert.NotEmpty(triage.RootElement.GetProperty("sections").EnumerateArray());
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(store.Postgres, "Prod DR", ct);
        Assert.Null(error);
        Assert.Equal(Other, resolved.ServerId);
    }

    /* Puts a view over the registry that fails the enabled-server list read from its Nth call on. Every other read of
       the table still works. One server row means one call per list read. */
    private static Task FailServerListFromAsync(Store store, int call, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(store.Connection, ct, $@"
CREATE SEQUENCE server_list_reads;
CREATE FUNCTION server_list_gate(flag boolean) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $f$
BEGIN
    IF position('WHERE is_enabled' in current_query()) > 0 THEN
        IF nextval('server_list_reads') >= {call} THEN
            RAISE EXCEPTION 'server list gate closed';
        END IF;
    END IF;
    RETURN flag;
END $f$;
ALTER TABLE servers RENAME TO servers_real;
DO $d$
BEGIN
    EXECUTE (
        SELECT 'CREATE VIEW servers AS SELECT '
            || string_agg(CASE WHEN column_name = 'is_enabled' THEN 'server_list_gate(is_enabled) AS is_enabled'
                               ELSE quote_ident(column_name) END, ', ' ORDER BY ordinal_position)
            || ' FROM servers_real'
        FROM information_schema.columns
        WHERE table_name = 'servers_real');
END $d$;");

    private static List<string?> NotesOf(JsonDocument document) =>
        document.RootElement.GetProperty("notes").EnumerateArray().Select(note => note.GetString()).ToList();

    /* failFrom 1: the link's own lookup fails. failFrom 2: that one works and finds no match, and the next one fails. */
    [Theory]
    [InlineData("/api/triage", 1)]
    [InlineData("/api/triage", 2)]
    [InlineData("/api/alert-notebook", 1)]
    [InlineData("/api/alert-notebook", 2)]
    public async Task ServerListReadFails_ThePageSaysSo_AndTheLogRecordsItOnce(string path, int failFrom)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var (anchor, _) = await SeedRemovedSql1Async(store, ct);
        await FailServerListFromAsync(store, failFrom, ct);

        using var document = await OpenLinkAsync(store, path, "SQL1", "High CPU", anchor, ct);
        var notes = NotesOf(document);

        Assert.Single(notes, note => note == DarlingWebFailureLog.GenericMessage);
        Assert.DoesNotContain(AlertNotebookEndpoint.ServerCellsLeftOutNote, notes);
        Assert.Single(store.Log.Lines, line => line.Contains("server list gate closed", StringComparison.Ordinal));
        Assert.DoesNotContain("SQL10", document.RootElement.GetRawText(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("/api/triage")]
    [InlineData("/api/alert-notebook")]
    public async Task ServerListReadWorks_AndNothingMatches_TheNoteSaysNoServerMatched(string path)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var (anchor, _) = await SeedRemovedSql1Async(store, ct);

        using var document = await OpenLinkAsync(store, path, "SQL1", "High CPU", anchor, ct);

        Assert.Contains(AlertNotebookEndpoint.ServerCellsLeftOutNote, NotesOf(document));
    }

    [Fact]
    public async Task RenamedServersOldName_WithNoRowOfTheMetric_KeepsThatServersPanelsOnBothPages()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Mine, "sql1-host", "SQL1 Prod", true, ct);
        await FireAsync(store, anchor, Mine, "Old Name", "High CPU", ct);

        using var document = await OpenNotebookAsync(store, "Old Name", "Blocking Detected", anchor, ct);
        var root = document.RootElement;

        Assert.Equal(JsonValueKind.Null, root.GetProperty("alert").ValueKind);
        Assert.Equal("sql1-host", root.GetProperty("scope_server").GetString());
        var servers = root.GetProperty("definition").GetProperty("cells").EnumerateArray()
            .Where(cell => cell.GetProperty("type").GetString() == "read")
            .Select(cell => cell.GetProperty("params").GetProperty("server").GetString())
            .Distinct();
        Assert.Equal("sql1-host", Assert.Single(servers));
        Assert.DoesNotContain(AlertNotebookEndpoint.ServerCellsLeftOutNote, NotesOf(document));

        using var triage = await OpenLinkAsync(store, "/api/triage", "Old Name", "Blocking Detected", anchor, ct);
        Assert.NotEmpty(triage.RootElement.GetProperty("sections").EnumerateArray());
        Assert.DoesNotContain(AlertNotebookEndpoint.ServerCellsLeftOutNote, NotesOf(triage));
    }

    [Fact]
    public async Task SharedName_PicksNeitherServer_AndEachConnectionNameOpensItsOwnAlert()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Mine, "box-one", "twin", true, ct);
        await RegisterAsync(store, Other, "box-two", "twin", true, ct);
        await FireAsync(store, anchor, Mine, "twin", "High CPU", ct);
        await FireAsync(store, anchor, Other, "twin", "High CPU", ct);

        using var document = await OpenNotebookAsync(store, "twin", "High CPU", anchor, ct);

        Assert.Equal(JsonValueKind.Null, document.RootElement.GetProperty("alert").ValueKind);
        foreach (var (key, serverId) in new[] { ("box-one", Mine), ("box-two", Other) })
        {
            using var own = await OpenNotebookAsync(store, key, "High CPU", anchor, ct);
            Assert.Equal(serverId, own.RootElement.GetProperty("alert").GetProperty("server_id").GetInt32());
        }
    }

    [Fact]
    public async Task NewerRowsOfOtherMetrics_DoNotPushTheLinkedAlertPastTheCap()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var anchor = HoursAgo(3);
        await RegisterAsync(store, Mine, "my-box", "my-box", true, ct);
        await FireAsync(store, anchor, Mine, "my-box", "High CPU", ct);
        await DarlingMcpTestData.ExecAsync(store.Connection, ct, @"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, muted, dismissed)
SELECT $1 + n * INTERVAL '1 second', $2, 'my-box', 'Blocking Detected', 1, 1, TRUE, 'webhook', FALSE, FALSE
FROM generate_series(1, 201) AS n",
            DarlingMcpTestData.Naive(anchor), Mine);

        using var document = await OpenNotebookAsync(store, "my-box", "High CPU", anchor, ct);

        Assert.Equal(anchor, AlertTimeOf(document.RootElement.GetProperty("alert")));
    }

    [Theory]
    [InlineData("Custom:7", "Orders backlog Resolved")]
    [InlineData("Runnable Queue", "Runnable Queue Cleared")]
    [InlineData("Client Timeouts", "Client Timeouts Cleared")]
    [InlineData("Agent Not Running", "Agent Restarted")]
    [InlineData("Backup Overdue", "Backup Overdue Cleared")]
    [InlineData("Collector Cost Regression", "Cost Regression Cleared")]
    public async Task ClearedAlert_ReadsResolved_AndItsClearRowNamesTheFiring(string metric, string clearTitle)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var fired = HoursAgo(5);
        var cleared = fired.AddHours(1);
        await RegisterAsync(store, Mine, "my-box", "my-box", true, ct);
        await FireAsync(store, fired, Mine, "my-box", metric, ct);
        /* Another server's earlier clear of the same metric is not this alert's. */
        await ClearAsync(store, fired.AddMinutes(10), Other, "other-box", metric, clearTitle);
        await ClearAsync(store, cleared, Mine, "my-box", metric, clearTitle);

        Assert.Equal("Resolved at " + Stamp(cleared), await StatusOfAsync(store, "my-box", metric, fired, ct));
        Assert.Equal(
            "Resolution of the " + metric + " alert that fired at " + Stamp(fired),
            await StatusOfAsync(store, "my-box", clearTitle, cleared, ct));
    }

    /// <summary>#14412: the rows are written by the store under the alert's own key, as the service writes them.</summary>
    [Fact]
    public async Task ACostAlert_IsFoundByItsServer_AndReadsResolved_WhileAnotherCollectorsAlertIsNotItsRefire()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        const string metric = DarlingSelfAlertEvaluator.CostRegressionMetric;
        var history = new PgAlertHistoryStore(store.Postgres, 30);
        var key = "cost:" + Mine.ToString(CultureInfo.InvariantCulture) + ":query_store";
        var otherKey = "cost:" + Mine.ToString(CultureInfo.InvariantCulture) + ":wait_stats";
        Task Fire(string alertKey, DateTime at) => history.RecordAlertAsync(new AlertHistoryRecord(
            alertKey, "my-box", metric, "80", "20", 80, 20, AlertDelivery.NoChannelApplies(), false, null, null)
            { AlertKey = alertKey, AlertTimeUtc = at });
        var fired = HoursAgo(5);
        var cleared = fired.AddHours(2);
        await RegisterAsync(store, Mine, "my-box", "my-box", true, ct);
        await Fire(key, fired);
        await Fire(otherKey, fired.AddHours(1));

        using (var page = await OpenNotebookAsync(store, "my-box", metric, fired, ct))
        {
            Assert.Equal(fired, AlertTimeOf(page.RootElement.GetProperty("alert")));
            Assert.DoesNotContain(Stamp(fired.AddHours(1)), page.RootElement.GetProperty("status").GetString(), StringComparison.Ordinal);
        }

        await history.RecordAlertAsync(DarlingSelfAlertEvaluator.BuildResolutionRecord(new AlertResolution(
            key, "my-box", metric, DarlingSelfAlertEvaluator.CostRegressionClearedTitle, "cleared")) with { AlertTimeUtc = cleared });

        Assert.Contains(Stamp(cleared), await StatusOfAsync(store, "my-box", metric, fired, ct), StringComparison.Ordinal);
        Assert.DoesNotContain(Stamp(cleared), await StatusOfAsync(store, "my-box", metric, fired.AddHours(1), ct), StringComparison.Ordinal);
        var rows = await DarlingAlertReader.GetAlertHistoryPageAsync(
            store.Postgres, fired.AddHours(-1), DateTime.UtcNow, Mine, 50, includeDismissed: false, cancellationToken: ct);
        Assert.Equal(3, rows.Count);
    }

    /// <summary>#14412: one pass can report two collectors of a server within a second. The links are built as the service builds
    /// them, from each alert's key, and another server has the same display name.</summary>
    [Fact]
    public async Task TwoCostAlertsOfOneSecond_EachOpenFromTheirOwnLink()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        const string metric = DarlingSelfAlertEvaluator.CostRegressionMetric;
        var second = HoursAgo(5);
        await RegisterAsync(store, Mine, "box-a", "Same Name", true, ct);
        await RegisterAsync(store, Other, "box-b", "Same Name", true, ct);
        var alerts = new[] { ("query_store", second.AddMilliseconds(100)), ("wait_stats", second.AddMilliseconds(400)) };
        foreach (var (collector, at) in alerts)
        {
            await FireAsync(store, at, Mine, "Same Name", metric, ct, DarlingSelfAlertEvaluator.CostKey(Mine, collector));
        }

        /* The webhook's link is built after the e-mail went out, so the first alert's can be nearer to the second alert's row. */
        foreach (var (route, delay) in LinkRoutes.SelectMany(route => new[] { (route, 0), (route, 5), (route, 240) }))
        {
            foreach (var (collector, at) in alerts)
            {
                var link = TriageLink.Build(
                    "http://box:5153", "Same Name", DarlingSelfAlertEvaluator.CostKey(Mine, collector), metric, at.AddMilliseconds(delay))!;
                using var page = await OpenSentLinkAsync(store, route, link[link.IndexOf('?', StringComparison.Ordinal)..], ct);
                Assert.Equal(at, AlertTimeOf(page.RootElement.GetProperty("alert")));
            }
        }
    }

    [Fact]
    public async Task ClearRowStoredWithoutTheMember_StillResolvesByItsName()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var fired = HoursAgo(5);
        await RegisterAsync(store, Mine, "my-box", "my-box", true, ct);
        await FireAsync(store, fired, Mine, "my-box", "High CPU", ct);
        await FireAsync(store, fired.AddHours(1), Mine, "my-box", "CPU Resolved", ct);

        Assert.Equal("Resolved at " + Stamp(fired.AddHours(1)), await StatusOfAsync(store, "my-box", "High CPU", fired, ct));
    }

    [Fact]
    public async Task KeyedStoreAlert_IsNotResolvedOrFiredAgainByAnotherKey()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await OpenAsync(ct);
        var fired = HoursAgo(5);
        const string metric = "Keyed Store Alert";
        await FireAsync(store, fired, 0, "store", metric, ct, alertKey: "job-a");
        await DarlingMcpTestData.ExecAsync(store.Connection, ct, @"
INSERT INTO config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, muted, dismissed, context_json, alert_key)
VALUES ($1, 0, 'store', 'Keyed Store Cleared', 0, 0, FALSE, 'none', FALSE, FALSE, $2, 'job-b')",
            DarlingMcpTestData.Naive(fired.AddHours(1)), "{\"Resolves\":\"" + metric + "\"}");
        await FireAsync(store, fired.AddHours(2), 0, "store", metric, ct, alertKey: "job-b");
        var matched = new DarlingAlertReader.AlertHistoryReadRow(
            fired, 0, "store", metric, 1, 1, true, "webhook", null, false, null, false);

        var rows = await AlertNotebookEndpoint.ReadStatusRowsAsync(
            store.Postgres, serverId: null, fleetLevelStore: true, metric, fired, DateTime.UtcNow, matched, ct);

        Assert.Empty(rows);

        await FireAsync(store, fired.AddHours(3), 0, "store", metric, ct, alertKey: "job-a");
        rows = await AlertNotebookEndpoint.ReadStatusRowsAsync(
            store.Postgres, serverId: null, fleetLevelStore: true, metric, fired, DateTime.UtcNow, matched, ct);

        Assert.Equal(fired.AddHours(3), Assert.Single(rows).AlertTime);
    }
}
