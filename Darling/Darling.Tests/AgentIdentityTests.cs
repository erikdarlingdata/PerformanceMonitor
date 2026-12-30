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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#14039: the comparison of two captures of an agent identity's grants.</summary>
public sealed class AgentPermissionDiffTests
{
    private static AgentGrant Select(string table, int id = 1) =>
        new(AgentGrant.DatabasePermission, "app", "SELECT", "GRANT", "OBJECT_OR_COLUMN", "dbo", table, MajorId: id);

    [Fact]
    public void TheHash_IgnoresRowOrderAndCatalogIds_AndChangesWhenAGrantMovesToAnotherTable()
    {
        var role = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");
        var hash = AgentPermissionDiff.Hash([Select("a"), role]);

        Assert.Equal(hash, AgentPermissionDiff.Hash([role, Select("a", id: 99)]));
        Assert.NotEqual(hash, AgentPermissionDiff.Hash([Select("b"), role]));

        var changes = AgentPermissionDiff.Compare([Select("a"), role], [Select("b"), role]);
        Assert.Equal([(true, "b"), (false, "a")], changes.Select(c => (c.Appeared, c.Grant.ObjectName)));
    }

    [Fact]
    public void ADatabaseThatCannotBeRead_KeepsItsGrants_AndItsFirstReadIsABaseline()
    {
        AgentGrant[] before = [Select("a")];
        var unread = new AgentGrant(AgentGrant.Unread, "app");

        var carried = AgentPermissionDiff.CarryForward(before, [unread]);
        Assert.Empty(AgentPermissionDiff.Compare(before, carried));
        Assert.Equal("b", Assert.Single(AgentPermissionDiff.Compare(carried, [Select("a"), Select("b")])).Grant.ObjectName);

        var never = AgentPermissionDiff.CarryForward(null, [unread]);
        Assert.Empty(AgentPermissionDiff.Compare(never, [Select("a")]));
    }
}

/// <summary>#14039: the marks, the captures, the change rows and the alerts on a migrated store. #1776 own-store: each test runs on its own scratch database.</summary>
[Trait("Category", "LivePostgres")]
public sealed class AgentIdentityLiveTests
{
    private const int ServerId = 140391;
    private const string ServerName = "agent-audit";
    private static readonly DateTime Start = new(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc);
    private static readonly AgentGrant Login = new(AgentGrant.Principal, ClassDesc: "SQL_LOGIN", ObjectName: "0x01");
    private static readonly AgentGrant Reader = new(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");

    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(cs), "DARLING_TEST_PG not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await using var connection = await store.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (scratch.TimescaleEnabled)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        }

        await body(store, connection, ct);
    }

    /// <summary>One pass of the collector's store half, for the grants a read returned.</summary>
    private static async Task<int> CaptureAsync(NpgsqlConnection connection, AgentIdentity identity, DateTime at, CancellationToken ct, params AgentGrant[] grants)
    {
        var batch = await AgentPermissionGate.PrepareAsync(
            connection, ServerId, ServerName, grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g)).ToList(), at, 30, ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        foreach (var row in batch.Rows)
        {
            var g = row.Grant;
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
                CollectionIdGenerator.Next(), DateTime.SpecifyKind(at, DateTimeKind.Unspecified), ServerId, ServerName, identity.IdentityId, identity.PrincipalName, identity.Kind,
                row.GrantSetHash, g.RowType, g.DatabaseName, g.PermissionName, g.PermissionState, g.ClassDesc, g.SchemaName, g.ObjectName, g.ColumnName, g.MajorId, g.MinorId);
        }

        await batch.WriteChangesAsync(connection, transaction, ct);
        await transaction.CommitAsync(ct);
        return batch.Rows.Count;
    }

    [Fact]
    public Task EachAlert_FiresOnTheChangeThatDefinesIt() => RunAsync(async (store, connection, ct) =>
    {
        var id = await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        Assert.Equal(id, await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", "again", 30, ct));
        var identity = Assert.Single(await AgentIdentityStore.ReadForServerAsync(store, ServerId, 30, ct));
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();
        async Task<List<AlertOutcome>> PassAsync(DateTime at)
        {
            var before = harness.Deliverer.Outcomes.Count;
            harness.Now = at;
            await evaluator.CheckAgentIdentitiesAsync(store, ServerId, ServerName, ct);
            return harness.Deliverer.Outcomes.Skip(before).ToList();
        }

        /* A first capture is a baseline. An unchanged set is not stored again until the capture is a day old. */
        Assert.Equal(2, await CaptureAsync(connection, identity, Start, ct, Login, Reader));
        Assert.Empty(await PassAsync(Start));
        Assert.Equal(0, await CaptureAsync(connection, identity, Start.AddHours(1), ct, Reader, Login));
        Assert.Equal(2, await CaptureAsync(connection, identity, Start.AddDays(1), ct, Reader, Login));

        /* A plain role is a Warning. */
        var writer = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datawriter");
        await CaptureAsync(connection, identity, Start.AddDays(2), ct, Login, Reader, writer);
        var plain = Assert.Single(await PassAsync(Start.AddDays(2)));
        Assert.Equal((DarlingSelfAlertEvaluator.AgentEscalationMetric, AlertSeverityLevel.Warning), (plain.MetricName, plain.Severity));
        Assert.Empty(await PassAsync(Start.AddDays(2.5)));

        /* An administrative role is Critical and also a standing grant, repeated after a week, across a restart. */
        var owner = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        await CaptureAsync(connection, identity, Start.AddDays(3), ct, Login, Reader, writer, owner);
        var fired = await PassAsync(Start.AddDays(3));
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentEscalationMetric).Severity);
        Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentAdministrativeGrantMetric);
        evaluator = harness.Build();
        Assert.Empty(await PassAsync(Start.AddDays(9)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentAdministrativeGrantMetric, Assert.Single(await PassAsync(Start.AddDays(10))).MetricName);

        /* A login the catalog does not have. Its lost grants are not an escalation. */
        await CaptureAsync(connection, identity, Start.AddDays(11), ct, new AgentGrant(AgentGrant.Absent));
        var gone = Assert.Single(await PassAsync(Start.AddDays(11)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, gone.MetricName);

        /* A new login with an agent-like program name, after the first day. A plain driver name is not one. */
        foreach (var (login, program) in new[] { ("bot", "mssql-mcp-server"), ("app", "pyodbc") })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, login_name, program_name) VALUES ($1, $2, $3, $4, $5, $6)",
                CollectionIdGenerator.Next(), DateTime.SpecifyKind(Start.AddDays(12), DateTimeKind.Unspecified), ServerId, ServerName, login, program);
        }

        var suggested = Assert.Single(await PassAsync(Start.AddDays(12).AddMinutes(1)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, suggested.MetricName);
        Assert.Contains("bot", suggested.CurrentValue, StringComparison.Ordinal);
        Assert.Empty(await PassAsync(Start.AddDays(12).AddMinutes(50)));
    });

    [Fact]
    public Task TheTools_MarkListAndUnmark_AndAUserNeedsItsSid() => RunAsync(async (store, _, ct) =>
    {
        var refused = JsonNode.Parse(await DarlingMcpAgentIdentityTools.MarkAsync(store, "svc", AgentIdentity.UserWithoutLogin, null, null, null, "test", ct))!;
        Assert.Equal("invalid", (string?)refused["code"]);

        var marked = JsonNode.Parse(await DarlingMcpAgentIdentityTools.MarkAsync(store, "svc", AgentIdentity.UserWithoutLogin, null, "0x0A0B", "n", "test", ct))!;
        var row = Assert.Single(JsonNode.Parse(await DarlingMcpAgentIdentityTools.ListAsync(store, ct))!["identities"]!.AsArray())!;
        Assert.Equal(("0x0A0B", "test"), ((string?)row["sid"], (string?)row["marked_by"]));

        var id = (long)marked["identity_id"]!;
        Assert.Equal("unmarked", (string?)JsonNode.Parse(await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct))!["status"]);
        Assert.Equal("not_found", (string?)JsonNode.Parse(await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct))!["code"]);
    });

    private static Task RegisterAsync(NpgsqlConnection connection, CancellationToken ct, int id = ServerId, string name = ServerName, string engine = "sqlserver") =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind) VALUES ($1, $2, $2, true, $3)", id, name, engine);

    /// <summary>#14040: the newest capture is what an identity holds, a server's own mark replaces the fleet mark there, and nothing stored is never read as nothing held.</summary>
    [Fact]
    public Task GetAgentPermissions_ReadsTheNewestCapture_AndSaysWhatIsUnknown() => RunAsync(async (store, connection, ct) =>
    {
        async Task<JsonNode> ReadAsync(string? server = null, int limit = 150) =>
            JsonNode.Parse(await DarlingMcpAgentPermissionTools.GetAgentPermissions(store, server, limit, ct))!;

        await RegisterAsync(connection, ct);
        await RegisterAsync(connection, ct, ServerId + 1, "agent-audit-pg", "postgres");
        Assert.Equal("empty", (string?)(await ReadAsync())["status"]);

        await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        Assert.Equal("unavailable", (string?)(await ReadAsync(ServerName))["status"]);
        Assert.Equal("not_collected", (string?)(await ReadAsync("agent-audit-pg"))["status"]);

        var fleetMark = Assert.Single(await AgentIdentityStore.ReadForServerAsync(store, ServerId, 30, ct));
        var owner = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        var hidden = new AgentGrant(AgentGrant.Unread, "hr");
        await CaptureAsync(connection, fleetMark, Start, ct, Login, Reader, owner, hidden);
        await CaptureAsync(connection, fleetMark, Start.AddHours(1), ct, Login, owner, hidden);

        /* One grant fits: the administrative one is listed and the count still says two. */
        var held = Assert.Single((await ReadAsync(limit: 1))["identities"]!.AsArray())!;
        Assert.Equal("2026-03-02T13:00:00", ((string?)held["capture_time"])![..19]);
        Assert.Equal((2L, true), ((long)held["grant_count"]!, (bool)held["grants_truncated"]!));
        Assert.Equal("db_owner", (string?)Assert.Single(held["grants"]!.AsArray())!["object_name"]);
        var unread = Assert.Single(held["unread_databases"]!.AsArray())!;
        Assert.Equal(("hr", false), ((string?)unread["database"], (bool)unread["carried"]!));

        var ownId = await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        await AgentIdentityStore.MarkAsync(store, null, "other", AgentIdentity.Login, null, "test", null, 30, ct);
        await CaptureAsync(connection, fleetMark with { IdentityId = ownId }, Start.AddHours(2), ct, Login);
        var both = (await ReadAsync(ServerName))["identities"]!.AsArray();
        Assert.Equal([("agent", (long?)ownId), ("other", null)],
            both.Select(static i => ((string?)i!["principal_name"], i["capture_time"] is null ? null : (long?)i["identity_id"])));
    });

    /// <summary>#14040: the changes tool and the page body over one store: the window, the identity, the order, the limit and the alerts.</summary>
    [Fact]
    public Task TheChangeTimeline_IsNewestFirst_InsideTheWindow_AndThePageAddsTheAlerts() => RunAsync(async (store, connection, ct) =>
    {
        /* Recent, because a window that starts before the retention is not answered as empty. */
        var start = DateTime.UtcNow.Date.AddDays(-60).AddHours(12);
        await RegisterAsync(connection, ct);
        var id = await AgentIdentityStore.MarkAsync(store, ServerId, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        var identity = Assert.Single(await AgentIdentityStore.ReadForServerAsync(store, ServerId, 30, ct));
        async Task<JsonNode> ReadAsync(int hours, int limit = 100, long? only = null) => JsonNode.Parse(await DarlingMcpAgentPermissionTools.GetAgentPermissionChanges(
            store, ServerName, only, hours, start.AddDays(2).ToString("o"), limit, cancellationToken: ct))!;

        await CaptureAsync(connection, identity, start, ct, Login);
        Assert.Equal("empty", (string?)(await ReadAsync(48))["status"]);
        await CaptureAsync(connection, identity, start.AddDays(1), ct, Login, Reader);
        await CaptureAsync(connection, identity, start.AddDays(2), ct, Login);

        var all = await ReadAsync(48);
        Assert.Equal(["vanished", "appeared"], all["changes"]!.AsArray().Select(static c => (string?)c!["change"]));
        Assert.Equal((true, start.ToString("s")), ((bool)all["changes"]![1]!["widens_access"]!, ((string?)all["changes"]![1]!["previous_capture_time"])![..19]));
        Assert.False((bool)all["truncated"]!);
        Assert.True((bool)(await ReadAsync(48, limit: 1))["truncated"]!);
        Assert.Equal("vanished", (string?)Assert.Single((await ReadAsync(24))["changes"]!.AsArray())!["change"]);
        Assert.Equal("empty", (string?)(await ReadAsync(48, only: id + 1000))["status"]);

        foreach (var (metric, dismissed) in new[] { (DarlingSelfAlertEvaluator.AgentEscalationMetric, false), (DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, true), ("High CPU", false) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, dismissed) VALUES ($1, $2, $3, $4, 1, 0, true, $5)",
                DateTime.SpecifyKind(start.AddDays(1), DateTimeKind.Unspecified), ServerId, ServerName, metric, dismissed);
        }

        var page = await DarlingWebEndpoints.AgentIdentitiesBodyAsync(store, ServerId, start.AddDays(2), ct);
        Assert.Equal(DarlingSelfAlertEvaluator.AgentEscalationMetric, (string?)Assert.Single(page["alerts"]!.AsArray())!["metric_name"]);
        Assert.Equal(2, page["changes"]!.AsArray().Count);
        Assert.Single(page["identities"]!.AsArray());
        var elsewhere = await DarlingWebEndpoints.AgentIdentitiesBodyAsync(store, ServerId + 1, start.AddDays(2), ct);
        Assert.Equal((0, 0), (elsewhere["alerts"]!.AsArray().Count, elsewhere["changes"]!.AsArray().Count));
    });
}
